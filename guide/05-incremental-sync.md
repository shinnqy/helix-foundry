# 第 5 章：跨表一致性、快照复用与增量差分

**上一章留下的问题**：第 4 章已经把 Acme 的 6 张表写成了 S3 快照，但留下了三个在真实生产里非常致命的缺陷：
1. **反复空刷**：如果数据 1 行没改又触发了同步，第 4 章的 `publishFull` 会傻傻地把 6 张表重新上传 S3 并换掉全部 `s3_key`，白白触发下游图谱全量重建；
2. **跨表时间撕裂**：逐张表分别开事务读取时，刚读完 `accounts` 就有新客户插了一条 `accounts` + `subscriptions`，结果 `subscriptions` 里出现了“没有对应客户”的悬空外键；
3. **不知改了哪一行**：哪怕整张表只改了 `SUB-2028` 的 `seats`（`120 → 121`），下游也只能当成整表替换（`replace`），无法给出精确的 `inserts / updates / deletes` 变更文件供图谱做极速增量刷新！

## 由外往里改：本章在全局中的位置

本章沿着第 4 章已跑通的 `Syncer.Run → read` 调用链，在不改外部 API 的前提下给同步引擎装上三道“大脑”：

```text
Syncer.Run ─► read()
               ├─► 1. readMode()      ──► 6 条件决策：走增量变更（changes）还是全量重读（full）？
               ├─► 2. readTables()    ──► 若驱动支持 SnapshotKind：先调 postgresKind.SourceSnapshot
               │                           开一个 RepeatableRead 只读事务把 6 张表钉死在同一时刻！
               └─► 3. publishFull()
                       ├─► snapshot.Digest()  ──► 顺序无关摘要：摘要相同直接 Touch 复用旧 S3 对象！
                       └─► snapshot.Compare() ──► 摘要不同且主键稳定：流式哈希差分输出精确 Delta 变更集！
```

## 本章任务卡

| 维度 | 说明 |
| --- | --- |
| **要解决什么** | 解决跨表时间一致性、无变更零重复上传（顺序无关去重），以及单行修改精准定位到 `inserts / updates / deletes` 的低内存增量差分 |
| **要实现什么** | 动手实现 5 个函数：`Syncer.readMode`（本章实现）、`run.readTables`（本章实现）、`postgresKind.SourceSnapshot`（固定提交）、`snapshot.Compare`（固定提交）、`run.publishFull`（本章实现）；跟读 1 个已有函数：`snapshot.Digest`（固定提交） |
| **要调用什么** | PostgreSQL `REPEATABLE READ READ ONLY` 事务与 `idle_in_transaction_session_timeout`、`snapshot.Writer` / `BatchWriter`、MySQL `TouchConnectorTable` / `UpsertConnectorTable` |
| **为什么这样做** | ① 源库行序可能因 VACUUM/索引变化而漂移，直接对文件算 SHA-256 会导致假变更，必须先按 `(Key, Row)` 排序再算 `Digest`；② 百万行表不能把两份全量行都放进内存做 Diff，`Compare` 内存里只存 24 字节哈希对（`[16]byte → [8]byte`），两遍流式扫盘即可精准导出变更行 |

在同一个学习目录执行准备命令，查看本章需要动手填写的位置：

```bash
step support 05 "$LEARN"
step files 05
```

## 5.1 什么时候能走增量，什么时候必须退回全量：`readMode`

从第 4 章的 `Syncer.read` 进去。现在表元数据里已经存了上一轮的 `ChangeCursor`、`ContentDigest`、主键列表和上次校准时间 `ReconciledAt`。`readMode` 负责在读取前做一次保守决策：**只要有任何一个条件不安全，宁可退回全量（`ConnectorSyncFull`）绝不冒险丢数据**。下面的 PostgreSQL 实验会显式传 `{"full":true}`，方便把“源端读取模式”和“两份结果的差分复用”拆开分别观察。

在 `backend/syncer/syncer.go` 实现 `readMode`：

<details>
<summary>syncer/syncer.go · (s *Syncer) readMode（动手实现，本章实现）</summary>

<!-- stage: backend/syncer/syncer.go -->

```go
func (s *Syncer) readMode(sync *model.ConnectorSync, c *model.Connector, plan *foundryplan.Plan, tables []connector.Table,
	previous map[string]*model.ConnectorTable, followed map[string]bool) model.ConnectorSyncMode {
	if sync.Mode == model.ConnectorSyncFull || c.ChangeCursor == nil || plan.Sync.ReconcileEvery <= 0 {
		return model.ConnectorSyncFull
	}
	anyFollowed := false
	for _, t := range tables {
		p := previous[t.Name]
		if p == nil || p.ContentDigest == nil {
			return model.ConnectorSyncFull
		}
		if followed[t.Name] {
			anyFollowed = true
			if p.ReconciledAt == nil || !s.now().Before(p.ReconciledAt.Add(plan.Sync.ReconcileEvery)) {
				return model.ConnectorSyncFull
			}
			if len(t.PrimaryKey) > 0 && !slices.Equal(t.PrimaryKey, prevKey(p)) {
				return model.ConnectorSyncFull
			}
		}
	}
	if !anyFollowed {
		return model.ConnectorSyncFull
	}
	return model.ConnectorSyncChanges
}
```

</details>

**逐行看 `readMode` 的 6 条安全退回红线：**
1. 用户显式点了全量（`ConnectorSyncFull`）、尚无游标（`ChangeCursor == nil`）或套餐未开启定期对账（`ReconcileEvery <= 0`）→ 退全量；
2. 哪怕只有 1 张表还没有历史基准摘要（`p == nil || p.ContentDigest == nil`）→ 退全量，先立基线；
3. 超过定期全量校准周期（`!s.now().Before(p.ReconciledAt.Add(plan.Sync.ReconcileEvery))`）→ 强制做一次全量校准，兜底修复长期 CDC 可能累积的漂移；
4. 跟踪表的主键列定义发生了变化（`!slices.Equal(t.PrimaryKey, prevKey(p))`）→ 增量键空间已失效，必须退全量；
5. 没有任何一张表在跟踪列表中（`!anyFollowed`）→ 退全量。

## 5.2 两张表要看到同一个时刻：`readTables` 与 `SourceSnapshot`

假设读完 `accounts` 表后的第 5 毫秒，业务系统新增了一个客户 `ACC-9999` 及其订阅 `SUB-9999`。如果每张表各自开一条连接查询，`accounts` 快照里没有 `ACC-9999`，而 `subscriptions` 快照里却有了 `SUB-9999`！

沿 `readTables` 的 `connector.SnapshotKind` 分支进入 `postgresKind.SourceSnapshot`：在多张表开始同步前，先在源库建立一个 `REPEATABLE READ` + `READ ONLY` 事务固定住单一 MVCC 快照，把事务句柄塞进 `snap.Source` 传给后续每一张表的读取，全部读完后再在 `defer` 里关闭连接释放快照。

先在 `backend/syncer/syncer.go` 实现 `readTables`：

<details>
<summary>syncer/syncer.go · (r *run) readTables（动手实现，本章实现）</summary>

<!-- stage: backend/syncer/syncer.go -->

```go
func (r *run) readTables(ctx context.Context, src connector.Source, tables []connector.Table, followed map[string]bool) (err error) {
	todo := slices.DeleteFunc(slices.Clone(tables), func(t connector.Table) bool { return r.done(t.Name, followed[t.Name]) })
	if snapshots, ok := r.kind.(connector.SnapshotKind); ok && len(tables) > 1 {
		var snap connector.SourceSnapshot
		outcome := "resumed"
		switch {
		case len(todo) < len(tables):
			log.From(ctx).Warn("a retry keeps the tables an earlier attempt wrote: they show another moment than the rest",
				"connector", r.sync.ConnectorID, "kept", len(tables)-len(todo))
		default:
			var serr error
			if snap, serr = snapshots.SourceSnapshot(ctx, src); serr != nil {
				outcome = "unavailable"
				log.From(ctx).Warn("the source took no snapshot: each table is read at a moment of its own",
					"connector", r.sync.ConnectorID, "err", serr)
			} else {
				src, outcome = snap.Source, "one"
			}
		}
		defer func() {
			if snap.Close != nil {
				snap.Close()
			}
			if err == nil {
				sourceSnapshots.WithLabelValues(r.kind.Name(), outcome).Inc()
			}
		}()
	}
	for _, table := range todo {
		if err := r.fullTable(ctx, src, table); err != nil {
			return err
		}
	}
	return nil
}
```

</details>

再在 `backend/connector/postgres.go` 实现 `SourceSnapshot`：

<details>
<summary>connector/postgres.go · (k *postgresKind) SourceSnapshot（动手实现，固定提交）</summary>

<!-- implement: backend/connector/postgres.go -->

```go
func (k *postgresKind) SourceSnapshot(ctx context.Context, src Source) (SourceSnapshot, error) {
	s, err := decodePostgresSettings(src.Settings)
	if err != nil {
		return SourceSnapshot{}, err
	}
	if s.Snapshot != "" {
		return SourceSnapshot{Source: src, Close: func() {}}, nil
	}
	conn, err := k.connect(ctx, s.DatabaseSettings, src.Secret)
	if err != nil {
		return SourceSnapshot{}, connectFailure(err)
	}
	// Closing the connection ends the transaction, and the snapshot with it.
	end := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = conn.Close(ctx) // best-effort: the server ends the transaction with the connection
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		end()
		return SourceSnapshot{}, connectFailure(err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL idle_in_transaction_session_timeout = 0"); err != nil {
		end()
		return SourceSnapshot{}, fmt.Errorf("keep the snapshot's transaction open: %w", err)
	}
	read := src
	read.held = tx
	return SourceSnapshot{Source: read, Close: end}, nil
}
```

</details>

**逐行看 `readTables` 与 `SourceSnapshot`：**
1. **为什么 `readTables` 区分 `one` / `resumed` / `unavailable` 三种指标结果？** 如果上次同步在发布完前 3 张表后崩了，重试时 `len(todo) < len(tables)` 会保留已发布的那 3 张表，此时无法把前后两次尝试钉回同一时刻，诚实记为 `resumed` 并打告警；如果客户库不支持快照，也优雅降级为 `unavailable` 逐表读而不阻断同步。
2. **为什么一定要执行 `SET LOCAL idle_in_transaction_session_timeout = 0`？** 很多生产 PostgreSQL 配了很短的空闲事务超时（比如 30 秒）；读完一张表上传 S3 或算哈希期间，快照事务表面上处于“空闲等待下一条 SQL”，如果不清掉本事务的空闲超时，PG 会直接把快照事务踢掉导致后面几张表全部失败！
3. **`AccessMode: pgx.ReadOnly` + `IsoLevel: pgx.RepeatableRead`**：向 PG 明确声明只读可重复读，允许 PG 启用只读快照优化，且绝不会对客户库产生任何写锁。

## 5.3 哪种变化值得发布：`Digest`、`Compare` 与升级版 `publishFull`

现在把每一行读下来以后，如何用极小内存同时解决“**顺序无关去重**”和“**精确行级差分**”？

先跟读 `backend/snapshot/changes.go` 中的 `Digest`：它接收每行的 `(Key 16字节哈希, Row 8字节哈希)`，先用 `settle` 处理重复键，再按 `(Key, Row)` 字典序排序后流式喂给 SHA-256——**哪怕 PostgreSQL 两次全表扫描返回的行顺序完全颠倒，算出来的 `Digest` 依然 1 字节不差**！

<details>
<summary>snapshot/changes.go · Digest（跟读已有函数，固定提交）</summary>

<!-- implement: backend/snapshot/changes.go -->

```go
func Digest(pairs []Pair, keyed bool) []byte {
	pairs = settle(pairs, keyed)
	slices.SortFunc(pairs, func(a, b Pair) int {
		if c := bytes.Compare(a.Key[:], b.Key[:]); c != 0 {
			return c
		}
		return bytes.Compare(a.Row[:], b.Row[:])
	})
	h := sha256.New()
	for _, p := range pairs {
		h.Write(p.Key[:])
		h.Write(p.Row[:])
	}
	return h.Sum(nil)
}
```

</details>

当新旧摘要**不一致**且前后主键列相同时，我们不能把两份几百 MB 的快照全部载入内存比较！来看 `Compare` 的两遍流式设计：
- **第一遍（纯哈希对内存比对）**：把旧快照逐行扫进 `old[Key] = Row`（每行仅占 ~24 字节！），和本次的 `latest[Key] = Row` 对比，立刻找出哪些键是 `Inserts`、哪些键是 `Updates`、以及（非时间窗口表时）哪些键是 `Deletes`；
- **第二遍（仅提取变更行写入 Delta 批次文件）**：如果没有任何实际变化直接返回；否则重扫新文件把 `changed` 的键写成 `upsert`，再重扫旧文件把 `deleted` 的键写成 `delete`！

在 `backend/snapshot/changes.go` 实现 `Compare`：

<details>
<summary>snapshot/changes.go · Compare（动手实现，固定提交）</summary>

<!-- implement: backend/snapshot/changes.go -->

```go
func Compare(prevPath string, w *Writer, windowed bool, batch *BatchWriter) (Counts, error) {
	key := w.key
	old := map[[16]byte][8]byte{}
	if err := eachLine(prevPath, func(line []byte) error {
		p, _, err := pairOf(line, key)
		if err != nil {
			return err
		}
		old[p.Key] = p.Row
		return nil
	}); err != nil {
		return Counts{}, err
	}
	latest := map[[16]byte][8]byte{}
	for _, p := range w.pairs {
		latest[p.Key] = p.Row
	}
	var counts Counts
	changed := map[[16]byte]bool{}
	for k, row := range latest {
		prev, ok := old[k]
		switch {
		case !ok:
			counts.Inserts++
			changed[k] = true
		case prev != row:
			counts.Updates++
			changed[k] = true
		}
	}
	deleted := map[[16]byte]bool{}
	if !windowed {
		for k := range old {
			if _, ok := latest[k]; !ok {
				counts.Deletes++
				deleted[k] = true
			}
		}
	}
	if !counts.Changed() {
		return counts, nil
	}
	if err := w.finish(); err != nil {
		return Counts{}, err
	}
	written := map[[16]byte]bool{}
	if err := eachLine(w.file.Name(), func(line []byte) error {
		p, fields, err := pairOf(line, key)
		if err != nil {
			return err
		}
		if !changed[p.Key] || written[p.Key] || latest[p.Key] != p.Row {
			return nil
		}
		written[p.Key] = true
		return batch.upsert(fields, key, line)
	}); err != nil {
		return Counts{}, err
	}
	if len(deleted) == 0 {
		return counts, nil
	}
	err := eachLine(prevPath, func(line []byte) error {
		p, fields, err := pairOf(line, key)
		if err != nil {
			return err
		}
		if !deleted[p.Key] {
			return nil
		}
		delete(deleted, p.Key)
		return batch.delete(fields, key)
	})
	return counts, err
}
```

</details>

**逐行看 `Compare`（两个极易踩坑的细节）：**
1. **`if !windowed` 保护滑动时间窗口表**：像日志或近 90 天事件表（`windowed = true`），老记录滚出 90 天窗口并不代表客户删掉了历史数据！如果当作 `Deletes` 发给图谱，就会把历史事实误删掉。
2. **`latest[p.Key] != p.Row` 与 `written[p.Key]` 去重**：如果源表因无唯一约束在同一批里出现了两条同主键行，`latest` 保留了最后一条的 `Row` 哈希；写 `upsert` 时只放行与 `latest[p.Key]` 匹配的那一条且只写一次，保证 Delta 文件干净无重复。

最后把第 4 章的 `publishFull` 升级为完整形态（支持“摘要与 Schema 均未变 → `TouchConnectorTable` 零上传复用”、“行未变但 Schema 变宽 → 复用旧 `S3Key` 只更新元数据”、“行有变且主键稳定 → `Compare` 产出 `ConnectorChangesBatch`”三种路径）：

<details>
<summary>syncer/syncer.go · (r *run) publishFull（动手实现，本章实现）</summary>

<!-- stage: backend/syncer/syncer.go -->

```go
func (r *run) publishFull(ctx context.Context, table, written connector.Table, w *snapshot.Writer) error {
	s := r.s
	pairs, err := w.Hash(written.PrimaryKey)
	if err != nil {
		return retryable(fmt.Errorf("hash table %s: %w", table.Name, err))
	}
	digest := snapshot.Digest(pairs, len(written.PrimaryKey) > 0)
	// The kind's own columns win; a source known only from its rows has the writer's.
	columns := written.Columns
	if len(columns) == 0 {
		for _, name := range w.Columns() {
			columns = append(columns, connector.Column{Name: name})
		}
	}
	reconciled := s.now()
	row := &model.ConnectorTable{
		ID: id.New(), ConnectorID: r.sync.ConnectorID, WorkspaceID: r.sync.WorkspaceID, TableName: table.Name,
		Columns: jsonArray(columns), PrimaryKey: jsonArray(written.PrimaryKey), ForeignKeys: jsonArray(written.ForeignKeys),
		RowCount: w.Rows(), SyncID: r.sync.ID, SyncedAt: reconciled, ContentDigest: digest, ReconciledAt: &reconciled,
	}
	prev := r.previous[table.Name]
	if prev != nil && bytes.Equal(prev.ContentDigest, digest) {
		if sameJSON(prev.Columns, row.Columns) && sameJSON(prev.PrimaryKey, row.PrimaryKey) && sameJSON(prev.ForeignKeys, row.ForeignKeys) {
			if err := s.DB.TouchConnectorTable(ctx, r.sync.ConnectorID, table.Name, r.sync.ID, true, leaseOwner(r.sync)); err != nil {
				return published(err, "record table "+table.Name)
			}
			r.keep(prev)
			return nil
		}
		// The same rows under a new schema, such as a widened column type: the
		// snapshot stays, and the table records the schema later readers see.
		row.S3Key = prev.S3Key
		if err := s.DB.UpsertConnectorTable(ctx, row, nil, leaseOwner(r.sync)); err != nil {
			return published(err, "record table "+table.Name)
		}
		r.keep(row)
		return nil
	}
	batch := r.batch(table.Name, model.ConnectorReplaceBatch)
	batch.Inserts = w.Rows()
	var file *snapshot.BatchWriter
	if prev != nil && prev.ContentDigest != nil && len(written.PrimaryKey) > 0 && slices.Equal(prevKey(prev), written.PrimaryKey) {
		counts, f, err := r.compare(ctx, prev, w, written.Windowed || table.Windowed)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }() // best-effort: removes the temp file
		batch.Kind, batch.Inserts, batch.Updates, batch.Deletes = model.ConnectorChangesBatch, counts.Inserts, counts.Updates, counts.Deletes
		file = f
		if !counts.Changed() {
			// Rows moved out of a window without any changing.
			batch, file = nil, nil
		}
	}
	return r.publish(ctx, row, w, batch, file)
}
```

</details>

### 走一遍：当 `SUB-2028` 从 120 席改成 121 席时发生了什么

```text
第 1 次再同步（数据未改）：
  6 张表全部命中 bytes.Equal(prev.ContentDigest, digest) → 只调 TouchConnectorTable
  → S3 零上传、6 个 s3_key 纹丝不动、sync.tables 变更列表为空 []！

第 2 次再同步（仅把 SUB-2028 的 seats 从 120 改为 121）：
  accounts / contacts / invoices / support_tickets / product_usage → 摘要一致，直接复用！
  subscriptions → 摘要不同，进入 Compare：
    old[hash("SUB-2028")] != latest[hash("SUB-2028")] → counts = {Inserts:0, Updates:1, Deletes:0}
    仅上传 subscriptions 新快照 + 1 行 upsert 变更文件，其余 5 张表零开销！
```

## 5.4 验收：一次空差分 + 一次精准单行更新

### 第一步：重启升级后的 `cmd/foundry`

停掉第 4 章的前台进程，重新执行 `build_foundry` 和 `run_foundry`。

### 第二步：验证空差分零上传，再改 `SUB-2028` 一行并验证精准 1 条更新

在操作终端执行：

```bash
F=$(cat "$LAB/foundry-url")
ID=$(cat "$LAB/connector-id")
sync_acme() {
  job=$(foundry_api "$F/connectors/$ID:sync" -d '{"full":true}' | jq -er '.sync.id') || return 1
  wait_sync "$F/connector-syncs/$job"
}
sync_acme > "$LAB/unchanged.json"
jq -e '.sync | (.mode == "full") and ((.tables // []) | length == 0)' "$LAB/unchanged.json"
db exec -T postgres psql -U acme -d acme -c \
  "UPDATE subscriptions SET seats=121 WHERE subscription_id='SUB-2028' AND seats=120"
sync_acme > "$LAB/changed.json"
jq -e '[.sync.tables[] | [.table,.updates]] == [["subscriptions","1"]]' "$LAB/changed.json"
EXPECTED_SEATS=121 go -C "$LEARN/backend" test -count=1 -v "$LAB/snapshot_test.go"
```

预期观察：
- 第一次 `sync_acme` 的 `.sync.tables` 长度为 `0`（6 张表全部复用旧 `s3_key`）；
- `UPDATE subscriptions SET seats=121` 后再次 `sync_acme`，变更表列表**精确且仅有 `[["subscriptions","1"]]`**，且 `$LAB/snapshot_test.go` 从新快照里读出的正是 `seats=121`！

### 第三步：恢复样例行回 120 席，运行包内单测与源码校验

别忘了把 `SUB-2028` 恢复成与合同一致的 120 席再同步一次，确保后续建模读取的是准确基线：

```bash
db exec -T postgres psql -U acme -d acme -c \
  "UPDATE subscriptions SET seats=120 WHERE subscription_id='SUB-2028' AND seats=121"
sync_acme > "$LAB/restored.json"
go -C "$LEARN/backend" test -count=1 ./snapshot -run 'Test(Digest|Compare)$'
step check 05 "$LEARN"
```

> **延伸对照（跨表一致性验证）**：想直观看到“两张表真在同一时刻读取”，可以阅读原项目的 [TestPostgresSourceSnapshot](../backend/connector/postgres_snapshot_test.go)——它先持有快照分别读两张表，在中间事务提交新业务数据，结果持有快照的两次读取都看到一致的旧状态，而另开一条普通连接立刻能看到新行。

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| 数据未变时 `unchanged.json` 仍报 6 张表变动 | `publishFull` 漏了 `bytes.Equal(prev.ContentDigest, digest)` 早退分支，或未调 `TouchConnectorTable` | 检查 `syncer/syncer.go` 中 `publishFull` 的 `prev` 判断 |
| 改了 1 行后 `changed.json` 报告 `inserts` 为整表行数而非 `updates: "1"` | `Compare` 未被调用（例如 `prevKey(prev)` 与 `written.PrimaryKey` 未对齐），退回了 `ConnectorReplaceBatch` | 检查 `publishFull` 里进入 `r.compare` 的 `if` 条件 |
| 忘记恢复 `seats=120` | 后续第 12 章核验 Brightmoor 当前席位时会与 120 席对不上 | 确认已执行恢复 SQL 并跑完 `restored.json` |

**新的症状出现了**：现在我们已经能精准、低成本地追踪关系库里 Brightmoor 的当前席位（120 席）和合约到期日（2026-11-30），但关系表里**根本没有**“提前至少 30 天书面通知”的条款——这些决定续约生死的关键约束全部藏在非结构化的 PDF 合同和 Markdown 电话纪要里！第 6 章，我们打通**三段式直传文档管道、后台解析 worker 与 WASM PDFium 文本分页提取**！

[上一章 · 异步同步、任务租约与首次快照发布](04-sync-and-snapshots.md)

[下一章 · 文件源、非结构化文档与解析流水线](06-files-and-documents.md)
