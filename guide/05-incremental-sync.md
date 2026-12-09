# 第 5 章：跨表一致性、快照复用与增量差分

沿用第一次同步的 `connectorId`，先在数据完全没变时再同步，接着只修改 `SUB-2028` 的席位数。希望看到前一次复用六个对象，后一次只报告订阅表的一条更新。

在同一个学习目录执行 `step support 05 "$LEARN"`，用 `step files 05` 查看编辑位置。

## 5.1 在已有调用链上增加一次选择

从昨日的 `Syncer.read` 进去。现在它有了上一轮保存的游标、表信息和摘要，能在 `readMode` 选择全读或读源端变化。手动要求全读、没有游标、跟踪表的主键改变、需要定期校准等都会走全读。有稳定主键、可用游标、驱动能力和套餐条件都满足时，才可以合并变化。下面的 PostgreSQL 实验显式请求全读，以便把**源端读取模式**和**两份结果的差分**分别观察清楚。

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

## 5.2 两张表要看到哪个时刻

假设读完客户表后有人新增一个客户及其订阅。分别开启的事务可能只从订阅表看到这次新增。沿 `readTables` 的 `SnapshotKind` 分支进入 `SourceSnapshot`，在读多张表之前固定一个 PostgreSQL 快照，所有读表事务在同一次尝试中引用它，最后关闭持有它的事务。若是中断后的恢复，已发布的表可能来自上次尝试；快照不可用也会退回逐表读取，源码在这些分支记录不同的结果。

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

## 5.3 哪种变化值得发布

`publishFull` 先把主键和行内容变成 hash 对，再调用 `snapshot.Digest`。行仅仅换了返回顺序，表摘要仍应相同。同样的行和 schema 只需更新这张表的同步记录。发生变化且前后主键相容时，再用 `Compare` 区分新增、修改和删除。没有可匹配的行键时，保留整表替换这个结果。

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

## 5.4 一次空差分，一次单行更新

停止上一章的进程，重新 `build_foundry` 和 `run_foundry`。在操作终端定义一次同步：每次调用创建独立任务，连接器 ID 保持相同。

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

在两次同步之间查询第 4 章的 `s3_key`：第一次应保留原值，第二次只有 `subscriptions` 会换键。把实验行恢复为合同对应的 120 席，并再次同步；后面的建模读取恢复后的快照。

```bash
db exec -T postgres psql -U acme -d acme -c \
  "UPDATE subscriptions SET seats=120 WHERE subscription_id='SUB-2028' AND seats=121"
sync_acme > "$LAB/restored.json"
go -C "$LEARN/backend" test -count=1 ./snapshot -run 'Test(Digest|Compare)$'
step check 05 "$LEARN"
```

要追到两张表是否真在同一时刻读取，可以对照原项目的 [TestPostgresSourceSnapshot](../backend/connector/postgres_snapshot_test.go)。其中一个用例先持有快照，分别读两张表，中间提交新的业务数据；持有快照的两次读取都看到旧行，另开一次普通读取就能看到刚提交的新行。这样能把本章的跨表一致性与前面实际验证的快照对象复用分别观察。

我们知道当前付费席位，但订阅行里没有“至少提前多少天通知”。下一章从合同找这条证据。

[上一章 · 异步同步、任务租约与首次快照发布](04-sync-and-snapshots.md)

[下一章 · 文件源、非结构化文档与解析流水线](06-files-and-documents.md)
