# 第 4 章：异步同步、任务租约与首次快照发布

**上一章留下的问题**：第 3 章保存下来的连接器只能回答“Acme 库里有哪些表和主外键”，但表里那 1,121 行业务数据（包括 `SUB-2028` 的 120 席付费订阅）还躺在客户数据库里。如果我们在 HTTP 接口里同步把六张表读完再返回，一旦遇到大表必然触发网关超时，用户关掉浏览器页面也会中断同步；如果同时开两台后端实例，没有分布式租约又会导致同一张表被反复重跑、相互覆盖。

## 由外往里改：本章在全局中的位置

本章把同步拆成“**HTTP 快速入队返回任务号**”与“**后台 `foundry-sync-worker` 租约认领并流式写 S3 快照**”两段，并将 `foundry-sync-worker` 追加进 `run.go` 里 `serve` 的组件切片：

```text
前端点击 Sync ─► POST /connectors/{id}:sync ─► api.Service.SyncConnector
                                                   └─► queueConnectorSync ─► MySQL(connector_syncs, active_key=1)
                                                                                 ▲
                                                                                 │ FOR UPDATE SKIP LOCKED 认领租约
cmd/foundry: run ─► buildWorkers ─► foundry-sync-worker                          │
                                         └─► tasks.Tick ─► drain() ─► process() ─┴─► Syncer.Run
                                                                                        └─► fullTable ─► snapshot.Writer(temp.ndjson.gz)
                                                                                                             └─► publishFull ─► S3 对象 + MySQL(connector_tables)
```

## 本章任务卡

| 维度 | 说明 |
| --- | --- |
| **要解决什么** | 把耗时的多表数据拉取从 HTTP 请求解耦为可追踪、防重入、可容灾恢复的异步任务，并将源库数据发布为带内容摘要的不可变 S3 快照 |
| **要实现什么** | 动手实现 5 个函数：`api.Service.SyncConnector`（本章实现）、`tasks.Tick`（固定提交）、`foundry-sync-worker.Task.drain`（固定提交）、`syncer.run.fullTable`（本章实现）、`syncer.run.publishFull`（本章实现） |
| **要调用什么** | MySQL `connector_syncs` / `connector_tables`（租约与表元数据）、`snapshot.Writer`（流式压缩 NDJSON 与行哈希）、S3 兼容存储（SeaweedFS） |
| **为什么这样做** | ① 用 MySQL 租约替代额外消息队列，天然保证状态查询与任务认领强一致；② 先流式写本地压缩临时文件、算摘要并上传 S3，最后才更新 MySQL 表指针，避免发布到一半失败留下悬空指针 |

在同一个学习目录执行准备命令，查看本章需要动手填写的位置：

```bash
step support 04 "$LEARN"
step files 04
```

## 4.1 先交付任务号：`SyncConnector`

点击 Sync 时，API 的职责非常克制：校验工作区、连接器和驱动可用性，根据 `req.GetFull()` 决定同步模式（`changes` 或 `full`），然后通过 `queueConnectorSync` 调用 `EnqueueConnectorSync` 往 `connector_syncs` 写一条状态为 `queued`、`active_key = 1` 的记录，立即把 `sync.id` 返给前端轮询（`GET …/connector-syncs/{id}`）。

在 `backend/api/connector_syncs.go` 实现 `SyncConnector`：

<details>
<summary>api/connector_syncs.go · (s *Service) SyncConnector（动手实现，本章实现）</summary>

<!-- stage: backend/api/connector_syncs.go -->

```go
func (s *Service) SyncConnector(ctx context.Context, req *foundryv1.SyncConnectorRequest) (*foundryv1.ConnectorSyncResponse, error) {
	catalog, _, err := s.connectors(req.GetWorkspaceId())
	if err != nil {
		return nil, err
	}
	c, err := s.loadConnector(ctx, req.GetWorkspaceId(), req.GetId())
	if err != nil {
		return nil, err
	}
	kind, err := catalog.Kind(c.Kind)
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "connector kind %q is no longer supported", c.Kind)
	}
	if err := s.requireKind(ctx, c.WorkspaceID, kind); err != nil {
		return nil, err
	}
	mode := foundrymodel.ConnectorSyncChanges
	if req.GetFull() {
		mode = foundrymodel.ConnectorSyncFull
	}
	origin := foundrymodel.ConnectorSyncManual
	stored, err := s.queueConnectorSync(ctx, c, origin, mode)
	if err != nil {
		return nil, err
	}
	return &foundryv1.ConnectorSyncResponse{Sync: syncToProto(stored)}, nil
}
```

</details>

**逐行看 `SyncConnector`：**
- **为什么还要再查一遍 `catalog.Kind(c.Kind)` 和 `requireKind`？** 连接器可能是几个月前保存的，如今该驱动可能已被下线或工作区套餐降级，入队前拦截能立刻给出明确提示，而不是让后台 worker 白跑失败。
- **跟读 `store/connector_syncs.go` 中的 `EnqueueConnectorSync`**：数据库表建了唯一索引 `UNIQUE(connector_id, active_key)`——任务处于 `queued`/`running` 时 `active_key = 1`，进入终态时设为 `NULL`。因为 SQL 里多个 `NULL` 不冲突，这一个技巧就能在数据库层零锁竞态地保证**同一连接器同一时刻最多只有 1 个活跃同步任务**，同时保留无限条历史记录！

## 4.2 谁来领走任务：通用节拍器 `Tick` 与租约排空循环 `drain`

上一章 `serve` 托管的组件只有前端 `front`。现在沿 `cmd/foundry/run.go` 的 `run → buildWorkers` 可以看到新加入的 `foundrysyncworker.New`。它的 `Task.Start` 把定时轮询交给通用节拍器 `tasks.Tick`，每次唤醒后调用 `drain` 持续从 MySQL 认领任务，直到队列暂时为空才休眠等下一拍。

先在 `backend/server/tasks/worker.go` 实现 `Tick`：

<details>
<summary>server/tasks/worker.go · Tick（动手实现，固定提交）</summary>

<!-- implement: backend/server/tasks/worker.go -->

```go
func Tick(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	fn(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fn(ctx)
		}
	}
}
```

</details>

再在 `backend/workers/foundry-sync-worker/task.go` 实现 `drain`：

<details>
<summary>workers/foundry-sync-worker/task.go · (t *Task) drain（动手实现，固定提交）</summary>

<!-- implement: backend/workers/foundry-sync-worker/task.go -->

```go
func (t *Task) drain(ctx context.Context) {
	for ctx.Err() == nil {
		sync, err := t.queue.ClaimConnectorSync(ctx, t.workerID, t.cfg.Lease)
		if err != nil {
			log.From(ctx).Error("claim connector sync failed", "err", err)
			return
		}
		if sync == nil {
			return
		}
		t.process(ctx, sync)
	}
}
```

</details>

**逐行看 `Tick` 与 `drain`（三个分布式队列核心设计）：**
1. **`Tick` 必须先执行一次 `fn(ctx)` 再进入 `ticker` 循环**：否则如果轮询周期设成 30 秒，进程刚启动或刚重启时要干等整整 30 秒才开始干第一票活！
2. **`drain` 用 `for ctx.Err() == nil` 连续排空而非每拍只拿一条**：一旦积压了 10 个同步任务，worker 会在本轮内一口气连续认领处理，而不是等 10 个周期；同时 `ClaimConnectorSync` 底层的 `FOR UPDATE SKIP LOCKED` 让多个 worker 并发认领时互不阻塞、绝不撞车。
3. **对照 `ClaimConnectorSync` 与 `FinishConnectorSync` 的租约所有权**：前者用 `workerID` 抢到一段带到期时间 `lease_until` 的租约（即使进程意外崩溃，租约到期后其他 worker 也能自动接管重试）；后者落盘结果时必须核对 `WHERE id=? AND lease_owner=?`，防止“假死后复活的老 worker”覆盖新 worker 的结果。

## 4.3 从一行 PostgreSQL 数据到一张表的 S3 快照：`fullTable` 与 `publishFull`

打开 `backend/syncer/syncer.go` 顺着 `Syncer.Run` 往下读：它先从 MySQL 读回连接记录，用连接 ID 解封第 3 章存下的凭证，选出对应驱动，再进入 `read → readTables → fullTable → publishFull`。

本章先把最直接的全量读表路径跑通：`fullTable` 创建受行数与字节双上限保护的流式 `snapshot.Writer`，把每一行（例如 `SUB-2028`）实时压缩写进本地临时 `.ndjson.gz` 文件；读完后再交给 `publishFull` 计算主键/行哈希摘要、补齐列元数据，并发布到 S3 与 MySQL。

先在 `backend/syncer/syncer.go` 实现 `fullTable`：

<details>
<summary>syncer/syncer.go · (r *run) fullTable（动手实现，本章实现）</summary>

<!-- stage: backend/syncer/syncer.go -->

```go
func (r *run) fullTable(ctx context.Context, src connector.Source, table connector.Table) error {
	s := r.s
	w, err := snapshot.NewWriter(s.TempDir, s.MaxRows, s.MaxBytes)
	if err != nil {
		return retryable(err)
	}
	defer func() { _ = w.Close() }() // best-effort: removes the temp file
	written, err := r.kind.Sync(ctx, src, table, w)
	if err := r.readFailure(table.Name, err); err != nil {
		return err
	}
	return r.publishFull(ctx, table, written, w)
}
```

</details>

再在同一文件实现 `publishFull`：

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
	batch := r.batch(table.Name, model.ConnectorReplaceBatch)
	batch.Inserts = w.Rows()
	return r.publish(ctx, row, w, batch)
}
```

</details>

**逐行看 `fullTable` 与 `publishFull`：**
1. **`defer func() { _ = w.Close() }()` 兜底清理临时文件**：无论读表成功、中途断网还是超限报错，本地磁盘上的临时快照文件一定会被及时删除，不会在反复重试后把容器磁盘撑爆。
2. **列定义优先级 `written.Columns` > `w.Columns()`**：像 PostgreSQL 这种有强 Schema 的源库，优先保留数据库声明的精确列类型；而像无模式 JSON 文件或事件源，则回退使用 `snapshot.Writer` 在流式写入时自动观察到的列名。
3. **先算摘要 `snapshot.Digest`、再写 S3、最后更新 `connector_tables`**：`publish` 严格保证“对象先落 S3，再把 `s3_key`、行数和 `ContentDigest` 写进 MySQL”——下游读取表列表时查 MySQL 毫秒级返回，真正要读业务行时再按 `s3_key` 直接流式拉取对应的压缩 NDJSON 对象！同时提前算好 `ContentDigest`，为下一章“数据没变时直接复用旧对象”埋好伏笔。

## 4.4 复用上一章的连接，完成首次全量同步验收

### 第一步：启动对象存储并重启新版 `cmd/foundry`

终端一启动 S3 兼容对象存储（`storage`），重新编译并运行 `cmd/foundry`（PostgreSQL、MySQL、密钥与连接器全部无缝沿用第 3 章）：

```bash
db up -d --wait storage
build_foundry
run_foundry
```

### 第二步：对第 3 章的 `connector-id` 发起同步并检查任务与表元数据

在终端二执行：

```bash
F=$(cat "$LAB/foundry-url")
ID=$(cat "$LAB/connector-id")
JOB=$(foundry_api "$F/connectors/$ID:sync" -d '{"full":true}' | jq -er '.sync.id')
wait_sync "$F/connector-syncs/$JOB" > "$LAB/first-sync.json"
jq '.sync | {id, status, rowsSynced, tables}' "$LAB/first-sync.json"
foundry_api "$F/connectors/$ID" | jq '.connector.tables[] | {name, rowCount, syncId}'
```

预期观察：
- `sync.status` 变为 `succeeded`，原始 Acme 种子库共读出 6 张表、合计 **`1,121` 行**；
- `connector.tables` 里 6 张表均已记录 `rowCount` 和本次 `syncId`。
> **提示**：初次同步可能已被后台周期调度提前触发；如果 `:sync` 返回“已有活跃任务”，直接从 `GET $F/connectors/$ID` 读出 `lastSync.id` 并传给 `wait_sync` 等待它完成即可。

### 第三步：直查 MySQL 元数据，从 S3 快照里读出 `SUB-2028` 实证，再做源码校验

```bash
db exec -T mysql mysql -ufoundry -pguide-only-mysql helix -e \
  'SELECT table_name,row_count,s3_key FROM connector_tables ORDER BY table_name'
go -C "$LEARN/backend" test -count=1 -v "$LAB/snapshot_test.go"
step check 04 "$LEARN"
```

预期观察：
- MySQL `connector_tables` 显示 6 张表各自的 `row_count` 和非空 `s3_key`；
- `$LAB/snapshot_test.go` 按 MySQL 里记录的 `s3_key` 真正去 S3 拉下 `subscriptions` 压缩快照并定位到 `SUB-2028`（`seats=120`）；
- `step check 04 "$LEARN"` 匹配。

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| `wait_sync` 一直卡在 `queued` | 忘记重编 `build_foundry` 或 `foundry-sync-worker` 未加入 `buildWorkers` | 检查终端一日志是否打印 `started part=foundry-sync-worker` |
| `snapshot_test.go` 报 S3 连接失败 | 忘记执行 `db up -d --wait storage` | 运行 `db ps` 确认 `storage` 容器状态为 healthy |
| `sync.status` 变成 `failed` | 凭证密钥目录与第 3 章不一致，解不开密文 | 确认 `$LAB/secrets` 未被重新初始化 |

**新的症状出现了**：现在我们手上已经有了 Acme 六张表的首批 S3 快照。但如果下一分钟数据完全没变，又发起了一次同步，难道要把 6 份一模一样的大文件重新上传一遍 S3、触发整张图谱全量重写吗？更棘手的是：在读取 `accounts` 和 `subscriptions` 两张表的间隙里，如果有新客户刚下单，两张表看到的不是同一个时间点怎么办？第 5 章，我们解决**跨表快照一致性、顺序无关摘要复用与行级增量差分**！

[上一章 · 多源数据接入与 PostgreSQL 连接器](03-connectors-and-sync.md)

[下一章 · 跨表一致性、快照复用与增量差分](05-incremental-sync.md)
