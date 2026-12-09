# 第 4 章：异步同步、任务租约与首次快照发布

昨天保存的连接只能回答“有哪些表”。现在点击 Sync，要让它回答“每张表有多少行”。把网络请求和读六张表放在不同的时间完成，客户端才能退出页面，再回来查看进度。

在同一个学习目录执行 `step support 04 "$LEARN"`，用 `step files 04` 查看编辑位置。

## 4.1 先交付任务号

在 `api/connector_syncs.go` 写 `SyncConnector`。入口检查工作区与连接，选择模式，再由 `queueConnectorSync` 分配任务 ID、调用 `EnqueueConnectorSync`。读 `store/connector_syncs.go` 中的 INSERT，找出 `connector_id` 和任务的身份。API 在 MySQL 能查回这条记录时返回。客户端随后轮询 `GET …/connector-syncs/{id}`。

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

## 4.2 谁来领走任务

上一章 `serve` 的组件只有 front。沿 `run → buildWorkers` 找到新加入的 `foundrysyncworker.New`。`Task.Start` 把轮询交给 `tasks.Tick`，第一次立即执行，之后按间隔唤醒。`drain` 每次向 MySQL 认领一条，拿到空值才结束这一轮。SQL 里的 `FOR UPDATE SKIP LOCKED` 让两个领取者可以各自继续。`process` 向 `runner.Run` 交付任务，之后用领取者的身份记录完成结果。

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

在同一方法里找 `ClaimConnectorSync` 和 `FinishConnectorSync` 的区别：前者建立一段有期限的处理权；如果进程中断，后继 worker 可以在到期后重领；后者核对任务仍归当前 worker。重启后任务仍可查询，因为这两步更新的都是 API 能读到的同一条记录。

## 4.3 从一行 PostgreSQL 数据到一张表的快照

打开 `syncer/syncer.go` 的 `Syncer.Run`。它读回连接，打开绑定到连接 ID 的凭证，选择驱动。再跟 `read → readTables → fullTable → publishFull`。本章先逐表全读，`fullTable` 把每行交给 `snapshot.Writer`，例如 `SUB-2028` 会成为订阅文件的一行。给行打摘要、记录主键和列，是为了下一次知道这张表是否变过。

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

`publish` 先写对象，再把对象键、行数和同步号写入 `connector_tables`。MySQL 可以很快列出表，业务行从各自的压缩 NDJSON 对象读取。若第一次尝试在几张表发布之后失败，`done` 会识别本次任务已经完成的表。这个边界在下一章讨论跨表一致性时还会遇到。

## 4.4 复用上一章的连接

终端一运行 `db up -d --wait storage`、`build_foundry`、`run_foundry`。实验的 PostgreSQL、MySQL 和密钥都沿用上一章。终端二执行：

```bash
F=$(cat "$LAB/foundry-url")
ID=$(cat "$LAB/connector-id")
JOB=$(foundry_api "$F/connectors/$ID:sync" -d '{"full":true}' | jq -er '.sync.id')
wait_sync "$F/connector-syncs/$JOB" > "$LAB/first-sync.json"
jq '.sync | {id, status, rowsSynced, tables}' "$LAB/first-sync.json"
foundry_api "$F/connectors/$ID" | jq '.connector.tables[] | {name, rowCount, syncId}'
```

用原始 Acme 种子库，第一次读取六张表，共 1,121 行。`sync.id` 能查到处理状态，`connector.id` 可以跨次复用。初次读取可能已由到期调度触发；若 API 报此连接已有活跃任务，先在连接详情读 `lastSync.id`，用同一状态接口等待它结束。

```bash
db exec -T mysql mysql -ufoundry -pguide-only-mysql helix -e \
  'SELECT table_name,row_count,s3_key FROM connector_tables ORDER BY table_name'
go -C "$LEARN/backend" test -count=1 -v "$LAB/snapshot_test.go"
step check 04 "$LEARN"
```

现在手上已有六个快照。下一次提交完全相同的请求，应该写出六份新文件吗？

[上一章 · 多源数据接入与 PostgreSQL 连接器](03-connectors-and-sync.md)

[下一章 · 跨表一致性、快照复用与增量差分](05-incremental-sync.md)
