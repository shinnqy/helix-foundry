# 第 8 章：HelixDB 接入、图谱加载与增量刷新

**上一章留下的问题**：第 7 章产出的 `$LAB/version-id`（`agent_bundle`）清晰定义了 `Account`、`Subscription`、关系与规则，但那只是一份静态蓝图——HelixDB 图数据库里还没有真正写入任何客户节点、订阅边或合同证据！把蓝图落地进 HelixDB 时，会立刻冒出四个关键工程问题：
1. **为什么有了 `versionId` 还需要 `loadId`？** 同一个本体版本，今天同步完加载一次，明天数据更新后再加载一次，两次加载的数据快照不同，必须用独立的 `loadId` 把它们隔离开，且重试同一次点击必须幂等；
2. **什么版本才配进图库？** 手填的 `foundry_v1`、还没回答完阻塞问题的草案、或者 Datalog 规则没全量跑过数据实测的半成品，绝对不能放进图写流水线；
3. **写图期间源表又同步了怎么办？** 如果重试时不小心读了新快照，同一份 `load` 里就会混入两套不同时刻的数据；
4. **后续只改了 `SUB-2028` 一行（第 5 章）时，能否不重建整张图，安全走极速增量 Diff Reload？**

## 由外往里改：本章在全局中的位置

```text
POST /ontologies/{id}/loads ─► api.Service.CreateFoundryLoad
                                 ├─► clientToken 幂等查重（撞到别的 versionId 直接拒！）
                                 ├─► ontologyagent.LoadRefusal() 准入门禁（必须 done + 规则全评测）
                                 ├─► 月度加载预算检查 + 分配 loadId ─► MySQL(foundry_graph_jobs)
                                                                             │
                                                                             ▼
foundry-graph-worker ─► 认领任务 + 启动带租约围栏的 graphproxy（绝不暴露 HelixDB 密钥）
                          └─► runner.ingest()
                                ├─► 首次尝试钉死表快照位置（r.tables）
                                ├─► 若为增量 apply：fitsChangeFile() 6 条铁律判定是否走 Diff Reload
                                ├─► gRPC Agent.Ingest ─► 若报 PositionMismatch 自动退回全量快照重放
                                └─► 紧接 extract 处理文档抽取
```

## 本章任务卡

| 维度 | 说明 |
| --- | --- |
| **要解决什么** | 建立幂等、有预算与规则门禁保护的图加载入口，打通 `graph-worker` 驱动 `Ingest` 写入 HelixDB 的完整状态机与增量 Diff Reload 准入判定 |
| **要实现什么** | 动手实现 3 个函数（均为固定提交）：`api.Service.CreateFoundryLoad`、`foundry-graph-worker.runner.ingest`、`foundry-graph-worker.fitsChangeFile`；跟读 1 个已有函数：`ontologyagent.LoadRefusal`（固定提交） |
| **要调用什么** | `graphproxy`（受控租约写代理）、`ontologyagent.Client.Ingest`、MySQL `CreateFoundryLoad` / `SumFoundryGraphJobSpend` |
| **为什么这样做** | ① 写图通过临时签发令牌的 `graphproxy` 中转，租约一旦失效立即掐断在途写请求，杜绝双写脑裂；② `fitsChangeFile` 严守 6 条铁律，只要存在嵌套数组、关联查表变更或改超半表就退回全快照差分，宁可慢一点绝不写脏图 |

在同一个学习目录执行准备命令，查看本章需要动手填写的位置：

```bash
step support 08 "$LEARN"
step files 08
```

## 8.1 为什么一个版本还需要 `loadId`：`CreateFoundryLoad` 与 `LoadRefusal`

写 `CreateFoundryLoad` 时重点盯住四道防线：
1. **`clientToken` 幂等与冲突校验**：前端网络抖动重试同一点击，返回同一个 `loadId`；但如果调用方拿同一个 `clientToken` 换了另一个 `versionId`，立刻报 `InvalidArgument` 防止错发；
2. **`LoadRefusal` 准入门禁**：拦截非 `agent_bundle`、未完成（非 `StatusDone`）、漏评测规则（`Evaluated != Count`）以及无源 `generation` 的版本；
3. **月度预算熔断**：对比工作区当月已花加载费用与预算上限，超额提前拒绝；
4. **并发防重**：数据库唯一约束防止同一本体同时跑两个加载/抽取任务，发生 `ErrConflict` 时再回查一次 `clientToken`——若是同一个点击并发撞车就优雅返回已有 `load`，若是不同点击撞车才报错。

在 `backend/api/loads.go` 实现 `CreateFoundryLoad`，并对照跟读 `ontologyagent/generator.go` 的 `LoadRefusal`：

<details>
<summary>api/loads.go · (s *Service) CreateFoundryLoad（动手实现，固定提交）</summary>

<!-- implement: backend/api/loads.go -->

```go
func (s *Service) CreateFoundryLoad(ctx context.Context, req *foundryv1.CreateFoundryLoadRequest) (*foundryv1.FoundryLoadResponse, error) {
	if req.GetClientToken() == "" || len(req.GetClientToken()) > maxClientTokenLength {
		return nil, status.Errorf(codes.InvalidArgument, "client_token is required, at most %d characters", maxClientTokenLength)
	}
	o, err := s.liveFoundryOntology(ctx, req.GetWorkspaceId(), req.GetOntologyId())
	if err != nil {
		return nil, err
	}
	existing, err := s.deps.DB.GetFoundryGraphJobByClientToken(ctx, o.ID, req.GetClientToken())
	switch {
	case err == nil && existing.VersionID != req.GetVersionId():
		return nil, status.Error(codes.InvalidArgument, "client_token was already used for another version")
	case err == nil:
		return s.foundryLoadResponse(ctx, o, existing.LoadID)
	case !errors.Is(err, foundrystore.ErrNotFound):
		return nil, status.Errorf(codes.Internal, "look up load: %v", err)
	}
	v, err := s.loadOntologyVersion(ctx, o.ID, req.GetVersionId())
	if err != nil {
		return nil, err
	}
	refusal, err := ontologyagent.LoadRefusal(v)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read ontology version %s: %v", v.ID, err)
	}
	if refusal != "" {
		return nil, status.Error(codes.FailedPrecondition, refusal)
	}
	budget := s.deps.Cfg.Foundry.Graph.MonthBudget(time.Now())
	spent, err := s.deps.DB.SumFoundryGraphJobSpend(ctx, o.WorkspaceID, budget.Since)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "sum graph spend: %v", err)
	}
	if spent >= budget.CapMicros {
		return nil, status.Errorf(codes.FailedPrecondition, "the workspace has spent this month's $%.2f of loads", float64(budget.CapMicros)/1e6)
	}
	token := req.GetClientToken()
	loadID := id.New()
	job := &foundrymodel.FoundryGraphJob{
		ID: loadID, WorkspaceID: o.WorkspaceID, OntologyID: o.ID, VersionID: v.ID, LoadID: loadID, Kind: foundrymodel.FoundryGraphJobLoad,
		Phase: foundrymodel.FoundryGraphJobProvisioning, ClientToken: &token,
	}
	if userID := actor(ctx).UserID; userID != "" {
		job.RequestedByUserID = &userID
	}
	switch err := s.deps.DB.CreateFoundryLoad(ctx, job); {
	case errors.Is(err, foundrystore.ErrConflict):
		// The same click again won the race, or a load or extract is live.
		raced, lookupErr := s.deps.DB.GetFoundryGraphJobByClientToken(ctx, o.ID, token)
		if lookupErr == nil && raced.VersionID == v.ID {
			return s.foundryLoadResponse(ctx, o, raced.LoadID)
		}
		return nil, status.Error(codes.FailedPrecondition, "a load or extract of this ontology is already queued or running")
	case errors.Is(err, foundrystore.ErrNotFound):
		return nil, status.Error(codes.NotFound, "ontology not found")
	case err != nil:
		return nil, status.Errorf(codes.Internal, "queue load: %v", err)
	}
	return s.foundryLoadResponse(ctx, o, loadID)
}
```

</details>
<details>
<summary>ontologyagent/generator.go · LoadRefusal（跟读已有函数，固定提交）</summary>

<!-- implement: backend/ontologyagent/generator.go -->

```go
func LoadRefusal(v *model.OntologyVersion) (string, error) {
	if v.Format != model.OntologyFormatAgentBundle {
		return "only an ontology agent draft can be loaded; generate one", nil
	}
	var def Definition
	if err := json.Unmarshal(v.Definition, &def); err != nil {
		return "", err
	}
	switch {
	case def.Status != StatusDone:
		return fmt.Sprintf("this draft ended as %s; only a finished draft can be loaded", def.Status), nil
	case def.Rules == nil:
		return "this draft records no evaluation of its rules; generate it again", nil
	case def.Rules.Evaluated != def.Rules.Count:
		return fmt.Sprintf("%d of this draft's %d rules were evaluated against data; only a draft whose rules all were can be loaded",
			def.Rules.Evaluated, def.Rules.Count), nil
	case v.GenerationID == nil:
		return "this draft has no generation to name its tables", nil
	}
	return "", nil
}
```

</details>

**逐行看 `CreateFoundryLoad` 与 `LoadRefusal`：**
- **`job.ID = loadID` 且 `job.LoadID = loadID`**：首次全量加载任务本身就用 `loadID` 作为任务 ID，既省去一层无谓映射，又让后续审计（例如查本次 load 的行级错误报告）直接按 `load.ID` 定位。
- **为什么 `LoadRefusal` 对 `def.Rules.Evaluated != def.Rules.Count` 毫不留情？** 如果草案里有 5 条 Datalog 规则，只有 3 条在真实样本上跑过校验，剩下 2 条可能是语法死循环或字段名写错——放进生产加载轻则炸掉查询、重则产出错误推理。

## 8.2 从快照位置进入图写入：`runner.ingest` 与增量准入 `fitsChangeFile`

沿 `workers/foundry-graph-worker/task.go` 的 `process` 进入 `runner.run`：worker 认领任务后，先把本批次要读的表及快照对象位置钉死（防止重试时误读后一次同步的快照），接着启动绑定本次租约的 `graphproxy`（一旦租约丢失或超时，本地时间围栏立刻掐断代理连接，确保旧执行者无法继续向 HelixDB 写数据），最后把 `OntologyTOML`、`MappingsTOML` 和本地缓存好的表源交给外部引擎的 `Ingest`，完成后再进入文档抽取 `extract`。

在 `backend/workers/foundry-graph-worker/run.go` 实现 `ingest`：

<details>
<summary>workers/foundry-graph-worker/run.go · (r *runner) ingest（动手实现，固定提交）</summary>

<!-- implement: backend/workers/foundry-graph-worker/run.go -->

```go
func (r *runner) ingest(ctx context.Context, job *model.FoundryGraphJob, version *model.OntologyVersion, def ontologyagent.Definition,
	binding graphproxy.Binding, target ontologyagent.HelixTarget, ontologyVersion string, item *ontologyagent.Enrichment,
	profiles *model.FoundryEnrichmentApplied, a *attempt) error {
	if err := r.update(ctx, job, model.FoundryGraphJobIngest, a); err != nil {
		return err
	}
	tablesStart := r.now()
	tables, err := r.tables(ctx, job, version, def)
	if err != nil {
		return err
	}
	r.timeStep("tables", tablesStart)
	sources := tables
	if profiles != nil {
		dir := filepath.Join(jobsDir, job.ID, "enrichment")
		if err := os.RemoveAll(filepath.Join(r.snapshots.WorkDir, dir)); err != nil {
			return retry("could not prepare People enrichment's profiles; Helix will retry", err)
		}
		defer func() { _ = os.RemoveAll(filepath.Join(r.snapshots.WorkDir, dir)) }() // best-effort: the next attempt stages afresh
		path := filepath.Join(dir, ontologyagent.EnrichmentSourceID+".jsonl")
		if err := enrichment.Stage(ctx, r.enrichment.Files.Store, *profiles, filepath.Join(r.snapshots.WorkDir, path)); err != nil {
			return retry("could not read People enrichment's profiles; Helix will retry", err)
		}
		sources = append(slices.Clip(tables), ontologyagent.EnrichmentSource(path, profiles.SHA256))
	}
	req := ontologyagent.IngestRequest{
		RequestID: job.ID, Database: binding.TenantID, Load: job.LoadID, OntologyTOML: def.OntologyTOML, OntologyVersion: ontologyVersion,
		Helix: target, MappingsTOML: def.MappingsTOML, Sources: sources, ChunkRows: uint64(r.cfg.Foundry.Graph.ChunkRows),
	}
	if job.Kind == model.FoundryGraphJobApply {
		req.Reload = ontologyagent.ReloadDiff
		changes := filepath.Join(r.snapshots.WorkDir, jobsDir, job.ID, "changes")
		defer func() { _ = os.RemoveAll(changes) }() // best-effort: the next attempt merges afresh
		req.Sources = changeFiles(ctx, r.db, r.snapshots.Snapshots, r.snapshots.WorkDir, job, def.MappingsTOML, sources)
	}
	result, err := r.callIngest(ctx, job, req, a)
	if err == nil && result.Status == ontologyagent.IngestPositionMismatch {
		// The load holds those tables at other positions than their change files start from.
		if req.Sources, err = withoutChanges(req.Sources, result.Positions); err != nil {
			return permanent("the ontology agent returned a result Helix can't read", err)
		}
		req.RequestID = job.ID + ":snapshots"
		result, err = r.callIngest(ctx, job, req, a)
	}
	if err != nil {
		return err
	}
	switch result.Status {
	case ontologyagent.IngestDone:
		// An apply's report counts what it changed, not what the load holds.
		if job.Kind == model.FoundryGraphJobApply {
			a.applied = result.Applied
			return nil
		}
		// The next update records it with the phase past Ingest, which no retry runs again.
		a.ingestViolations = ontologyagent.IngestViolations(result.Report)
		if item == nil {
			return nil
		}
		applied, unmatched, ok := ontologyagent.EnrichmentApplied(result.Report, item.Name)
		if !ok {
			log.From(ctx).Warn("graph job: the ingest report doesn't say what the profiles bound", "job", job.ID)
			return nil
		}
		switch err := r.db.RecordFoundryLoadEnrichmentIngest(ctx, job.LoadID, r.workerID, applied, unmatched); {
		case errors.Is(err, foundrystore.ErrNotFound):
			return retry("the job's lease was lost", err)
		case err != nil:
			log.From(ctx).Warn("graph job: record what the profiles bound failed", "job", job.ID, "err", err)
		}
		return nil
	case ontologyagent.IngestLoadMismatch:
		return permanent(fmt.Sprintf("the database holds this load from another version (%s); start a new load", result.StoredVersion), nil)
	case ontologyagent.IngestLoadUnknown:
		return permanent("this load is being deleted from the database; start a new load", nil)
	case ontologyagent.IngestIndexesPending:
		return &failure{Uncounted: true, Message: "the database is still indexing its data; Helix will retry",
			Err: fmt.Errorf("index on %s still building", result.Label)}
	case ontologyagent.IngestSourcesChanged:
		return permanent("the tables were synced again while this load was written; start a new load", nil)
	case ontologyagent.IngestInvalidMappings:
		return permanent(clip("the version's mappings don't fit its tables: "+strings.Join(result.Errors, "; ")), nil)
	case ontologyagent.IngestSourceUnavailable:
		r.snapshots.Forget(tables)
		return retry("the ontology agent could not read a synced table; Helix will retry", fmt.Errorf("source %s unavailable", result.Source))
	case ontologyagent.IngestOutcomeUnknown:
		return retry("a write may not have landed; Helix will retry once the database settles",
			fmt.Errorf("mapping %s pass %s chunk %d: %s", result.Mapping, result.Pass, result.Chunk, result.Error))
	case ontologyagent.IngestCancelled:
		return retry("the load was stopped; Helix will retry", nil)
	case ontologyagent.IngestDiffUnsupported:
		return unsupported(fmt.Sprintf("%s (%s)", result.Reason, strings.Join(result.Unsupported, ", ")))
	case ontologyagent.IngestPositionMismatch:
		return unsupported("the graph holds the tables at other positions than their snapshots")
	default:
		return retry("the database refused a write; Helix will retry", errors.New(result.Error))
	}
}
```

</details>

**逐行看 `runner.ingest`（三个高可靠性设计）：**
1. **`IngestPositionMismatch` 自动无缝降级**：当增量刷新传过去的变更文件起始位点与图库实际记录的位点对不上时，立刻调用 `withoutChanges` 把这几张表的变更文件剥离、换 `RequestID = job.ID + ":snapshots"` 原地用全量快照重放一次，不把故障甩给用户！
2. **`IngestIndexesPending` 标记 `Uncounted: true`**：图数据库后台建索引尚未完成属于正常等待，不应消耗任务的 `MaxAttempts` 重试次数，避免大表建索引慢一点就被误杀成永久失败。
3. **12 种终态精细分流**：`LoadMismatch` / `InvalidMappings` / `SourcesChanged` 明确归为不可重试的 `permanent`；`SourceUnavailable` 自动清缓存重试；`OutcomeUnknown`（写入结果未知）保守重试待图库收敛。

再看第 5 章产生的那条单行订阅更新：它到底满足什么条件，才敢直接以 Delta 变更文件喂给 `Ingest`？在 `backend/workers/foundry-graph-worker/changes.go` 实现 `fitsChangeFile`：

<details>
<summary>workers/foundry-graph-worker/changes.go · fitsChangeFile（动手实现，固定提交）</summary>

<!-- implement: backend/workers/foundry-graph-worker/changes.go -->

```go
func fitsChangeFile(c tableChange, batches []*model.ConnectorChangeBatch, mapped *ontologyagent.MappedTable, changed map[string]bool) bool {
	if c.position == nil || c.table == nil || c.position.ChangeSeq >= c.pin.ChangeSeq || !c.changed() ||
		int64(len(batches)) != c.pin.ChangeSeq-c.position.ChangeSeq || connector.WindowedTable(c.kind, c.pin.Table) {
		return false
	}
	var rows int64
	for i, b := range batches {
		if b.Seq != c.position.ChangeSeq+int64(i)+1 || b.Kind != model.ConnectorChangesBatch || b.S3Key == nil {
			return false
		}
		rows += b.Inserts + b.Updates + b.Deletes
	}
	if rows*2 >= c.table.RowCount {
		return false
	}
	var primaryKey []string
	if json.Unmarshal(c.table.PrimaryKey, &primaryKey) != nil || len(primaryKey) == 0 {
		return false
	}
	if mapped == nil || mapped.Nested || mapped.LookedUp || len(mapped.RowKeys) == 0 {
		return false
	}
	for _, key := range mapped.RowKeys {
		if !sameColumns(key, primaryKey) {
			return false
		}
	}
	return !slices.ContainsFunc(mapped.LooksUp, func(source string) bool { return changed[source] })
}
```

</details>

**逐行看 `fitsChangeFile` 的 6 条铁律（缺一不可，否则退回全快照差分）：**
1. 变更批次序号必须**严格连续**（`b.Seq == c.position.ChangeSeq + i + 1`），且每一批都必须是增量批次（`ConnectorChangesBatch`，中途无 `replace` 断层），也不是滑动窗口表；
2. 累计改动行数严格小于半表（`rows * 2 < c.table.RowCount`）——改超过一半时，直接全量差分反而更快；
3. 源表必须有非空主键，且 `mappings.toml` 里每一条 `row_key` 列集合与数据库主键完全一致（否则按主键变更无法一一对应图对象）；
4. 映射不含父子嵌套数组展开（`!mapped.Nested`），也没有被其他表当作查表字典依赖（`!mapped.LookedUp`）；
5. 本映射自己 `LooksUp` 引用的上游表本次也没发生变化（否则上游字典改了，本表必须全量重算关联）。

## 8.3 验收：分开观察“API 幂等受理”与“Worker 真实落图闭环”

### 第一步：重启程序，向第 7 章的真实版本提交 `load` 并验证 `clientToken` 幂等

终端一重新运行 `build_foundry` 和 `run_foundry`，操作终端执行：

```bash
ONT=$(cat "$LAB/ontology-url")
jq -n --arg v "$(cat "$LAB/version-id")" '{versionId:$v,clientToken:"acme-load"}' > "$LAB/load-request.json"
foundry_api "$ONT/loads" -d @"$LAB/load-request.json" | jq -er '.load.id' > "$LAB/load-id"
LOAD=$(cat "$LAB/load-id")
foundry_api "$ONT/loads" -d @"$LAB/load-request.json" | jq -e --arg id "$LOAD" '.load.id==$id'
foundry_api "$ONT/loads/$LOAD" | jq '.load | {id,versionId,status,jobs}'
```

预期观察：
- 第一次 `POST /loads` 受理成功并输出新的 `$LAB/load-id`；
- 第二次用相同 `clientToken: "acme-load"` 重放请求，精确返回**同一个 `load.id`**（`jq -e` 退出码为 0）；
- `GET /loads/$LOAD` 显示该 load 关联的 `versionId`、`status` 和底层 `jobs`。

### 第二步：用真实 `graph-worker` 闭环测试验证快照钉死、租约围栏与增量准入

基础实验只运行数据库和对象存储，受理后的 `load` 不会凭空把图写进未启用的外部引擎。下面在你的学习工程中直接运行真正的 `foundry-graph-worker` 测试（仅把外部引擎和网关替换成可控测试端点），重点关注 `TestLoadPins`（重试前后对比快照位置不变）、`TestLeaseFence`（租约超时即主动掐断写代理）与 `TestFitsChangeFile`：

```bash
go -C "$LEARN/backend" test -count=1 ./workers/foundry-graph-worker -run 'Test(Load|LoadPins|LeaseFence|FitsChangeFile)$'
step check 08 "$LEARN"
```

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| 重放相同 `clientToken` 报错而非返回原 `load.id` | `CreateFoundryLoad` 未在新建前先查 `GetFoundryGraphJobByClientToken`，或在 `ErrConflict` 分支漏回查 | 检查 `api/loads.go` |
| `POST /loads` 返回 `FailedPrecondition` 拒绝加载 | 第 7 章拿到的不是 `agent_bundle` 版本，或 `version-id` 为空 | 检查 `cat "$LAB/version-id"` 并确认 `GET /versions/{id}` 的 `format` |
| `TestFitsChangeFile` 失败 | `rows*2 >= c.table.RowCount` 边界或 `LooksUp` 上游变更检查漏写 | 对照检查 `workers/foundry-graph-worker/changes.go` |

**新的症状出现了**：现在我们已经打通了“把蓝图安全写入 HelixDB 并记录唯一 `loadId`”的写路径。当业务人员打开图探索器（Explorer）点击客户 `ACC-1023`（Brightmoor）时，后端怎么保证按这份 `loadId` 对应的版本（而不是刚刚发布但还没加载的新版本！）实时算规则并返回来源证据？又怎么防止某一个工作区狂刷大查询把整个读服务打垮？第 9 章，我们进入 **图探索后端、实时规则读取与来源证据**！

[上一章 · Ontology 建模、Agent 协同与版本管理](07-ontology-modeling.md)

[下一章 · 图探索后端、实时规则读取与来源证据](09-graph-exploration.md)
