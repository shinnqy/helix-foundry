# 第 8 章：HelixDB 接入、图谱加载与增量刷新

本体版本能表达“Subscription 属于 Account”，查询引擎还需要客户、订阅、关系和来源真正落入一份图。今天从一条 `loads` 请求进入执行这件事的 graph worker。

在同一个学习目录执行 `step support 08 "$LEARN"`，用 `step files 08` 查看编辑位置。

## 8.1 为什么一个版本还需要 load ID

写 `CreateFoundryLoad` 时，先看 `clientToken`。用户重试同一次点击时要得到同一份任务；同一个 token 配另一个版本会被拒绝。再看 `LoadRefusal`，理解手填 Definition v1、未完成草案和未评估完的规则为什么不能进入写图阶段。最后把 `VersionID` 和新分配的 `LoadID` 一起写入图任务。这样重新加载同一版本时也能保留两个可区分的结果。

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

## 8.2 从快照位置进入图写入

沿 `foundry-graph-worker/task.go` 的 `process` 到 `runner.run`。worker 先固定本次 load 使用的表及对象位置，避免重试时误取后一次同步的快照。`ingest` 把版本中的实体、关系定义和表映射连到这些来源，交给外部引擎；`extract` 再处理文档。图请求通过 `graphproxy`，写权限与正在执行的任务和租约关联。租约失效后，旧执行者应停止写入。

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

第 5 章已经产生过一条订阅变化。这里要多问一步：这条变化能否单独作用于映射后的图？`fitsChangeFile` 检查变化序号是否连续、主键能否对应映射的行键、变化规模以及关联依赖；不满足就重新读对应的完整输入。数据库的一行更新可能影响多个图对象。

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

## 8.3 分开观察“已受理”和“已写入”

重新启动程序，在操作终端给第 7 章真实版本提交一次 load，再重放相同请求。观察输出中的任务状态，重复提交后 ID 应当相同。

```bash
ONT=$(cat "$LAB/ontology-url")
jq -n --arg v "$(cat "$LAB/version-id")" '{versionId:$v,clientToken:"acme-load"}' > "$LAB/load-request.json"
foundry_api "$ONT/loads" -d @"$LAB/load-request.json" | jq -er '.load.id' > "$LAB/load-id"
LOAD=$(cat "$LAB/load-id")
foundry_api "$ONT/loads" -d @"$LAB/load-request.json" | jq -e --arg id "$LOAD" '.load.id==$id'
foundry_api "$ONT/loads/$LOAD" | jq '.load | {id,versionId,status,jobs}'
```

基础实验只运行数据库和对象存储，受理 load 不会凭空写出图。下面用原项目的测试运行真正的 graph worker，把外部引擎和网关换成测试端点。阅读 `TestLoadPins` 时在重试前后比较输入位置，阅读 `TestLoad` 时从 Ingest 请求跟到完成状态。后续章使用同样的方式，在学习工程里确定性地验证读、审核和问答。

```bash
go -C "$LEARN/backend" test -count=1 ./workers/foundry-graph-worker -run 'Test(Load|LoadPins|LeaseFence|FitsChangeFile)$'
step check 08 "$LEARN"
```

[上一章 · Ontology 建模、Agent 协同与版本管理](07-ontology-modeling.md)

[下一章 · 图探索后端、实时规则读取与来源证据](09-graph-exploration.md)
