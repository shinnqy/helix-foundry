# 第 7 章：Ontology 建模、Agent 协同与版本管理

**上一章留下的问题**：现在我们手里同时有了可重读的 6 张关系表快照（含 `SUB-2028` 的 120 席）和文档集（含 Brightmoor 订单合同）。但对系统而言，它们仍然只是一堆物理列名和文件字节——Foundry 还不知道 `accounts` 与 `subscriptions` 说的是同一位客户，也不知道该用哪列拼实体主键、该从哪些文档集里抽取合同条款。要让机器真正理解业务语义，还差两样东西：**业务定义（`ontology.toml`）**与**物理来源映射（`mappings.toml`）**，以及一套把它们固化为**不可变版本（`versionId`）**的异步生成流水线！

## 由外往里改：本章在全局中的位置

```text
POST /ontologies/{id}:generate ─► api.Service.GenerateOntology
                                      ├─► 校验连接器/API事件源/文档集 + 钉死每张表的 SyncID
                                      └─► EnqueueOntologyGeneration ─► MySQL(active_key=1 + 每小时限流)
                                                                            │
                                                                            ▼
foundry-ontology-worker ─► 认领 generation
                            ├─► 样例路径（无需模型）: sampleDraft() ─► TableSourceID() 代入内置 Acme 草案
                            └─► 生产路径（多轮协同）: ontologyagent.Generator.Run()
                                                         ├─► SnapshotCache 准备源表与文档
                                                         ├─► gRPC Agent.Turn (密钥走 metadata, 流式记账)
                                                         └─► needs_input（保存状态等用户回答）| done（落不可变 versionId）
```

## 本章任务卡

| 维度 | 说明 |
| --- | --- |
| **要解决什么** | 把选定的同步表与文档集快照锁定为一次可追溯的建模输入，并通过 Ontology Agent（或免模型的样例分支）产出可供下一章加载的 `agent_bundle` 不可变版本 |
| **要实现什么** | 动手实现 2 个函数：`api.Service.GenerateOntology`（固定提交）、`foundry-ontology-worker.sampleDraft`（固定提交）；跟读 2 个核心函数：`ontologyagent.TableSourceID`（固定提交）、`ontologyagent.Generator.Run`（固定提交） |
| **要调用什么** | `sample.Draft`、`ontologyagent.Client.Turn`（gRPC 流式接口）、`SnapshotCache`、MySQL `EnqueueOntologyGeneration` |
| **为什么这样做** | ① 入队瞬间把 `Tables(SyncID)` 和 `DocumentSetIDs` 钉进 `gen.Input`，即便排队期间表又重新同步了，也能准确追溯这份草案是基于哪次同步产出的；② 样例路径 `sampleDraft` 复用完全相同的队列、版本落库与加载准入，让我们在禁掉本地模型的实验环境也能走通完整主链路 |

在同一个学习目录执行准备命令，查看本章需要动手填写的位置：

```bash
step support 07 "$LEARN"
step files 07
```

## 7.1 先把一行数据映射解释给人听：`ontology.toml` 与 `mappings.toml`

先用 Brightmoor 的真实订阅行把本体的两份核心文件看透：
- **`ontology.toml`（业务语义层）**：定义业务实体（如 `Account`、`Subscription`）、属性、关系（如 `subscription_of`）和 Datalog 业务规则；
- **`mappings.toml`（物理来源映射层）**：指明每个实体与关系读哪份物理源、用哪列做行键、怎么绑定到其他实体，以及哪些文档集路由给实体抽取。

打开学习目录里的 `backend/sample/acme.json`，重点看 `mappings.subscriptions` 这一段，把它代入 `SUB-2028` / `ACC-1023` 手算一遍：

```toml
[mappings.subscriptions]
source = "{{table:subscriptions}}"
row_key = ["subscription_id"]

[mappings.subscriptions.bind.account]
type = "Account"
key = { account_id = { field = "account_id", transform = ["upper"] } }
missing = "report"
```

**逐行看这段映射在干什么：**
- **`source = "{{table:subscriptions}}"`**：生成版本时会被替换成这张表的稳定源标识（`TableSourceID`，如 `src_a1b2c3d4e5f60708`），从此映射与易变的显示表名解耦；
- **`row_key = ["subscription_id"]`**：告诉第 8 章的图谱加载器，用 `SUB-2028` 精准定位哪一行发生了增量变化；
- **`bind.account.key` + `transform = ["upper"]` + `missing = "report"`**：把该行的 `account_id` 统一转大写变成 `ACC-1023`，去图里绑定对应的 `Account` 节点；如果发现引用的客户根本不存在，不静默丢弃，而是明确 `report` 记入数据质量报告！

> **两种版本格式的取舍**：[api/ontology.go](../backend/api/ontology.go) 里还有手写 JSON 格式 `foundry_v1`（通过 `CreateOntologyVersion` 校验、用 `SetCurrentOntologyVersion` 乐观锁 CAS 切换当前指针），但真正能交给图谱引擎加载并运行规则的版本格式是 **`agent_bundle`**。因此本章直接沿 `:generate` 入口生成一份可交付给第 8 章的 `agent_bundle` 版本。

## 7.2 从生成请求固定输入：`GenerateOntology`

写 `GenerateOntology` 时，抓住三条核心脉络：
1. **`o` 确定归属**：查出存活本体 `o`，检查目标长度、`load_when_ready` 写权限与首次草稿前置条件（非样例请求还会检查工作区是否配置了 AI 提供方）；
2. **输入清单快照化**：遍历用户选中的连接器、API 事件源（区分 `STRUCTURED` 表映射与 `EXTRACTION` 文档抽取两种模式）和文档集，把每张表的 `(ConnectorID, TableName, SyncID)` 全部钉死进 `gen.Input.Tables`，把文档集 ID 写入 `gen.Input.DocumentSetIDs`；
3. **幂等与限流落库**：先查是否已有活跃生成任务，再由 `EnqueueOntologyGeneration` 在数据库事务里按 `active_key` 唯一键和每小时配额（`perHour`）原子入队；**入队成功之后**才调用标题生成，绝不让被限流拒绝的请求白花标题模型的钱！

在 `backend/api/ontology_generations.go` 实现 `GenerateOntology`：

<details>
<summary>api/ontology_generations.go · (s *Service) GenerateOntology（动手实现，固定提交）</summary>

<!-- implement: backend/api/ontology_generations.go -->

```go
func (s *Service) GenerateOntology(ctx context.Context, req *foundryv1.GenerateOntologyRequest) (*foundryv1.OntologyGenerationResponse, error) {
	o, err := s.liveFoundryOntology(ctx, req.GetWorkspaceId(), req.GetOntologyId())
	if err != nil {
		return nil, err
	}
	ws := o.WorkspaceID
	if utf8.RuneCountInString(req.GetGoal()) > maxOntologyGoalChars {
		return nil, status.Errorf(codes.InvalidArgument, "goal is longer than %d characters", maxOntologyGoalChars)
	}
	if req.GetNoConnectors() && len(req.GetConnectorIds()) > 0 {
		return nil, status.Error(codes.InvalidArgument, "connector_ids must be empty with no_connectors")
	}
	switch name := req.GetSample(); {
	case name == "":
	case name != sample.Acme:
		return nil, status.Errorf(codes.InvalidArgument, "no sample is called %q", name)
	case len(req.GetConnectorIds()) != 1 || len(req.GetDocumentSetIds()) != 1 || len(req.GetEventSources()) > 0:
		return nil, status.Error(codes.InvalidArgument, "a sample is drafted from its database and its documents: name its one connector and its one document set, and no event source")
	case req.GetLoadWhenReady():
		return nil, status.Error(codes.InvalidArgument, "load_when_ready is for a first draft of your own data, not the sample: leave it unset")
	}
	if req.GetLoadWhenReady() {
		if _, write := actor(ctx).Scope(ws); !write.Allows(o.ProjectID) {
			return nil, status.Error(codes.PermissionDenied,
				"loading the draft writes this ontology's database, which you can't write: generate without load_when_ready, or ask a workspace admin for access")
		}
		if o.CurrentVersionID != nil {
			return nil, status.Error(codes.FailedPrecondition,
				"this ontology already has a current version: load_when_ready is for its first draft only; generate without it, then load the draft you choose")
		}
	}
	// The sample's draft is ready-made: no model drafts or titles it, so it
	// needs no AI provider.
	if req.GetSample() == "" {
		if err := s.requireAI(ctx, ws); err != nil {
			return nil, err
		}
	}
	// Refused before the tables are read; Enqueue still refuses one that races in.
	switch _, err := s.deps.DB.GetActiveOntologyGeneration(ctx, o.ID); {
	case err == nil:
		return nil, status.Error(codes.AlreadyExists, generationLive)
	case !errors.Is(err, foundrystore.ErrNotFound):
		return nil, status.Errorf(codes.Internal, "get live ontology generation: %v", err)
	}
	connectors, err := s.deps.DB.ListConnectors(ctx, ws)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list connectors: %v", err)
	}
	byID := map[string]*foundrymodel.Connector{}
	for _, c := range connectors {
		byID[c.ID] = c
	}
	for _, want := range req.GetConnectorIds() {
		switch c, ok := byID[want]; {
		case !ok:
			return nil, status.Errorf(codes.NotFound, "connector %s not found", want)
		case c.Kind == foundrymodel.ConnectorKindEvents:
			return nil, status.Errorf(codes.InvalidArgument, "connector %s is an API source: choose it in event_sources, with a mode", want)
		}
	}
	gen := &foundrymodel.OntologyGeneration{ID: id.New(), WorkspaceID: ws, OntologyID: o.ID}
	for _, c := range connectors {
		if c.Kind == foundrymodel.ConnectorKindEvents || req.GetNoConnectors() || len(req.GetConnectorIds()) > 0 && !slices.Contains(req.GetConnectorIds(), c.ID) {
			continue
		}
		tables, err := s.deps.DB.ListConnectorTables(ctx, ws, c.ID)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "list connector %s tables: %v", c.ID, err)
		}
		for _, t := range tables {
			gen.Input.Tables = append(gen.Input.Tables, foundrymodel.OntologyGenerationTable{ConnectorID: c.ID, Table: t.TableName, SyncID: t.SyncID})
		}
	}
	sets, err := s.deps.DB.ListFoundryDocumentSets(ctx, ws)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list document sets: %v", err)
	}
	// wanted are the sets the generation reads: those chosen, and the own set
	// of each source it extracts.
	wanted := slices.Clone(req.GetDocumentSetIds())
	picked := map[string]bool{}
	for _, pick := range req.GetEventSources() {
		c, ok := byID[pick.GetConnectorId()]
		switch {
		case !ok:
			return nil, status.Errorf(codes.NotFound, "connector %s not found", pick.GetConnectorId())
		case c.Kind != foundrymodel.ConnectorKindEvents:
			return nil, status.Errorf(codes.InvalidArgument, "connector %s is not an API source: choose it in connector_ids", c.ID)
		case picked[c.ID]:
			return nil, status.Errorf(codes.InvalidArgument, "event_sources names the API source %s twice", c.ID)
		}
		picked[c.ID] = true
		switch pick.GetMode() {
		case foundryv1.FoundryEventSourceMode_FOUNDRY_EVENT_SOURCE_MODE_STRUCTURED:
			tables, err := s.deps.DB.ListConnectorTables(ctx, ws, c.ID)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "list connector %s tables: %v", c.ID, err)
			}
			// A sync over no batches publishes an empty table, so a table alone
			// is not enough: the draft needs rows to map.
			i := slices.IndexFunc(tables, func(t *foundrymodel.ConnectorTable) bool { return t.TableName == "events" && t.RowCount > 0 })
			if i < 0 {
				return nil, status.Errorf(codes.FailedPrecondition,
					"the API source %q has no pieces in its table yet: send some, and wait for its first sync (about a minute)", c.Name)
			}
			gen.Input.Tables = append(gen.Input.Tables, foundrymodel.OntologyGenerationTable{ConnectorID: c.ID, Table: tables[i].TableName, SyncID: tables[i].SyncID})
		case foundryv1.FoundryEventSourceMode_FOUNDRY_EVENT_SOURCE_MODE_EXTRACTION:
			var stored struct {
				TextField string `json:"text_field"`
			}
			if err := json.Unmarshal(c.Config, &stored); err != nil {
				return nil, status.Errorf(codes.Internal, "read API source %s settings: %v", c.ID, err)
			}
			if stored.TextField == "" {
				return nil, status.Errorf(codes.FailedPrecondition, "the API source %q has no text field: choose the field that holds each piece's text "+
					"on its page in Foundry, then wait for its next sync", c.Name)
			}
			// A source's set appears with its first document, and a sync after
			// its text field is cleared empties it.
			i := slices.IndexFunc(sets, func(set *foundrymodel.FoundryDocumentSet) bool {
				return set.Owner != nil && set.Owner.ConnectorID == c.ID && set.Owner.Stream == connector.EventsStream
			})
			if i < 0 || sets[i].Documents == 0 {
				return nil, status.Errorf(codes.FailedPrecondition,
					"the API source %q has no pieces as documents yet: send some, and wait for its next sync (about a minute)", c.Name)
			}
			wanted = append(wanted, sets[i].ID)
		default:
			return nil, status.Errorf(codes.InvalidArgument, "choose how this ontology reads the API source %s: structured mappings or entity extraction", c.ID)
		}
	}
	for _, want := range req.GetDocumentSetIds() {
		i := slices.IndexFunc(sets, func(set *foundrymodel.FoundryDocumentSet) bool { return set.ID == want })
		switch {
		case i < 0:
			return nil, status.Errorf(codes.NotFound, "document set %s not found", want)
		case sets[i].Owner != nil && sets[i].Owner.ConnectorKind == foundrymodel.ConnectorKindEvents:
			return nil, status.Errorf(codes.InvalidArgument,
				"document set %s holds the API source %s's pieces: choose that source in event_sources with mode extraction", want, sets[i].Owner.ConnectorID)
		}
	}
	for _, set := range sets {
		if slices.Contains(wanted, set.ID) {
			gen.Input.DocumentSetIDs = append(gen.Input.DocumentSetIDs, set.ID)
		}
	}
	// The agent's turn is sized for a workspace's maxDocumentSets sets; one
	// that inherited more from its ontologies picks among them.
	if len(gen.Input.DocumentSetIDs) > maxDocumentSets {
		return nil, status.Errorf(codes.InvalidArgument, "a generation reads at most %d document sets; choose fewer", maxDocumentSets)
	}
	files, err := s.deps.DB.ListReadFoundryTableDocuments(ctx, ws, gen.Input.DocumentSetIDs)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list table files: %v", err)
	}
	for _, f := range files {
		gen.Input.Documents = append(gen.Input.Documents, foundrymodel.OntologyGenerationDocument{ID: f.ID, SetID: f.SetID})
	}
	if name := req.GetSample(); name != "" {
		for _, t := range sample.Tables {
			if !slices.ContainsFunc(gen.Input.Tables, func(g foundrymodel.OntologyGenerationTable) bool { return g.Table == t }) {
				return nil, status.Errorf(codes.FailedPrecondition, "the sample's table %s isn't synced: wait for its database's first sync", t)
			}
		}
		gen.Input.Sample = name
	}
	tables := len(gen.Input.Tables) + len(gen.Input.Documents)
	if tables == 0 {
		text, err := s.deps.DB.CountReadableFoundryTextDocuments(ctx, ws, gen.Input.DocumentSetIDs)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "count documents: %v", err)
		}
		if text == 0 {
			return nil, status.Error(codes.FailedPrecondition, "connect your data or upload documents first: a generation reads at least one synced table, "+
				"one CSV, TSV, JSON, JSONL or Parquet file that has been read, or one document set holding Markdown, MDX, text or a PDF whose text has been read")
		}
	}
	if limit := s.deps.Cfg.Foundry.Ontology.MaxTables; limit > 0 && tables > limit {
		return nil, status.Errorf(codes.InvalidArgument,
			"these connectors and sets have %d tables (%d synced, %d files) and one generation covers at most %d; choose fewer connectors or sets",
			tables, len(gen.Input.Tables), len(gen.Input.Documents), limit)
	}
	if o.CurrentVersionID != nil {
		gen.Input.BaseVersionID = *o.CurrentVersionID
	}
	gen.Input.LoadWhenReady = req.GetLoadWhenReady()
	if goal := req.GetGoal(); goal != "" {
		gen.Goal = &goal
	}
	if userID := actor(ctx).UserID; userID != "" {
		gen.RequestedByUserID = &userID
	}
	perHour := s.deps.Cfg.Foundry.Ontology.PerHour
	err = s.deps.DB.EnqueueOntologyGeneration(ctx, gen, perHour)
	switch {
	case errors.Is(err, foundrystore.ErrConflict):
		return nil, status.Error(codes.AlreadyExists, generationLive)
	case errors.Is(err, foundrystore.ErrLimitExceeded):
		return nil, status.Errorf(codes.ResourceExhausted, "a workspace may start %d ontology generations an hour; try again later", perHour)
	case errors.Is(err, foundrystore.ErrNotFound):
		// Deleted, or its workspace was, since it was read above.
		return nil, status.Error(codes.NotFound, "ontology not found")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "queue ontology generation: %v", err)
	}
	// Titled once queued, so a request the cap refuses never pays for a title.
	// Waits on the title model at most ontologygen.TitleTimeout, and never
	// fails the generation. A sample's title is its draft's.
	if gen.Input.Sample != "" {
		if err := s.deps.DB.SetOntologyGenerationTitle(ctx, gen.ID, sample.Title); err != nil {
			log.From(ctx).Warn("title ontology generation failed", "generation", gen.ID, "err", err)
		}
	} else if gen.Goal != nil {
		if title := s.deps.GenerationTitles.Title(ctx, ws, gen.ID, *gen.Goal); title != "" {
			if err := s.deps.DB.SetOntologyGenerationTitle(ctx, gen.ID, title); err != nil {
				log.From(ctx).Warn("title ontology generation failed", "generation", gen.ID, "err", err)
			}
		}
	}
	// Just queued: no result to withhold.
	return s.ontologyGenerationResponse(ctx, o.ID, gen.ID, false)
}
```

</details>

**逐行看 `GenerateOntology`：**
- **样例分支豁免 AI 检查（`req.GetSample() == ""` 才调 `requireAI`）**：保证教学与产品试用环境无需配置商业 LLM 也能走完建库、生成、版本入库全链路，同时严格校验样例所需的 6 张表是否都已同步。
- **记录 `BaseVersionID = *o.CurrentVersionID`**：如果本体已有老版本，记录基线版本号，下游 Agent 就能只针对“新加入的表或文档集”增量发问，而不是推倒重来。
- **标题失败绝不拖垮生成任务**：`SetOntologyGenerationTitle` 出错只打 `Warn` 日志，主流程照常返回已入队的 `generation.id`。

## 7.3 后台如何生成草案：`sampleDraft`、`TableSourceID` 与 `Generator.Run`

后台 `foundry-ontology-worker` 领走这条 `generation` 后，走两条殊途同归的路径：
- **样例路径（`sampleDraft`）**：把 `gen.Input.Tables` 里 6 张真实同步表用 `TableSourceID` 算出稳定源标识，再把 `DocumentSetIDs[0]` 一并代入仓库内置的 Acme 样例草案，立刻产出格式为 `agent_bundle` 的合法版本定义；
- **真实 Agent 多轮协同路径（`Generator.Run`）**：走 gRPC 调用外部 Ontology Agent 的 `Turn` 流式接口，支持 `needs_input` 挂起等待业务方回答问题后再续跑，直到 `done` 落库！

在 `backend/workers/foundry-ontology-worker/task.go` 实现 `sampleDraft`：

<details>
<summary>workers/foundry-ontology-worker/task.go · sampleDraft（动手实现，固定提交）</summary>

<!-- implement: backend/workers/foundry-ontology-worker/task.go -->

```go
func sampleDraft(gen *model.OntologyGeneration) (ontologygen.Result, error) {
	result := ontologygen.Result{Format: model.OntologyFormatAgentBundle}
	sources := map[string]string{}
	for _, t := range gen.Input.Tables {
		sources[t.Table] = ontologyagent.TableSourceID(t.ConnectorID, t.Table)
	}
	set := ""
	if len(gen.Input.DocumentSetIDs) > 0 {
		set = gen.Input.DocumentSetIDs[0]
	}
	var err error
	if result.Definition, err = sample.Draft(gen.Input.Sample, sources, set); err != nil {
		return result, &ontologygen.Failure{Message: "the sample's database is missing a table: add the sample again", Permanent: true, Err: err}
	}
	return result, nil
}
```

</details>

接着跟读两个已就位的关键函数——`TableSourceID` 与完整多轮建模状态机 `Generator.Run`：

<details>
<summary>ontologyagent/ask.go · TableSourceID（跟读已有函数，固定提交）</summary>

<!-- implement: backend/ontologyagent/ask.go -->

```go
func TableSourceID(connectorID, table string) string {
	sum := sha256.Sum256([]byte(connectorID + "\x00" + table))
	return "src_" + hex.EncodeToString(sum[:8])
}
```

</details>
<details>
<summary>ontologyagent/generator.go · (g *Generator) Run（跟读已有函数，固定提交）</summary>

<!-- implement: backend/ontologyagent/generator.go -->

```go
func (g *Generator) Run(ctx context.Context, gen *model.OntologyGeneration) (ontologygen.Result, error) {
	result := ontologygen.Result{Format: model.OntologyFormatAgentBundle}
	infoCtx, cancelInfo := context.WithTimeout(ctx, agentReadyWait)
	info, err := g.Agent.Info(infoCtx)
	cancelInfo()
	if err != nil {
		return result, &ontologygen.Failure{Message: "the ontology agent is unavailable; Helix will retry", Err: err}
	}
	if info.GetContractVersion() != ContractVersion {
		return result, &ontologygen.Failure{Permanent: true,
			Message: fmt.Sprintf("the ontology agent speaks contract %s, not %s", info.GetContractVersion(), ContractVersion)}
	}
	deleting, err := g.DB.WorkspaceDeleting(ctx, gen.WorkspaceID)
	if errors.Is(err, foundrystore.ErrNotFound) || err == nil && deleting {
		return result, &ontologygen.Failure{Message: "the workspace was deleted", Permanent: true}
	}
	if err != nil {
		return result, &ontologygen.Failure{Message: "could not read the synced data; Helix will retry", Err: fmt.Errorf("load workspace: %w", err)}
	}
	draft, err := g.AI.Draft(ctx, gen.WorkspaceID, info.GetProviders())
	if err != nil {
		return result, err
	}
	result.Model, result.ModelProvider = draft.Models.Draft.Name, string(draft.Models.Endpoint.Provider.Kind())
	files, _, err := ResolveDocumentTables(ctx, g.DB, gen.WorkspaceID, gen.Input.Documents, gen.Input.DocumentSetIDs)
	if err != nil {
		return result, &ontologygen.Failure{Message: "could not read the documents; Helix will retry", Err: err}
	}
	cache := &SnapshotCache{DB: g.DB, Snapshots: g.Snapshots, WorkDir: g.WorkDir, Dir: GenerationCache, MaxBytes: g.MaxWorkBytes, Now: g.Now}
	sources, err := cache.Sources(ctx, gen.WorkspaceID, gen.Input.Tables, files)
	if err != nil {
		return result, err
	}
	defer func() { _ = os.RemoveAll(filepath.Join(g.WorkDir, "generations", gen.ID)) }() // best-effort: the next attempt starts afresh
	documents, err := g.stageDocumentSets(ctx, gen)
	if err != nil {
		return result, &ontologygen.Failure{Message: "could not read the documents; Helix will retry", Err: err}
	}
	sources = append(sources, documents...)
	if !slices.ContainsFunc(sources, func(s Source) bool { return s.Kind == SourceTable || len(s.Documents) > 0 }) {
		return result, &ontologygen.Failure{Permanent: true,
			Message: "nothing to generate from is left: the files and documents chosen were deleted or moved; choose others and try again"}
	}
	profiles, err := g.enrichmentSource(ctx, gen)
	if err != nil {
		return result, err
	}
	sources = append(sources, profiles...)
	request := TurnRequest{SessionID: gen.ID, RequestID: gen.ID, Sources: sources, Limits: g.Limits, Models: draft.Models}
	if asked := gen.Questions; asked != nil && asked.Answers != nil {
		if len(gen.TurnState) == 0 {
			return result, &ontologygen.Failure{Permanent: true, Message: "the ontology agent's session for these answers was lost; generate again"}
		}
		request.RequestID = fmt.Sprintf("%s.%d", gen.ID, asked.DraftRev)
		request.State, request.Input = gen.TurnState, Feedback{DraftRev: asked.DraftRev, Answers: asked.Answers}
	} else {
		start := Start{Workflow: defaultWorkflow, Goals: []string{}}
		if gen.Goal != nil && *gen.Goal != "" {
			start = Start{Workflow: *gen.Goal, Goals: []string{*gen.Goal}}
		}
		if drafted, ok := g.draftedFrom(ctx, gen); ok {
			start.Workflow += NewSourcesBrief(NewSources(sources, drafted))
		}
		request.Input = start
	}
	body, err := json.Marshal(request)
	if err != nil {
		return result, fmt.Errorf("encode turn request: %w", err)
	}

	var events int
	var spent Usage
	turnCtx, cancelTurn := context.WithTimeout(ctx, time.Duration(g.Limits.MaxWallSecs)*time.Second+TurnTail)
	defer cancelTurn()
	raw, err := g.Agent.Turn(turnCtx, body, draft.Key, func(e json.RawMessage) {
		events++
		var line struct {
			Event string    `json:"event"`
			Usage *Usage    `json:"usage"`
			Model *ModelRef `json:"model"`
		}
		if json.Unmarshal(e, &line) != nil {
			return
		}
		switch {
		case line.Event == "usage" && line.Usage != nil:
			spent = *line.Usage
		case line.Event == "turn_started" && line.Model != nil && line.Model.Name != "":
			result.Model, result.ModelProvider = line.Model.Name, string(line.Model.Provider)
		}
	})
	if err != nil {
		tokens(&result, spent)
		return result, turnFailure(err, events > 0)
	}
	turn, err := DecodeTurnResult(raw)
	if err != nil {
		tokens(&result, spent)
		return result, &ontologygen.Failure{Message: "the ontology agent returned a result Helix can't read", Permanent: true, Err: err}
	}
	tokens(&result, turn.Usage)
	switch turn.Status.Kind {
	case StatusDone, StatusBudgetExhausted:
	case StatusNeedsInput:
		// Each question is read as agentquestion takes it, its ids unique.
		var questions []model.OntologyQuestion
		err := json.Unmarshal(turn.Questions, &questions)
		for i, q := range questions {
			if err == nil && slices.ContainsFunc(questions[:i], func(p model.OntologyQuestion) bool { return p.ID == q.ID }) {
				err = fmt.Errorf("question %s is asked twice", q.ID)
			}
		}
		switch {
		case err != nil:
			return result, &ontologygen.Failure{Message: "the ontology agent returned a result Helix can't read", Permanent: true, Err: err}
		case !slices.ContainsFunc(questions, func(q model.OntologyQuestion) bool { return q.Blocking }):
			return result, &ontologygen.Failure{Message: "the ontology agent asked for input without a question", Permanent: true}
		case len(turn.State) > maxStateBytes:
			return result, &ontologygen.Failure{Permanent: true,
				Message: fmt.Sprintf("the ontology agent's session is %d KiB; Helix keeps sessions of up to %d MiB", len(turn.State)>>10, maxStateBytes>>20)}
		}
		result.Asked = &model.OntologyGenerationAsked{State: turn.State, DraftRev: turn.DraftRev, Questions: questions}
		return result, nil
	case StatusStaleDraft:
		return result, &ontologygen.Failure{Message: "the answers were for an earlier draft of the ontology agent's; generate again", Permanent: true}
	case StatusModelFailed:
		return result, draft.Failure(ctx, turn.Status.Failure)
	case StatusSourceUnavailable:
		// The next attempt downloads every file again. Only this generation
		// reads them: the worker runs one at a time.
		cache.Forget(sources)
		return result, &ontologygen.Failure{Message: "the ontology agent could not read a synced table; Helix will retry",
			Err: fmt.Errorf("source %s unavailable", turn.Status.Source)}
	case StatusInvalidInput:
		return result, &ontologygen.Failure{Message: "the ontology agent refused the request", Permanent: true}
	default:
		return result, &ontologygen.Failure{Message: "the ontology agent ended a draft's turn as " + string(turn.Status.Kind), Permanent: true}
	}
	// The website reads the questions at the top level, so the draft's own copy goes.
	var view, inner map[string]json.RawMessage
	if err := json.Unmarshal(turn.Draft, &view); err != nil {
		return result, fmt.Errorf("read agent draft: %w", err)
	}
	if err := json.Unmarshal(view["draft"], &inner); err != nil {
		return result, fmt.Errorf("read agent draft: %w", err)
	}
	delete(inner, "questions")
	if view["draft"], err = json.Marshal(inner); err != nil {
		return result, fmt.Errorf("encode agent draft: %w", err)
	}
	drafted, err := json.Marshal(view)
	if err != nil {
		return result, fmt.Errorf("encode agent draft: %w", err)
	}
	definition, err := json.Marshal(Definition{
		Format: string(model.OntologyFormatAgentBundle), Status: turn.Status.Kind, OntologyTOML: turn.OntologyTOML,
		MappingsTOML: turn.MappingsTOML, Draft: drafted, Questions: turn.Questions, Summary: turn.Summary, Rules: turn.Rules, Usage: turn.Usage,
	})
	if err != nil {
		return result, fmt.Errorf("encode agent draft: %w", err)
	}
	if len(definition) > maxDefinitionBytes {
		return result, &ontologygen.Failure{Permanent: true,
			Message: fmt.Sprintf("the ontology agent's draft is %d KiB; Helix stores drafts of up to %d MiB", len(definition)>>10, maxDefinitionBytes>>20)}
	}
	result.Definition = definition
	return result, nil
}
```

</details>

**逐行看 `TableSourceID` 与 `Generator.Run`（五个核心工程亮点）：**
1. **`TableSourceID` 用 `connectorID + "\x00" + table` 做 SHA-256 前 8 字节编码**：中间插空字节 `\x00` 彻底杜绝拼接碰撞（如 `("a_b", "c")` vs `("a", "b_c")`），同时把任意长度、带空格或点号的表名统一收敛成 20 字符的合法 TOML 标识符 `src_<16位十六进制>`。
2. **流中途失败也要记账（`tokens(&result, spent)`）**：LLM 厂商对中途断流前已输出的 Token 照常计费，回调里实时记下 `spent`，即使 `g.Agent.Turn` 返回错误也不能漏账。
3. **多轮续跑幂等键 `fmt.Sprintf("%s.%d", gen.ID, asked.DraftRev)`**：首轮用 `gen.ID`，用户回答问题后续跑按草案版本号拼接，重试绝不误重放。
4. **`StatusSourceUnavailable` → `cache.Forget(sources)`**：一旦 Agent 报告本地工作目录里的缓存表读不到或损坏，立刻清掉对应缓存条目并重试，下次自动从 S3 重新拉取。
5. **去重 `delete(inner, "questions")`**：顶层 `Definition.Questions` 已存了一份问题清单，删掉嵌套 `draft.questions` 里的重复副本，避免白白浪费 3 MiB 的存储上限。

## 7.4 验收：用前面章节的真实连接器与文档集，生成可交付的 `versionId`

### 第一步：重启本章程序，创建项目、数据库目录、本体并发起生成

终端一重新运行 `build_foundry` 和 `run_foundry`。操作终端沿用前面章节留下的 `$LAB/foundry-url`、`$LAB/connector-id` 和 `$LAB/set-id`（若之前已创建过本体，直接复用保存的 `$LAB/ontology-url`）：

```bash
F=$(cat "$LAB/foundry-url")
WS=$(foundry_api "$API/v1/workspaces" | jq -er '.workspaces[0].id')
PROJECT=$(jq -n --arg w "$WS" '{workspaceId:$w,slug:"acme-study",displayName:"Acme study"}' |
  foundry_api "$API/v1/projects" -d @- | jq -er '.id')
TENANT=$(jq -n --arg p "$PROJECT" '{projectId:$p,slug:"customers",name:"Customers"}' |
  foundry_api "$API/v1/tenants" -d @- | jq -er '.tenant.id')
OID=$(jq -n --arg t "$TENANT" '{tenantId:$t,name:"Acme Corp customers",clientToken:"acme-customers"}' |
  foundry_api "$F/ontologies" -d @- | jq -er '.ontology.id')
ONT="$F/ontologies/$OID"
printf '%s\n' "$ONT" > "$LAB/ontology-url"
GEN=$(jq -n --arg c "$(cat "$LAB/connector-id")" --arg s "$(cat "$LAB/set-id")" \
  '{sample:"acme",connectorIds:[$c],documentSetIds:[$s],goal:"Understand the Brightmoor renewal"}' |
  foundry_api "$ONT:generate" -d @- | jq -er '.generation.id')
```

### 第二步：轮询 `generation.resultVersionId`，检查不可变版本并跑完包内单测

```bash
for i in $(seq 1 90); do
  foundry_api "$ONT/generations/$GEN" > "$LAB/generation.json" || break
  jq -e '.generation.resultVersionId | strings | length > 0' "$LAB/generation.json" >/dev/null && break
  sleep 1
done
jq -er '.generation.resultVersionId' "$LAB/generation.json" > "$LAB/version-id"
foundry_api "$ONT/versions/$(cat "$LAB/version-id")" | jq '.version | {id,format,generationId}'
go -C "$LEARN/backend" test -count=1 ./workers/foundry-ontology-worker ./ontologyagent -run 'Test(FoundryOntologyWorkerSample|Generator|LoadRefusal)$'
step check 07 "$LEARN"
```

预期观察：
- 几秒内 `generation.resultVersionId` 就绪并写入 `$LAB/version-id`；
- `GET /versions/{id}` 显示 `format: "agent_bundle"` 且 `generationId` 精确指向刚才的 `GEN`（将**生成任务**与**不可变版本**清晰解耦）；
- 包内单测覆盖样例 worker、真实 `Generator.Run` 多轮状态机以及 `LoadRefusal` 准入门禁；
- `step check 07 "$LEARN"` 匹配。

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| `:generate` 报 `the sample's table ... isn't synced` | 第 4～5 章尚未成功同步全部 6 张 Acme 表 | 检查 `GET $F/connectors/$(cat "$LAB/connector-id")` 的 `tables` 列表 |
| 轮询 90 秒一直拿不到 `resultVersionId` | `foundry-ontology-worker` 未启动，或 `sampleDraft` 未正确拼入 6 张表的 `TableSourceID` | 查看终端一 `foundry-ontology-worker` 日志 |
| `step check 07` 报差异 | 改动了跟读函数的原有内容 | 运行 `step diff 07` 对照检查 |

**新的症状出现了**：现在我们拿到了合法的不可变版本 `$LAB/version-id`，它清清楚楚定义了 `Account`、`Subscription`、关系和规则，但这还只是一张“蓝图”——HelixDB 图数据库里一个节点和一条边都还没写进去！怎么防止重复点击产生两份重复加载、怎么拦住未评完规则的半成品草案、怎么让 `graph-worker` 钉死快照、以及在后续只改了 1 行数据时安全判断是否能走极速增量 Diff Reload？第 8 章，我们进入 **HelixDB 接入、图谱加载与增量刷新**！

[上一章 · 文件源、非结构化文档与解析流水线](06-files-and-documents.md)

[下一章 · HelixDB 接入、图谱加载与增量刷新](08-helixdb-and-knowledge-graph.md)
