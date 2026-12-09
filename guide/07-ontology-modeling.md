# 第 7 章：Ontology 建模、Agent 协同与版本管理

现在有一份可以重读的订阅快照和一个文档集。要让 Foundry 理解“两张表说的是同一位客户”，还差两样东西：业务定义，以及定义中的字段在输入数据里的位置。

在同一个学习目录执行 `step support 07 "$LEARN"`，用 `step files 07` 查看编辑位置。

## 7.1 先把一行解释给人听

`SUB-2028` 是订阅，`ACC-1023` 是它所属的客户。订阅主键区分两笔订阅，客户键把它接到已有的 Account。`ontology.toml` 描述 Account、Subscription 和它们之间的关系；`mappings.toml` 说明读取哪份输入、怎样用行字段填实体键，以及一份文档能补充哪些信息。读学习目录的 `backend/sample/acme.json` 时，先只展开 `mapping.subscriptions`：`row_key` 指向订阅行，`subscription_of` 把订阅接到客户。

把样例映射中的这两行代入一笔订阅，看两个键的用途。`source` 在生成时被替换为这张表的稳定标识。`row_key` 帮助加载器找回发生变化的行；`bind.account.key` 从该行的客户字段找到图里的 Account。

```toml
[mappings.subscriptions]
source = "{{table:subscriptions}}"
row_key = ["subscription_id"]

[mappings.subscriptions.bind.account]
type = "Account"
key = { account_id = { field = "account_id", transform = ["upper"] } }
missing = "report"
```

生成前先解释一个取舍。`CreateOntologyVersion` 可以验证手填的 Definition v1，`SetCurrentOntologyVersion` 用调用者预期的版本号更新当前指针，避免覆盖并发修改。图加载需要另一种格式 `agent_bundle`。所以这里直接沿生成请求得到可以交给下一章的版本。[两种版本的入口](../backend/api/ontology.go)

## 7.2 从生成请求固定输入

写 `GenerateOntology` 时沿三处变量读：`o` 决定本体和工作区，`gen.Input.Tables` 为每张表记住连接器、表名和同步 ID，`DocumentSetIDs` 指定允许读取哪些集合。即使生成排队期间又同步了数据，请求所引用的输入也能追溯。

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

后台接走 generation 后，普通草案由 `Generator.Run` 准备输入、检查协议、发起一轮生成并解释结果。`needs_input` 会保存待回答的问题，回答沿同一 generation 继续。样例走 `sampleDraft`，将六张表的稳定 source ID 和文档集 ID 代入仓库已经保存的草案。它同时保留了生产的队列、版本落库和加载准入，适合在禁用模型时跟写。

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

## 7.3 生成一份可交付的版本

重新启动本章程序。先创建项目和数据库目录项，再在该数据库上创建本体。`F`、`connector-id` 和 `set-id` 都来自前面的章。下面的创建命令以新实验为起点；已创建时继续使用保存的本体 URL。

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

轮询 generation 的 `resultVersionId`；将**版本**与**生成任务**分开保存。样例草案已评估过它的规则。普通草案还必须检查结束状态和规则覆盖数；`LoadRefusal` 也会拒绝无法追溯到 generation 的版本。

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

`versionId` 标识定义，暂时还没有可供查询的图。下一章沿这个版本发出第一条加载请求。

[上一章 · 文件源、非结构化文档与解析流水线](06-files-and-documents.md)

[下一章 · HelixDB 接入、图谱加载与增量刷新](08-helixdb-and-knowledge-graph.md)
