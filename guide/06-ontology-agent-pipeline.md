# 第 6 章：Ontology Agent 协同流水线（建模、映射、抽取与加载）

**上一章留下的问题**：我们已经打通了本体语义模型、映射路由与不可变版本，但面对真实多源表和海量非结构化文档，还要解决四个关键协同难题：
1. 怎么把用户的 Anthropic/OpenAI/Ollama API Key 传给回环 Sidecar，同时从类型系统层面保证它**永远不会被打印到日志或序列化进 JSON**？
2. 什么版本的本体草案才配加载进生产图谱？如果草案跑到一半预算耗尽或有规则没测完怎么办？
3. AI 建模遇到业务歧义时，怎么暂停下来向人提问（`needs_input`），保存不透明的会话状态 `turn_state`，等人回答后原样续跑？
4. 表数据只变了 3 行时，如何精准判断能否走极速增量 **Diff Reload（`ChangeFile`）**？以及 `GraphWorker` 往 HelixDB 写数据时，万一 MySQL 断网导致续约超时，怎么用**本地时间硬围栏**在租约失效前强行掐断写连接，杜绝双写脑裂？

**本章的做法**：先总览 Foundry 与 Ontology Agent 的 14 个 gRPC RPC 分工，再亲手实现这条协同流水线上最硬核的 **5 个核心生产函数**。

```text
先看哪一层要改（第 6 章 5 个手写单元）：
backend/ontologyagent/key.go                    → NewModelKey         防日志泄漏与防 JSON 序列化的密钥封装
backend/ontologyagent/generator.go              → LoadRefusal         加载准入门禁（仅 done + 全规则已评估可加载）
                                                → (*Generator).Run    多轮 Turn 建模状态机（含 needs_input 问答循环）
backend/workers/foundry-graph-worker/changes.go → fitsChangeFile      Diff Reload 增量变更文件准入判定
backend/workers/foundry-graph-worker/task.go    → (*Task).renewLease  租约硬围栏（Lease - HelixTimeoutSecs 自动熔断）
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 安全、可控、可中断续跑地编排 Ontology Agent 完成“交互式建模 → 结构化三阶段/增量加载 → 文档抽取与制品重放” |
| **要实现什么** | `ontologyagent-NewModelKey`、`ontologyagent-LoadRefusal`、`ontologyagent-Generator-Run`、`graphworker-fitsChangeFile`、`graphworker-renewLease`（5 个生产函数） |
| **要调用什么** | gRPC 回环 14 RPC、`x-foundry-model-key` Metadata、`SnapshotCache` `/work` 暂存、`time.NewTimer` 硬围栏 |
| **为什么这样做** | 控制面牢牢守住密钥边界、契约版本锁、磁盘预算、准入闸门与租约围栏，把复杂的 LLM 多步规划和 Datalog 编译干净地交给只读挂载的 Sidecar |

## 6.1 准备本章工作区

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 06 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 06 | grep "^edit"
```

## 6.2 14 个 gRPC RPC 全景与防泄漏 `ModelKey`（`ontologyagent/key.go`）

Foundry 与 Ontology Agent 跑在同一个 `pod` 网络命名空间里，通过 `127.0.0.1` gRPC 通信（消息上限 `32 MiB`，契约版本锁定 `4.26.0`）：
- **握手**：`GetInfo`（核对 `contract_version` 与支持的厂商列表）
- **建模**：`Turn`（流式多轮起草）、`Revise`（干跑校验人工编辑）、`Title`（<=60 字标题）
- **建图**：`Ingest`（结构化 Create/Resolve/Sweep 三阶段 + Diff Reload）、`Extract`（文档抽取 + S3 Artifact `$0` 重放 + 决策回写）、`DeleteLoad`（分批 <=5000 清理）、`Clues`（富化线索流）
- **读图与召回**：`Read`（7 类实时规则读取）、`Ask`（流式多步带引用问答）
- **治理与评测**：`Audit`（自愈分页审计）、`Compare`（增量 vs 全量漂移比对）、`Assess`（用例 LLM 裁判）、`Probe`（5 角色能力探针）、`Check`（三臂统计门禁）

为了防止 API Key 误进日志或请求体 JSON，`backend/ontologyagent/key.go` 用指针字段包装密钥，并重写 `String()`/`Format()`/`LogValue()` 返回 `"[redacted]"`、重写 `MarshalJSON()`/`MarshalText()` 直接返回错误。在 `key.go` 中实现构造器 `NewModelKey`：

<!-- implement: ontologyagent-NewModelKey -->

```go
func NewModelKey(key string) ModelKey {
	if key == "" {
		return ModelKey{}
	}
	return ModelKey{v: &key}
}
```

**逐行看 `NewModelKey`：**
- 空字符串显式返回零值 `ModelKey{}`（`IsZero() == true`，例如本地无密钥 Ollama），非空才分配指针，确保调用侧能严格区分“无密钥”和“已设密钥”。

## 6.3 本体加载准入门禁：`LoadRefusal`（`ontologyagent/generator.go`）

不是每一份存进 `ontology_versions` 的草案都可以加载进 HelixDB！手写 `foundry_v1`、因预算耗尽提前中止的 `budget_exhausted` 草案、或还有 Datalog 规则尚未完成实测评估的草案，都必须被清晰拒绝并给出人话提示。

在 `backend/ontologyagent/generator.go` 实现 `LoadRefusal`：

<!-- implement: ontologyagent-LoadRefusal -->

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

**逐行看 `LoadRefusal`：**
- 返回 `(reason string, err error)` 二元组把**业务拒绝原因**（给用户看的明确提示）和**数据损坏系统错误**（JSON 解析失败）清晰分开。
- `def.Rules.Evaluated != def.Rules.Count` 是硬红线：每一条声明的 Datalog 规则/约束都必须在采样数据上实际跑出 `EvidenceCard` 才允许上线加载！

## 6.4 多轮交互建模状态机：`Generator.Run`（`ontologyagent/generator.go`）

现在来看全项目最完整、最能体现工程细致度的一段核心代码——`(*Generator).Run`（168 行，涵盖契约校验、工作区存活检查、模型解析、`/work` 缓存暂存表与样本文件、区分首轮 `Start` 与回答续跑 `Feedback`、流式采集 `usage` 计费、校验 `needs_input` 问题去重与 `4 MiB` 状态上限、`StatusSourceUnavailable` 清缓存重试、剥离重复 `draft.questions` 并校验 `3 MiB` 定义上限）：

<!-- implement: ontologyagent-Generator-Run -->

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

**逐行看 `Generator.Run` 的五个精巧细节：**
1. **即使流中途出错也把 `spent` 计入 `result`（`tokens(&result, spent)`）**：LLM 厂商对失败前已生成的 Token 照样计费，不能因为 RPC 报了错就漏记花费！
2. **迭代新数据源提示（`NewSourcesBrief`）**：如果是基于老版本追加了新表或新文档集，自动在 `Workflow` 末尾附加新增源清单，引导 Agent 优先针对新增源发问而不是推倒重来。
3. **幂等 `RequestID = fmt.Sprintf("%s.%d", gen.ID, asked.DraftRev)`**：首轮用 `gen.ID`，回答续跑按草案版本号拼接，重试绝不误重放。
4. **`StatusSourceUnavailable` → `cache.Forget(sources)`**：若本地 `/work` 缓存里的解压文件损坏或被意外清掉，立刻清除缓存条目并触发重试重新从 S3 下载！
5. **去重 `delete(inner, "questions")`**：顶层 `Definition.Questions` 已存了一份问题，删掉 `draft.questions` 里的重复副本，避免浪费 `3 MiB` 的存储空间。

## 6.5 极速增量刷新 Diff Reload 准入判定：`fitsChangeFile`（`foundry-graph-worker/changes.go`）

当第 3 章的 CDC 同步只捕获了 3 行变更时，图谱刷新（`kind = "apply"`）不必全量重导 50 万行！但什么条件下可以直接把合并后的 Delta 变更文件喂给 `Ingest`，什么条件下必须退回到全量快照差分？

在 `backend/workers/foundry-graph-worker/changes.go` 实现 `fitsChangeFile`：

<!-- implement: graphworker-fitsChangeFile -->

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

**逐行看 `fitsChangeFile` 的 6 条铁律：**
1. 变更序列号必须**严格连续**（`b.Seq == prev + i + 1`）且每一批都是 `changes`（没有夹杂 `replace`/`drop` 断层），也不是窗口表；
2. 变更总行数 **`rows * 2 < c.table.RowCount`**（改动超过一半时，直接全快照比对更快）；
3. 表必须有非空主键，且 `mappings.toml` 里每一个 `row_key` 与数据库主键列集合一致；
4. 没有 `Nested`（父子嵌套数组）和 `LookedUp`（被其他映射查表依赖）；
5. 它自己 `LooksUp` 引用的上游表本次也没发生变化（否则关联表变了必须整表重扫）！

*(在文档抽取 `Extract` 阶段，配套文件 `foundry-graph-worker/run.go` 会在消费流时先把每个 `artifact` 事件 gzip 存进 S3，确保下次重建或重放文档时直接命中 `$0` 制品缓存！)*

## 6.6 杜绝双写脑裂：租约时间硬围栏 `renewLease`（`foundry-graph-worker/task.go`）

最后实现整个图谱写入链路最关键的一道一致性保护：**主动时间围栏（Lease Fencing）**。

如果 MySQL 发生网络分区导致续约 SQL 卡住，不能傻等 MySQL 返回 `ErrNotFound`——一旦超过 `Lease - HelixTimeoutSecs` 还没续约成功，**本地定时器 `fence` 必须主动引爆 `cancel()`**，立即关闭第 7 章的读写代理 `graphproxy.Proxy`，确保所有在途写请求在另一台 Worker 接管之前彻底死透！

在 `backend/workers/foundry-graph-worker/task.go` 实现 `(*Task).renewLease`：

<!-- implement: graphworker-renewLease -->

```go
func (t *Task) renewLease(ctx context.Context, cancel context.CancelFunc, jobID string) (stop func()) {
	held := t.cfg.Lease - time.Duration(t.cfg.HelixTimeoutSecs)*time.Second
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(held / 3)
		defer ticker.Stop()
		deadline := time.Now().Add(held)
		fence := time.NewTimer(held)
		defer fence.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-fence.C:
				log.From(ctx).Warn("graph job lease could lapse; stopping the attempt", "job", jobID)
				cancel()
				return
			case <-ticker.C:
				renewed := time.Now()
				renewCtx, cancelRenew := context.WithDeadline(ctx, deadline)
				err := t.queue.RenewFoundryGraphJobLease(renewCtx, jobID, t.workerID, t.cfg.Lease)
				cancelRenew()
				switch {
				case errors.Is(err, foundrystore.ErrNotFound):
					log.From(ctx).Warn("graph job lease lost", "job", jobID)
					cancel()
					return
				case err != nil:
					log.From(ctx).Warn("renew graph job lease failed", "job", jobID, "err", err)
				default:
					deadline = renewed.Add(held)
					fence.Reset(time.Until(deadline))
				}
			}
		}
	}()
	return func() {
		close(done)
		wg.Wait()
	}
}
```

**逐行看 `renewLease`：**
- **`renewed := time.Now()` 记在发起续约 RPC 之前，而不是之后！** 这是分布式租约的经典细节：租约从“请求发出去之前那一刻”起算，保守扣除网络往返延迟，绝不高估剩余有效时间！
- **`renewCtx, cancelRenew := context.WithDeadline(ctx, deadline)`**：续约本身的超时绝不能超过 `deadline`，防止慢 SQL 把整个 `select` 卡死导致错过 `fence.C`！
- 返回的 `stop()` 函数同步 `wg.Wait()` 等待心跳 goroutine 完全退出，避免任务结束后还有残留续约去误触数据库。

## 6.7 本章验收

```bash
cd "$LEARN/backend"
go build ./...
go test ./ontologyagent -run 'TestModelKey|TestLoadRefusal|TestGenerator'
go test ./workers/foundry-graph-worker -run 'TestFitsChangeFile|TestRenewLease|TestChange'
python3 "$UPSTREAM/guide/tools/steps.py" check 06 "$LEARN"
```

所有单测通过且 `steps.py check 06 "$LEARN"` 匹配！

**新的症状出现了**：上面 `GraphWorker` 的租约硬围栏一触发 `cancel()`，到底是怎么把 Ontology Agent 发往 HelixDB 的在途写请求瞬间掐断的？Foundry 怎么既让 Agent 顺畅读写 HelixDB，又绝不交出 HelixDB 密钥和跨租户权限？图谱里的实体、关系、来源证据与待审项到底怎么落进 HelixDB？第 7 章，我们亲手写出完整的 **HelixDB 网关与 `graphproxy` 代理围栏**！
