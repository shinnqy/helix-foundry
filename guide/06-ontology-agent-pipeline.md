# 第 6 章：Ontology Agent 协同流水线（建模、映射路由与多轮问答）

**上一章留下的问题**：我们已经打通了 MySQL 租约队列、同步模式决策与本体语义模型，但面对真实多源表和海量非结构化文档，还要解决四个关键协同难题：
1. 多个连接器里都可能有同名表（例如两个 Postgres 都有 `public.users`），怎么生成永不碰撞的稳定源标识？又怎么精确解析 `mappings.toml` 的 `[extractions.*]` 文档抽取路由？
2. 怎么把用户的 Anthropic/OpenAI/Ollama API Key 传给回环 Sidecar，同时从类型系统层面保证它**永远不会被打印到日志或序列化进 JSON**？
3. 什么版本的本体草案才配加载进生产图谱？如果草案跑到一半预算耗尽或有规则没测完怎么办？
4. AI 建模遇到业务歧义时，怎么暂停下来向人提问（`needs_input`），保存不透明的会话状态 `turn_state`，等人回答后原样续跑？

**本章的做法**：`steps.py support 06` 引入 `ontologyagent`、`ontologygen`、`ai`、`pb/proto` 与 `contract/`（依然不引入图库代理与 GraphWorker）。先总览 Foundry 与 Ontology Agent 的 14 个 gRPC RPC 分工，再亲手实现整个 `backend/ontologyagent/` 建模协同层的 **5 个核心生产函数**。

```text
先看哪一层要改（第 6 章 5 个手写单元，全部集中在 backend/ontologyagent/）：
backend/ontologyagent/ask.go        → TableSourceID       跨连接器防碰撞的稳定源标识 src_<16hex>
backend/ontologyagent/routes.go     → ParseDocumentRoutes 解析 mappings.toml 中 [extractions.*] 文档集范围
backend/ontologyagent/key.go        → NewModelKey         防日志泄漏与防 JSON 序列化的密钥封装
backend/ontologyagent/generator.go  → LoadRefusal         加载准入门禁（仅 done + 全规则已评估可加载）
                                    → (*Generator).Run    多轮 Turn 建模状态机（含 needs_input 问答循环）
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 安全、可控、可中断续跑地编排 Ontology Agent 完成“源标识映射 → 文档路由解析 → 交互式多轮建模 → 规则实测准入” |
| **要实现什么** | `ontologyagent-TableSourceID`、`ontologyagent-ParseDocumentRoutes`、`ontologyagent-NewModelKey`、`ontologyagent-LoadRefusal`、`ontologyagent-Generator-Run`（5 个生产函数） |
| **要调用什么** | gRPC 回环 14 RPC、`BurntSushi/toml`、`x-foundry-model-key` Metadata、`SnapshotCache` `/work` 暂存 |
| **为什么这样做** | 控制面牢牢守住源标识稳定、密钥边界、契约版本锁、磁盘预算与规则准入闸门，把复杂的 LLM 多步规划和 Datalog 编译干净地交给只读挂载的 Sidecar |

## 6.1 准备本章工作区

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 06 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 06 | grep "^edit"
```

## 6.2 14 个 gRPC RPC 全景、稳定源标识与文档路由

Foundry 与 Ontology Agent 跑在同一个 `pod` 网络命名空间里，通过 `127.0.0.1` gRPC 通信（消息上限 `32 MiB`，契约版本锁定 `4.26.0`）：
- **握手**：`GetInfo`（核对 `contract_version` 与支持的厂商列表）
- **建模**：`Turn`（流式多轮起草）、`Revise`（干跑校验人工编辑）、`Title`（<=60 字标题）
- **建图**：`Ingest`（结构化 Create/Resolve/Sweep 三阶段 + Diff Reload）、`Extract`（文档抽取 + S3 Artifact `$0` 重放 + 决策回写）、`DeleteLoad`（分批 <=5000 清理）、`Clues`（富化线索流）
- **读图与召回**：`Read`（7 类实时规则读取）、`Ask`（流式多步带引用问答）
- **治理与评测**：`Audit`（自愈分页审计）、`Compare`（增量 vs 全量漂移比对）、`Assess`（用例 LLM 裁判）、`Probe`（5 角色能力探针）、`Check`（三臂统计门禁）

在把表与文档集喂给 Agent 之前，先实现两个基础映射函数：`backend/ontologyagent/ask.go` 的 `TableSourceID` 和 `backend/ontologyagent/routes.go` 的 `ParseDocumentRoutes`：

<!-- implement: ontologyagent-TableSourceID -->

```go
func TableSourceID(connectorID, table string) string {
	sum := sha256.Sum256([]byte(connectorID + "\x00" + table))
	return "src_" + hex.EncodeToString(sum[:8])
}
```

<!-- implement: ontologyagent-ParseDocumentRoutes -->

```go
func ParseDocumentRoutes(mappingsTOML string) (DocumentRoutes, error) {
	var mappings map[string]any
	if _, err := toml.Decode(mappingsTOML, &mappings); err != nil {
		return DocumentRoutes{}, fmt.Errorf("read mappings: %w", err)
	}
	routes := DocumentRoutes{sets: map[string]bool{}}
	extractions, ok := mappings["extractions"].(map[string]any)
	if !ok && mappings["extractions"] != nil {
		return DocumentRoutes{}, fmt.Errorf("extractions must be a table of routes")
	}
	for name, value := range extractions {
		route, ok := value.(map[string]any)
		if !ok {
			return DocumentRoutes{}, fmt.Errorf("extractions.%s must be a table", name)
		}
		switch documents := route["documents"].(type) {
		case string:
			if documents != AllDocuments {
				return DocumentRoutes{}, fmt.Errorf("extractions.%s.documents is %q, not %q or a list of set ids", name, documents, AllDocuments)
			}
			routes.all = true
		case []any:
			for _, set := range documents {
				id, ok := set.(string)
				if !ok {
					return DocumentRoutes{}, fmt.Errorf("extractions.%s.documents lists %v, not a set id", name, set)
				}
				routes.sets[id] = true
			}
		default:
			return DocumentRoutes{}, fmt.Errorf("extractions.%s.documents must be %q or a list of set ids", name, AllDocuments)
		}
	}
	return routes, nil
}
```

**逐行看：**
- **`connectorID + "\x00" + table`**：用 `\x00`（NUL 字节）分隔防止拼接歧义（`"ab"+"c"` 与 `"a"+"bc"` 绝不碰撞），取前 8 字节哈希拼出 `src_<16位十六进制>`，多个 Postgres 同名表永远不冲突。
- **`ParseDocumentRoutes`**：严格区分 `documents = "all"` 和 `documents = ["set_1", ...]`，任何其他字符串或非字符串元素立刻报错，后端据此判断一个文档集里的文件是否属于该版本的抽取范围（未命中直接 `out_of_scope` 零消耗）。

## 6.3 防泄漏密钥封装 `NewModelKey`（`ontologyagent/key.go`）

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

## 6.4 本体加载准入门禁：`LoadRefusal`（`ontologyagent/generator.go`）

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

## 6.5 多轮交互建模状态机：`Generator.Run`（`ontologyagent/generator.go`）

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

## 6.6 接入第 2 章骨架：给 `cmd/foundry` 挂上本体 Agent gRPC 管道与准入门禁

为了**完全脱离外部商业 API 和本地模型**就能验证整条 gRPC 流式调用与密钥隔离，我们在 `cmd/foundry` 里启动一个进程内环回 `agentv1.AgentServer`（纯确定性协议测试桩，监听 `127.0.0.1:0`），用你刚写的真实 `ontologyagent.Dial` 客户端去连它，并在 `:8081` 暴露 4 个验收端点：
- `POST /v1/ontology/source-id`：调用 `ontologyagent.TableSourceID`，验证稳定源标识与超长表名 16 位 SHA-256 哈希截断；
- `POST /v1/ontology/routes`：调用 `ontologyagent.ParseDocumentRoutes`，验证文档抽取路由解析与非法模式拒绝；
- `POST /v1/ontology/check-load`：调用 `ontologyagent.LoadRefusal`，验证阻塞问题未答/`budget_exhausted` 拦截；
- `POST /v1/ontology/turn-check`：用 `ontologyagent.NewModelKey` 封装密钥，验证 `fmt.Sprint`/`json.Marshal` 零泄露，并通过真实 gRPC `Client.Turn` 验证密钥走 `x-helix-model-key` 元数据、流式事件与 `needs_input` → `done` 状态机！

### 1. 追加 import 与路由注册

在 `backend/cmd/foundry/main.go` 的 `// +guide:imports` 前追加包依赖：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:imports -->

```go
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/helixdb/helix-foundry/backend/ontologyagent"
	agentv1 "github.com/helixdb/helix-foundry/backend/pb/gen/go/ontology_agent/v1"
```

在 `// +guide:routes` 前挂载本章路由：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:routes -->

```go
	registerCh06OntologyAgent(apiMux)
```

### 2. 追加处理器与环回 gRPC 协议桩实现

在 `// +guide:handlers` 前追加 `labAgentServer` 与 `registerCh06OntologyAgent`：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:handlers -->

```go
type labAgentServer struct {
	agentv1.UnimplementedAgentServer
	mu          sync.Mutex
	lastMetaKey string
}

func (s *labAgentServer) GetInfo(context.Context, *agentv1.GetInfoRequest) (*agentv1.GetInfoResponse, error) {
	return &agentv1.GetInfoResponse{ContractVersion: ontologyagent.ContractVersion}, nil
}

func (s *labAgentServer) Turn(req *agentv1.TurnRequest, stream grpc.ServerStreamingServer[agentv1.TurnEvent]) error {
	if md, ok := metadata.FromIncomingContext(stream.Context()); ok {
		if vals := md.Get(ontologyagent.ModelKeyHeader); len(vals) > 0 {
			s.mu.Lock()
			s.lastMetaKey = vals[0]
			s.mu.Unlock()
		}
	}
	var in struct {
		Feedback string `json:"feedback"`
	}
	_ = json.Unmarshal([]byte(req.GetRequestJson()), &in)

	_ = stream.Send(&agentv1.TurnEvent{Kind: &agentv1.TurnEvent_EventJson{
		EventJson: `{"event":"turn_started","model":{"provider":"anthropic","name":"claude-sonnet"}}`,
	}})
	_ = stream.Send(&agentv1.TurnEvent{Kind: &agentv1.TurnEvent_EventJson{
		EventJson: `{"event":"usage","usage":{"input_tokens":120,"output_tokens":45}}`,
	}})
	result := `{"status":"needs_input","state":{"rev":1},"draft":{"ontology_toml":"[ontology]\nname=\"demo\"\n","mappings_toml":"version=1\n","draft":{"rev":1,"questions":[{"id":"q1","blocking":true,"prompt":"Confirm Customer PK?"}]}},"usage":{"input_tokens":120,"output_tokens":45}}`
	if strings.TrimSpace(in.Feedback) != "" {
		result = `{"status":"done","state":{"rev":2},"draft":{"ontology_toml":"[ontology]\nname=\"demo\"\n","mappings_toml":"version=1\n","draft":{"rev":2,"questions":[]}},"rules":{"count":1,"evaluated":1},"usage":{"input_tokens":200,"output_tokens":80}}`
	}
	return stream.Send(&agentv1.TurnEvent{Kind: &agentv1.TurnEvent_ResultJson{ResultJson: result}})
}

func registerCh06OntologyAgent(mux *http.ServeMux) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(os.Stderr, "ch06 mock agent listen:", err)
		os.Exit(1)
	}
	srv := grpc.NewServer()
	agentSrv := &labAgentServer{}
	agentv1.RegisterAgentServer(srv, agentSrv)
	go func() { _ = srv.Serve(ln) }()

	agentClient, err := ontologyagent.Dial(ln.Addr().String())
	if err != nil {
		fmt.Fprintln(os.Stderr, "ch06 dial agent:", err)
		os.Exit(1)
	}

	mux.HandleFunc("POST /v1/ontology/source-id", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ConnectorID string `json:"connector_id"`
			Table       string `json:"table"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		sid := ontologyagent.TableSourceID(req.ConnectorID, req.Table)
		writeJSON(w, http.StatusOK, map[string]any{"source_id": sid, "length": len(sid)})
	})

	mux.HandleFunc("POST /v1/ontology/routes", func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		routes, err := ontologyagent.ParseDocumentRoutes(string(raw))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"sets": routes.Sets()})
	})

	mux.HandleFunc("POST /v1/ontology/check-load", func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		genID := "gen_demo"
		refusal, err := ontologyagent.LoadRefusal(&model.OntologyVersion{
			Format:       model.OntologyFormatAgentBundle,
			Definition:   raw,
			GenerationID: &genID,
		})
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"allowed": refusal == "", "refusal": refusal})
	})

	mux.HandleFunc("POST /v1/ontology/turn-check", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			APIKey   string `json:"api_key"`
			Feedback string `json:"feedback"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		key := ontologyagent.NewModelKey(req.APIKey)
		marshaled, _ := json.Marshal(key)
		leaked := req.APIKey != "" && (strings.Contains(fmt.Sprint(key), req.APIKey) ||
			strings.Contains(fmt.Sprintf("%#v", key), req.APIKey) ||
			strings.Contains(string(marshaled), req.APIKey))

		body, _ := json.Marshal(map[string]any{"feedback": req.Feedback})
		events := 0
		raw, err := agentClient.Turn(r.Context(), body, key, func(json.RawMessage) { events++ })
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
			return
		}
		turn, err := ontologyagent.DecodeTurnResult(raw)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		agentSrv.mu.Lock()
		metaMatched := agentSrv.lastMetaKey == req.APIKey
		agentSrv.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{
			"key_leaked_in_fmt_or_json": leaked,
			"key_sent_via_grpc_meta":    metaMatched,
			"events_received":           events,
			"status":                    turn.Status.Kind,
			"draft_rev":                 turn.DraftRev,
		})
	})
}
```

## 6.7 本章验收（完全脱离原项目，在你的 `$LEARN` 中实跑验证）

### 第一步：启动你自己的 `cmd/foundry`

```bash
cd "$LEARN/backend"
go run ./cmd/foundry -listen 127.0.0.1:18081 -health-listen 127.0.0.1:18083
```

### 第二步：另开终端，逐项验证本章 4 个核心工程问题

1. **验证 `TableSourceID` 确定性生成（`src_` + 16 位 SHA-256 哈希，永不冲突且长度恒定为 20）**

```bash
curl -sf -X POST http://127.0.0.1:18081/v1/ontology/source-id \
  -H 'Content-Type: application/json' \
  -d '{"connector_id":"conn_01","table":"orders"}'
echo
# 预期：{"length":20,"source_id":"src_f59c57873694717d"}

curl -sf -X POST http://127.0.0.1:18081/v1/ontology/source-id \
  -H 'Content-Type: application/json' \
  -d '{"connector_id":"conn_01","table":"public.quarterly_enterprise_customer_billing_ledger_archive_2026_v2"}'
echo
# 预期：长度依然恒定为 20，格式为 "src_<16位十六进制>"，且相同输入多次请求完全一致！
```

2. **验证 `ParseDocumentRoutes` 文档抽取路由解析与非法配置拒绝**

```bash
# 合法 [extractions.<name>] 路由：应返回 {"sets":["set_contracts"]}
cat <<'EOF' | curl -sf -X POST http://127.0.0.1:18081/v1/ontology/routes --data-binary @-
[extractions.commitments]
documents = ["set_contracts"]
EOF
echo

# 把 documents 错配成非法字符串 "structured"（既非 "all" 也非列表）：应返回 HTTP 400 拦截！
cat <<'EOF' | curl -s -w '\nHTTP %{http_code}\n' -X POST http://127.0.0.1:18081/v1/ontology/routes --data-binary @-
[extractions.commitments]
documents = "structured"
EOF
```

3. **验证 `LoadRefusal` 加载前准入门禁（拦截未完成草案 / 漏评测规则 / 放行合规草案）**

```bash
# 1) 状态仍为 needs_input：allowed 必须为 false！
curl -sf -X POST http://127.0.0.1:18081/v1/ontology/check-load \
  -H 'Content-Type: application/json' \
  -d '{"format":"agent_bundle","status":"needs_input","ontology_toml":"[ontology]\n","mappings_toml":"version=1\n","questions":[{"id":"q1","blocking":true,"prompt":"Which column is PK?"}]}'
echo

# 2) 状态为 done 但缺少 rules 评测记录：allowed 必须为 false！
curl -sf -X POST http://127.0.0.1:18081/v1/ontology/check-load \
  -H 'Content-Type: application/json' \
  -d '{"format":"agent_bundle","status":"done","ontology_toml":"[ontology]\n","mappings_toml":"version=1\n","questions":[]}'
echo

# 3) 状态为 done 且 rules 全部评测通过（count=1, evaluated=1）：allowed 必须为 true！
curl -sf -X POST http://127.0.0.1:18081/v1/ontology/check-load \
  -H 'Content-Type: application/json' \
  -d '{"format":"agent_bundle","status":"done","ontology_toml":"[ontology]\n","mappings_toml":"version=1\n","rules":{"count":1,"evaluated":1},"questions":[]}'
echo
```

4. **验证 `NewModelKey` 零泄露 + 真实环回 gRPC 两轮起草（`needs_input` → `done`）**

```bash
# 第 1 轮（无 feedback）：应返回 status="needs_input", key_leaked_in_fmt_or_json=false, key_sent_via_grpc_meta=true!
curl -sf -X POST http://127.0.0.1:18081/v1/ontology/turn-check \
  -H 'Content-Type: application/json' \
  -d '{"api_key":"sk-ant-super-secret-demo-999","feedback":""}'
echo

# 第 2 轮（提交用户回答 feedback）：应推进到 status="done", draft_rev=2!
curl -sf -X POST http://127.0.0.1:18081/v1/ontology/turn-check \
  -H 'Content-Type: application/json' \
  -d '{"api_key":"sk-ant-super-secret-demo-999","feedback":"Use customer_id as primary key"}'
echo
```

### 第三步：运行本章包内单元测试 +（可选）与原仓库对齐检查

停掉 `cmd/foundry` 后执行：

```bash
cd "$LEARN/backend"
go build ./...
go test -v ./ontologyagent -run 'TestTableSourceID|TestParseDocumentRoutes|TestModelKey|TestLoadRefusal|TestGenerator'
# 可选：核对与上游代码一致
python3 "$UPSTREAM/guide/tools/steps.py" check 06 "$LEARN"
```

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| `key_leaked_in_fmt_or_json` 为 `true` | `ModelKey` 漏实现了 `String()` / `GoString()` / `MarshalJSON()` 之一 | 检查 `ontologyagent/key.go` 的脱敏方法 |
| `key_sent_via_grpc_meta` 为 `false` | `Client.Turn` 未通过 `metadata.AppendToOutgoingContext` 注入 `ModelKeyHeader` | 检查 `ontologyagent/client.go` 的 `withKey` |
| `LoadRefusal` 对 `budget_exhausted` 放行了 | `LoadRefusal` 漏检 `StatusBudgetExhausted` 或 `blocking` 问题 | 检查 `ontologyagent/generator.go` 的 `LoadRefusal` |

**新的症状出现了**：现在 Ontology Agent 已经能多轮起草并通过规则准入门禁产出可加载的本体版本，但真正把结构化表和文档抽取写进 **HelixDB** 时，Foundry 怎么既让 Agent 顺畅读写 HelixDB，又绝不交出 HelixDB 密钥和跨租户权限？只读查询怎么防 JSON 重复键走私？以及真正驱动写入的 `GraphWorker` 怎么判断极速增量 **Diff Reload**、又怎么在 MySQL 断网时用本地时间硬围栏秒级掐断写代理？第 7 章，我们只新增 39 个文件，一口气把 **HelixDB 网关、`graphproxy` 代理围栏与 `GraphWorker` 增量加载器**亲手写实！
