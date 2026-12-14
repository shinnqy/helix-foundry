# 第 11 章：业务层召回、多轮问答与外部集成

**上一章留下的问题**：从连接器同步、PDF 解析、本体建模、写图到数据治理全部闭环之后，业务团队和外部 AI Agent 终于可以对着知识图谱直接发问了——比如回到第 1 章那个核心问题：**“Brightmoor 目前买了多少席位，续约时希望减到多少，最迟哪天必须给出书面通知？”**

但把自然语言问答真正做到生产可用，绝不是“调一次 LLM 拼一段回答”那么简单，而要同时解决四个工程硬骨头：
1. **长任务必须异步可恢复**：多步图查询 + 证据核对往往耗时几十秒，必须先持久化一个 `questionId`（且支持 `clientToken` 幂等重放和 `threadId` 多轮追问），前端边轮询事件流边等最终结果；
2. **长问答途中被撤权怎么办？** 假设受限成员发起提问时有权查看某份合同，但在 20 秒的问答执行途中，管理员撤掉了他的权限——如果落盘前不复验，他依然会看到不该看的答案！
3. **只读图查询绝不能比限流配额（Boost）活得久**：提问期间可能临时提升了该租户的查询限流额度，停机或报错时必须先彻底停掉在途图查询，再释放限流额度；
4. **外部系统如何优雅集成？** 除网页工作区 RPC 外，外部业务脚本和 AI Agent 走的是 `POST /v1/ontologies/{ontologyId}/ask`（带 `Idempotency-Key` 与 25 秒长轮询 `200`/`202`）与 MCP 工具，而对外公开看板还要裁剪掉敏感的内部输出。

## 由外往里改：本章在全局中的位置

```text
网页/外部调用:
  ├─ 网页 RPC: POST $ONT/questions      ─► api.Service.AskFoundryQuestion ─► askFoundryQuestion
  └─ 外部 HTTP: POST /v1/ontologies/{id}/ask (integration/http.go: Idempotency-Key + 200/202 长轮询)
                                                                                   │
                                                                                   ▼
                                                 MySQL(foundry_questions, 记录 loadId / threadId / Seen 权限快照)
                                                                                   │
                                                                                   ▼
foundry-ask-worker ─► runner.run()
                        ├─► r.granted() 首次记录本次提问时的可读权限快照（held）
                        ├─► booster.Acquire() 申请限流提升（defer release() 排在 defer endCall() 之前！）
                        ├─► ReadProxy.Register(callCtx, recheck) 签发带中途失活重检的只读 Token
                        ├─► r.ask() 流式执行多步图查询与事件刷库
                        └─► 二次 r.granted() + still.within(held) 撤权复验（权限变窄直接清空 Result！）
```

## 本章任务卡

| 维度 | 说明 |
| --- | --- |
| **要解决什么** | 打通可幂等、可多轮追问、可追踪事件流且防运行期撤权泄露的多步知识图谱问答主链路，并理解 HTTP Ask / 公开看板脱敏的外部召回边界 |
| **要实现什么** | 动手实现 3 个函数（均为固定提交）：`api.Service.AskFoundryQuestion`、`foundry-ask-worker.runner.run`、`foundry-ask-worker.heldLoad.within`；跟读 1 个核心函数：`api.Service.askFoundryQuestion`（固定提交） |
| **要调用什么** | `graphproxy.BindRead` / `ReadProxy.Register`、`boost.Booster`（租户限流提升）、`access.Part.Holds`、`integration.NewHTTPHandler`、`dashboard.Public` |
| **为什么这样做** | ① 问题入队瞬间就钉死 `loadId`、`VersionID` 和受限成员的 `Seen` 输入范围，确保每个引用都能 100% 还原到同一份图；② `defer` 后进先出（LIFO）的特性，决定了 `defer release()` 必须写在 `defer endCall()` 之前，确保先取消所有在途读查询，再归还限流配额；③ 问答结束后二次复验 `still.within(held)`，彻底堵死“执行中途被撤权仍偷看答案”的竞态漏洞 |

在同一个学习目录执行准备命令，查看本章需要动手填写的位置：

```bash
step support 11 "$LEARN"
step files 11
```

## 11.1 从提问到持久化问题：`AskFoundryQuestion` 与 `askFoundryQuestion`

`AskFoundryQuestion` 是对外公开 RPC：它顺手对接工作流追踪（第 12 章评测用），再把核心入队逻辑交给 `askFoundryQuestion`。

在 `backend/api/questions.go` 实现 `AskFoundryQuestion`，并仔细跟读同文件的 `askFoundryQuestion`：

<details>
<summary>api/questions.go · (s *Service) AskFoundryQuestion（动手实现，固定提交）</summary>

<!-- implement: backend/api/questions.go -->

```go
func (s *Service) AskFoundryQuestion(ctx context.Context, req *foundryv1.AskFoundryQuestionRequest) (*foundryv1.FoundryQuestionResponse, error) {
	run, err := s.trackedRun(ctx, req.GetWorkspaceId(), req.GetOntologyId(), req.GetWorkflowRunId())
	if err != nil {
		return nil, err
	}
	out, err := s.askFoundryQuestion(ctx, req)
	if err != nil {
		return nil, err
	}
	q := out.GetQuestion()
	s.track(ctx, run, &foundrymodel.FoundryWorkflowQuestion{LoadID: q.GetLoadId(), QuestionID: q.GetId()})
	return out, nil
}
```

</details>
<details>
<summary>api/questions.go · (s *Service) askFoundryQuestion（跟读已有函数，固定提交）</summary>

<!-- implement: backend/api/questions.go -->

```go
func (s *Service) askFoundryQuestion(ctx context.Context, req *foundryv1.AskFoundryQuestionRequest) (*foundryv1.FoundryQuestionResponse, error) {
	question := strings.TrimSpace(req.GetQuestion())
	switch {
	case req.GetClientToken() == "" || len(req.GetClientToken()) > maxClientTokenLength:
		return nil, status.Errorf(codes.InvalidArgument, "client_token is required, at most %d characters", maxClientTokenLength)
	case question == "" || !utf8.ValidString(question) || utf8.RuneCountInString(question) > maxQuestionChars:
		return nil, status.Errorf(codes.InvalidArgument, "question is required, at most %d characters", maxQuestionChars)
	}
	var focus json.RawMessage
	if raw := req.GetFocusJson(); raw != "" {
		if len(raw) > maxQuestionFocusBytes {
			return nil, status.Errorf(codes.InvalidArgument, "focus_json is at most %d bytes", maxQuestionFocusBytes)
		}
		ref, err := ontologyagent.ParseFocus(raw)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "focus_json: %v", err)
		}
		focus, _ = json.Marshal(ref) // two strings: it can't fail
	}
	o, err := s.liveFoundryOntology(ctx, req.GetWorkspaceId(), req.GetOntologyId())
	if err != nil {
		return nil, err
	}
	if err := s.requireAI(ctx, o.WorkspaceID); err != nil {
		return nil, err
	}
	token := req.GetClientToken()
	asker := questionsOf(ctx)
	existing, err := s.deps.DB.GetFoundryQuestionByClientToken(ctx, o.ID, token)
	switch {
	case err == nil && (existing.Question != question || !samePrincipal(asker, existing.Grantee)):
		return nil, status.Error(codes.InvalidArgument, "client_token was already used for another question")
	case err == nil:
		return s.foundryQuestionResponse(ctx, o.ID, existing.ID)
	case !errors.Is(err, foundrystore.ErrNotFound):
		return nil, status.Errorf(codes.Internal, "look up question: %v", err)
	}
	loadID := req.GetLoadId()
	if granted, ok := granteeLoad(ctx); ok {
		// A grantee asks only the load its grants were checked against.
		if loadID != "" && loadID != granted.LoadID {
			return nil, status.Error(codes.NotFound, "load not found")
		}
		loadID = granted.LoadID
	}
	if loadID == "" {
		if o.CurrentLoadID == nil {
			return nil, status.Error(codes.FailedPrecondition, "the ontology has no load to ask yet; load a version first")
		}
		loadID = *o.CurrentLoadID
	}
	load, err := s.deps.DB.GetFoundryLoad(ctx, o.ID, loadID)
	switch {
	case errors.Is(err, foundrystore.ErrNotFound) || err == nil && load.Status == foundrymodel.FoundryLoadDeleted:
		return nil, status.Error(codes.NotFound, "load not found")
	case err != nil:
		return nil, status.Errorf(codes.Internal, "get load: %v", err)
	case !load.Status.Servable():
		return nil, status.Error(codes.FailedPrecondition, "only a ready or partial load can be asked")
	}
	q := &foundrymodel.FoundryQuestion{
		ID: id.New(), WorkspaceID: o.WorkspaceID, OntologyID: o.ID, LoadID: load.ID, VersionID: load.VersionID, Question: question,
		Focus: focus, ClientToken: &token, MaxUSDMicros: s.deps.Cfg.Foundry.Ask.MaxMicros(),
	}
	q.ThreadID = q.ID
	if thread := req.GetThreadId(); thread != "" {
		first, err := s.deps.DB.GetFoundryQuestion(ctx, o.ID, thread)
		switch {
		case errors.Is(err, foundrystore.ErrNotFound) || err == nil && (first.ThreadID != first.ID || !samePrincipal(asker, first.Grantee)):
			return nil, status.Error(codes.NotFound, "thread not found")
		case err != nil:
			return nil, status.Errorf(codes.Internal, "get thread: %v", err)
		}
		q.ThreadID = thread
	}
	if userID := actor(ctx).UserID; userID != "" {
		q.AskedByUserID = &userID
	}
	q.Grantee = asker
	// Of a load it holds only some of, what it holds now is what its answer can
	// say: the question reads only while its grants hold that.
	if granted, ok := granteeLoad(ctx); ok && granted.Partial {
		g, _ := access.GranteeFrom(ctx)
		part, err := s.granteePart(ctx, g, load.ID)
		if err != nil {
			return nil, err
		}
		seen := part.Inputs()
		q.Seen = &seen
	}
	var refusal foundrymodel.FoundryQuestionRefusal
	switch err := s.deps.DB.CreateFoundryQuestion(ctx, q, s.foundryQuestionLimits()); {
	case errors.As(err, &refusal) && refusal.Budget:
		return nil, status.Error(codes.FailedPrecondition, refusal.Reason)
	case errors.As(err, &refusal):
		return nil, status.Error(codes.ResourceExhausted, refusal.Reason)
	case errors.Is(err, foundrystore.ErrConflict):
		// The same click again won the race.
		raced, lookupErr := s.deps.DB.GetFoundryQuestionByClientToken(ctx, o.ID, token)
		if lookupErr != nil || raced.Question != question || !samePrincipal(asker, raced.Grantee) {
			return nil, status.Error(codes.InvalidArgument, "client_token was already used for another question")
		}
		return &foundryv1.FoundryQuestionResponse{Question: foundryQuestionToProto(raced)}, nil
	case errors.Is(err, foundrystore.ErrNotFound):
		return nil, status.Error(codes.NotFound, "workspace not found")
	case err != nil:
		return nil, status.Errorf(codes.Internal, "queue question: %v", err)
	}
	return s.foundryQuestionResponse(ctx, o.ID, q.ID)
}
```

</details>

**逐行看 `askFoundryQuestion`：**
1. **`clientToken` 同时绑定问题文本与提问主体（`!samePrincipal(asker, existing.Grantee)`）**：防止不同调用者或不同问题误用同一个幂等键串号。
2. **`ThreadID` 严格校验归属与首问身份（`first.ThreadID != first.ID || !samePrincipal(...)`）**：多轮追问必须挂在合法的对话首问之下，且受限成员绝不能把自己的追问挂进管理员的对话线程偷看上下文！
3. **落库时记录 `q.Seen = &seen`**：记录受限成员提问这一刻所能看到的源输入集合，为后面 worker 运行期撤权复验立下基准。

## 11.2 问答 worker 主循环与中途撤权复验：`runner.run` 与 `heldLoad.within`

问题落库后，后台 `foundry-ask-worker` 认领任务并进入 `runner.run`。哪怕我们跳过站点登录认证，**数据源级权限边界与中途撤权复验**也直接决定回答的数据正确性，绝不能省略！

在 `backend/workers/foundry-ask-worker/run.go` 实现 `run` 与 `within`：

<details>
<summary>workers/foundry-ask-worker/run.go · (r *runner) run（动手实现，固定提交）</summary>

<!-- implement: backend/workers/foundry-ask-worker/run.go -->

```go
func (r *runner) run(ctx context.Context, q *model.FoundryQuestion, lost func()) (*attempt, error) {
	a := &attempt{}
	infoCtx, cancelInfo := context.WithTimeout(ctx, config.AskReadyWait)
	info, err := r.agent.Info(infoCtx)
	cancelInfo()
	if err != nil {
		return a, retry("the ontology agent is unavailable; Helix will retry", err)
	}
	if info.GetContractVersion() != ontologyagent.ContractVersion {
		return a, permanent(fmt.Sprintf("the ontology agent speaks contract %s, not %s", info.GetContractVersion(), ontologyagent.ContractVersion), nil)
	}
	resolved, err := r.ai.ResolveServed(ctx, q.WorkspaceID, info.GetProviders())
	if err != nil {
		c := ai.ResolveFailure(err).Logged(ctx, err)
		return a, &failure{Message: c.Message, Permanent: c.Permanent, Err: err}
	}
	held, err := r.granted(ctx, q)
	if err != nil {
		return a, err
	}
	request, err := r.request(ctx, q, held)
	if err != nil {
		return a, err
	}
	request.Models = resolved.Ask()
	// A deleted ontology is not asked.
	bind := func(ctx context.Context) (graphproxy.Binding, error) {
		return graphproxy.BindRead(ctx, r.db, r.dbs, q.WorkspaceID, q.OntologyID)
	}
	binding, err := bind(ctx)
	switch code := status.Code(err); {
	case err == nil:
	case code == codes.NotFound:
		return a, permanent(status.Convert(err).Message(), err)
	case code == codes.FailedPrecondition:
		return a, retry(status.Convert(err).Message(), err)
	default:
		return a, retry("the ontology's database can't be reached; Helix will retry", err)
	}
	release := func() {}
	if limit := r.cfg.Foundry.Graph.LoadRateLimit; limit.Enabled() {
		booster := boost.Booster{Boosts: r.boosts, WorkerID: r.workerID, Limit: limit}
		release, err = booster.Acquire(ctx, boost.Attempt{
			Holder: model.FoundryBoostQuestion, ID: q.ID, Number: q.Attempts, TenantID: binding.TenantID, Timeout: r.cfg.Foundry.Ask.AttemptTimeout(),
		})
		if errors.Is(err, foundrystore.ErrNotFound) {
			lost()
			return a, retry("the question's lease was lost", err)
		}
	}
	defer release() // after endCall: no read of the question outlives its boost
	// The question's token, and any of its reads in flight, end with callCtx.
	// An attempt outlives graphproxy.RecheckEvery, so its binding is checked
	// again: a database paused or deleted meanwhile takes no more of its reads.
	callCtx, endCall := context.WithCancel(ctx)
	defer endCall()
	token, err := r.proxy.Register(callCtx, binding, func(ctx context.Context) error {
		_, err := bind(ctx)
		return err
	})
	if err != nil {
		return a, retry("the database proxy could not take the question; Helix will retry", err)
	}
	request.Database = binding.TenantID
	request.Helix = ontologyagent.HelixTarget{
		URL: r.proxy.URL(), Token: token, MaxRequestBytes: graphproxy.MaxRequestBytes, TimeoutSecs: uint64(r.cfg.Foundry.Ask.HelixTimeoutSecs),
	}
	body, err := json.Marshal(request)
	if err != nil {
		return a, permanent("the question could not be sent to the agent", err)
	}
	if err := r.ask(ctx, q, body, resolved, lost, a); err != nil {
		return a, err
	}
	// A grantee whose grants were taken away while it ran gets no answer, and
	// one who holds less of the load than it did gets none it could say more in.
	still, err := r.granted(ctx, q)
	if err == nil && !still.within(held) {
		err = errNoLongerGranted
	}
	if err != nil {
		a.outcome.Result = nil
		return a, err
	}
	return a, nil
}
```

</details>
<details>
<summary>workers/foundry-ask-worker/run.go · (h heldLoad) within（动手实现，固定提交）</summary>

<!-- implement: backend/workers/foundry-ask-worker/run.go -->

```go
func (h heldLoad) within(before heldLoad) bool {
	if before.grants == nil || before.part == nil {
		return h.part == nil
	}
	return h.part == nil || h.part.Holds(*before.part)
}
```

</details>

**逐行看 `runner.run` 与 `heldLoad.within`（三个极易写错的精巧细节）：**
1. **为什么 `defer release()` 必须写在 `defer endCall()` 之前？** Go 的 `defer` 按后进先出（LIFO）执行：这样退出时先调 `endCall()` 立刻作废代理 Token 并中断所有在途图查询，然后才调 `release()` 归还限流提升配额——保证没有任何一个在途读请求在失去限流配额后还继续压打图库！
2. **注册 `ReadProxy` 时传入 `recheck` 回调**：第 9 章的单次读耗时很短、不用重检，但多步 `Ask` 的生命周期会超过 `graphproxy.RecheckEvery`——如果问答中途本体被删或数据库暂停，`recheck` 会第一时间拦住后续所有图查询。
3. **落盘前二次复验 `still.within(held)`**：
   - `before.part == nil` 表示提问开始时拥有完整可见权，那么结束时也必须仍是完整可见权（`h.part == nil`）；
   - 若提问开始时是部分授权（`before.part != nil`），结束时要么升为全量（`h.part == nil`），要么新权限仍然涵盖旧权限（`h.part.Holds(*before.part)`，且新 `Withheld` 扣留属性没有变多）；一旦不满足，立刻把 `a.outcome.Result = nil` 当场作废，绝不把越权答案落库！

### 外部业务召回入口（HTTP Ask、MCP 与公开看板脱敏）

除了网页的工作区 RPC，同一套问答能力还对外提供两种重要出口：
- **HTTP Ask & MCP（[integration/http.go](../backend/integration/http.go) · [ask_tool.py](../examples/ask_tool.py)）**：外部客户端带 `Idempotency-Key` 向 `POST /v1/ontologies/{ontologyId}/ask` 提问；若在 25 秒等待窗口内答完直接返回 `200 OK`，仍在推理则返回 `202 Accepted` + `Location` + `Retry-After`，客户端顺着轮询地址取回同一个问题，绝不重复触发图查询和计费！
- **公开看板脱敏（`backend/dashboard`）**：对外分享只读看板时，快照经过白名单裁剪剥离过滤条件 `where`、内部节点 `id` 与 `edges`，与工作区内部探索的可见面严格隔离。

## 11.3 验收：对照提问、事件流、权限复验与最终引用

### 第一步：构造第 1 章的 Brightmoor 真实业务问题载荷

在具备可查询 load 与已配置远端推理服务的部署上，可以直接用下面构造好的问题向 `POST $ONT/questions` 发起提问，再通过 `GET $ONT/questions/{id}/events` 拉事件流、`GET $ONT/questions/{id}` 查最终 `status` 与 `resultJson`（核对 120 席、80 席诉求与合同第 1 页书面通知期分别落回各自来源）：

```bash
ONT=$(cat "$LAB/ontology-url")
LOAD=$(cat "$LAB/load-id")
jq -n --arg load "$LOAD" \
  '{loadId:$load,clientToken:"brightmoor-renewal-1",question:"How many seats does Brightmoor pay for, what reduction did it request, and when must it give notice?"}' > "$LAB/question.json"
```

### 第二步：在基础实验环境跑通问答 API 与 Worker 闭环单测 + 源码核对

```bash
go -C "$LEARN/backend" test -count=1 ./api -run '^TestAskFoundryQuestion$'
go -C "$LEARN/backend" test -count=1 ./workers/foundry-ask-worker -run 'Test(Answer|GranteeQuestions)$'
step check 11 "$LEARN"
```

重点观察 `TestAnswer` 与 `TestGranteeQuestions` 在验证什么：
- **`TestAnswer`**：驱动真实 `foundry-ask-worker` 和 gRPC 协议客户端接收流式 Agent 事件，验证发出的来源目录、写回的状态、花费记账与答案落库；
- **`TestGranteeQuestions`**：真实演练“受限成员在问答执行中途被管理员撤销权限”时，`still.within(held)` 准确识别并清空答案，防止数据泄露！

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| `TestGranteeQuestions` 中途撤权后仍落盘了答案 | `runner.run` 漏了 `r.ask` 之后的二次 `r.granted` + `still.within(held)` 校验，或未把 `a.outcome.Result = nil` | 检查 `workers/foundry-ask-worker/run.go` 末尾 |
| `within` 判定逻辑反了 | 当 `before.part != nil` 且权限升级为全量（`h.part == nil`）时误返回了 `false` | 确认 `return h.part == nil || h.part.Holds(*before.part)` |
| `TestAskFoundryQuestion` 报 `clientToken` 冲突分支未拦住 | `askFoundryQuestion` 漏校验 `samePrincipal` 或 `existing.Question != question` | 检查 `api/questions.go` |

**最后一个症状出现了**：现在从数据接入、文档解析、本体建模、图谱加载、探索治理到业务层问答整条链路都已打通！但回答里说“Brightmoor 要减到 80 席，提前 30 天通知”——**我们怎么科学地证明这份答案没有张冠李戴（比如没把同页“账单逾期 30 天”错引成通知期）？又怎么在生产里持续量化“这套本体和知识图谱到底有没有帮上业务工作流的忙”？** 最后一章（第 12 章），我们完成**质量评测闭环、全栈合拢与整仓最终验收**！

[上一章 · 数据治理闭环、审核回写与决定复用](10-data-governance.md)

[下一章 · 质量评测、全栈合拢与最终验收](12-evaluation-and-quality.md)
