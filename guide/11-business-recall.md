# 第 11 章：业务层召回、多轮问答与外部集成

现在用户可以直接问“Brightmoor 目前买了多少席位，续约时希望减到多少？”问题和引用都要落在同一份 load 上。一次长问答可能跨越多次 HTTP 轮询，因此需要给问题本身一个 ID。

在同一个学习目录执行 `step support 11 "$LEARN"`，用 `step files 11` 查看编辑位置。

## 11.1 从提问到持久化问题

`AskFoundryQuestion` 是公开 RPC。沿它进入 `askFoundryQuestion`，先看 `clientToken` 和 `loadId`。前者让网络重试可以取回原问题，后者固定这次回答所用的数据；不传 load 时，入口按本体当前可问的加载选择。`threadId` 把追问放回上下文。服务保存请求后先返回问题记录，页面再依据问题 ID 读取增量事件和最终结果。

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

## 11.2 问答 worker 需要哪些输入

打开 `foundry-ask-worker/run.go`。`runner.run` 认出问题对应的 load 与版本，准备来源目录、模型配置和有范围限制的只读图访问，再通过 Agent 的 Ask 协议取得事件和最终结果。在长请求里，调用者的来源权限可能已经变化；源码在关键边界复查，`within` 比较前后可读范围。这部分应随证据读取一起学，即使跳过站点登录也不能省略。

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

同一功能还有 HTTP Ask 和 MCP 入口。网页把 `loadId` 和问题交给工作区 RPC；外部 HTTP 客户端则向 `POST /v1/ontologies/{ontologyId}/ask` 提问。沿 `integration/http.go` 找这条路由：对一次可重试的提问使用 `Idempotency-Key`。在等待窗口内完成就直接返回答案，仍在运行会返回 202 和轮询地址。客户端接着取同一个问题，不需要再执行一遍图查询。[HTTP 入口](../backend/integration/http.go) · [产品自带的调用例子](../examples/ask_tool.py)

`backend/dashboard` 处理公开快照时还会裁剪内部输出，公开分享和工作区问答的可见数据不同。

## 11.3 对照请求、事件和最终引用

具备可问 load 与已配置远端推理服务的部署，可以提交这份业务问题。在基础实验中使用后面的测试走到已回答状态。

```bash
ONT=$(cat "$LAB/ontology-url")
LOAD=$(cat "$LAB/load-id")
jq -n --arg load "$LOAD" \
  '{loadId:$load,clientToken:"brightmoor-renewal-1",question:"How many seats does Brightmoor pay for, what reduction did it request, and when must it give notice?"}' > "$LAB/question.json"
```

正式入口为 `POST $ONT/questions`。从响应读 `.question.id`，向 `GET $ONT/questions/{id}/events` 读取事件，`GET $ONT/questions/{id}` 读取 `status` 和 `resultJson`。评判结果时，把订阅表中的当前 120 席、会议纪要中的目标 80 席与合同第 1 页的书面通知要求分别对应到来源。

```bash
go -C "$LEARN/backend" test -count=1 ./api -run '^TestAskFoundryQuestion$'
go -C "$LEARN/backend" test -count=1 ./workers/foundry-ask-worker -run 'Test(Answer|GranteeQuestions)$'
step check 11 "$LEARN"
```

`TestAnswer` 让真实问答 worker 和协议客户端接收可预期的 Agent 事件；检查发给 Agent 的来源目录、写回的状态与答案。测试中的业务实体由夹具提供。对于 Acme 的问答质量，还需要下一章用实际订阅行和合同原文核对。

[上一章 · 数据治理闭环、审核回写与决定复用](10-data-governance.md)

[下一章 · 质量评测、全栈合拢与最终验收](12-evaluation-and-quality.md)
