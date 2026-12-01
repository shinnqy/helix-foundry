# 第 10 章：业务层召回与外部集成（Ask、MCP、HTTP Ask、Founder 与脱敏看板）

**上一章留下的问题**：图谱已经建好、治理好，也能可视化探索了。现在外部业务系统、AI Agent 和管理层看板要正式接入消费图谱里的知识，但立刻面临四个生产硬骨头：
1. **多步 `Ask` 召回的资源与权限安全**：一次多跳问答可能持续几十秒、发起十几轮图查询——怎么自动申请临时图库限流提升（Boost）、怎么在 30 秒以上的长运行里持续重检数据库绑定，以及最关键的：**如果管理员在问题跑到第 15 秒时撤销了提问者的部分数据源权限，怎么确保这份答案绝不落盘泄漏？**
2. **HTTP Ask 长轮询与幂等防重扣费**：外部业务后端发 `POST /v1/ontologies/{id}/ask`，如果在 25 秒内答完直接回 `200 OK`，超过 25 秒怎么回 `202 Accepted` + `Location`？怎么防止两个不同调用方传了同一个 `Idempotency-Key` 撞车？
3. **本地 MCP/HTTP 监听防 DNS Rebinding**：本地版把 `/mcp` 和 `/v1/ontologies/` 暴露在 `127.0.0.1:8081`，恶意网页怎么会被拦在门外？
4. **对外公开看板脱敏**：公开分享链接给外部客户时，怎么剥离查询里的内部 `start.ids` / `where` 条件值，并把结果单元格里的实体内部 `id` 抹干净？

**本章的做法**：亲手实现这四条业务召回主线上的 **7 个核心生产函数**，同时梳理配套的 MCP 38 工具两阶段确认机制与本地订阅沙箱 `agent-host`。

```text
先看哪一层要改（第 10 章 7 个手写单元）：
backend/workers/foundry-ask-worker/run.go  → (*runner).run          多步 Ask 编排：模型解析 + 限流 Boost + ReadProxy + 运行后撤权复验
                                           → (heldLoad).within      核对提问结束时权限是否仍是开始时的超集
backend/integration/http.go                → serveHTTP              HTTP Ask 统一入口（禁 HEAD、读体超时、200/202 + Location）
                                           → httpClientToken        SHA-256(caller + "\x00" + Idempotency-Key) 隔离幂等键
backend/local/integration.go               → integrationHosts       构造严格 Host 白名单防御 DNS Rebinding
backend/dashboard/snapshot.go              → PublicQuery            剥离过滤值与 start.ids，仅保留脱敏查询形状
                                           → Public                 抹去 EntityCell 内部 id 与 edges，截断超长字符串
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 把图谱多步召回安全稳定地包装为 Ask 队列、HTTP Ask 长轮询、MCP 38 工具、Founder 助手与脱敏公开看板 |
| **要实现什么** | `askworker-run`、`askworker-within`、`integration-serveHTTP`、`integration-httpClientToken`、`local-integrationHosts`、`dashboard-PublicQuery`、`dashboard-Public`（7 个生产函数） |
| **要调用什么** | `boost.Booster`、`ReadProxy.Register`、`http.NewResponseController`、`json.Decoder.UseNumber`、`url.PathEscape` |
| **为什么这样做** | 所有消费出口共享同一套 durable `foundry_questions` 队列、同一套只读代理与撤权复验防线；对外接口默认不信任客户端且把幂等、防注入和脱敏做在协议层 |

## 10.1 准备本章工作区

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 10 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 10 | grep "^edit"
```

## 10.2 多步 `Ask` 召回编排与中途撤权复验（`foundry-ask-worker/run.go`）

Ontology Agent 的 `Ask` RPC 执行本体驱动的多步结构化图查询，流式吐出 `AskEvent`（每 500ms 批量刷库供前端实时展示），最终输出带 **8 类可验证 `Citation.target`**（`entity`/`fact`/`derived`/`row`/`quote`/`violation`/`result`/`version`）或诚实拒答 `cannot_answer`（带 `GapKind`）的结构化结果。

在 `backend/workers/foundry-ask-worker/run.go` 中实现 `(*runner).run` 和 `(heldLoad).within`：

<!-- implement: askworker-run -->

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

<!-- implement: askworker-within -->

```go
func (h heldLoad) within(before heldLoad) bool {
	if before.grants == nil || before.part == nil {
		return h.part == nil
	}
	return h.part == nil || h.part.Holds(*before.part)
}
```

**逐行看 `AskWorker.run` 的三个巧妙顺序：**
1. **`defer release()` 写在 `defer endCall()` 之前（LIFO 后进先出！）**：函数退出时先 `endCall()` 掐断所有正在飞向图库的读请求，**然后再 `release()` 释放限流 Boost**，保证没有任何读请求在 Boost 撤掉后撞上 429！
2. **与 `foundry-read` 不同，这里给 `r.proxy.Register` 传入了非空 `recheck` 回调**：因为多步 `Ask` 往往超过 `RecheckEvery = 30s`，必须定期重检本体和数据库是否已被删除或暂停！
3. **跑完 `r.ask` 之后、落盘之前，再调一次 `r.granted` + `still.within(held)`**：如果受限成员在问题运行期间被管理员缩窄了授权，`a.outcome.Result = nil` 直接销毁结果并返回 `errNoLongerGranted`！

## 10.3 HTTP Ask 幂等长轮询与本地防 DNS Rebinding

外部业务系统接入只需调用 `POST /v1/ontologies/{ontologyId}/ask`（带 `Idempotency-Key`）和 `GET /v1/ontologies/{ontologyId}/questions/{questionId}`（配套客户端见 `examples/ask_tool.py`）。

在 `backend/integration/http.go` 实现 `serveHTTP` 与 `httpClientToken`，在 `backend/local/integration.go` 实现 `integrationHosts`：

<!-- implement: integration-serveHTTP -->

```go
func serveHTTP(w http.ResponseWriter, r *http.Request, tool string, resolve ResolveHTTP, bodyTimeout time.Duration) {
	// The GET route also matches HEAD, which would read no question and look pending.
	if r.Method == http.MethodHead {
		httpMethodNotAllowed(http.MethodGet)(w, r)
		return
	}
	client := r.Context()
	requestID := id.New()
	ctx, cancel := context.WithTimeout(client, httpRequestTimeout)
	defer cancel()
	r = r.WithContext(context.WithValue(ctx, httpRequestIDKey{}, requestID))
	w.Header().Set("X-Request-ID", requestID)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	outcome := HTTPOutcome{Tool: tool, RequestID: requestID}
	// See readHTTPQuestion: a refusal must not wait on the body it never reads either. Without a
	// body, net/http is already watching for a hang-up, a read this deadline would fail.
	if tool == HTTPAskTool && r.ContentLength != 0 {
		_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(bodyTimeout))
	}
	call := &Call{}
	resolved, err := resolve(r, r.PathValue("ontologyId"))
	if resolved.Done != nil {
		// A panic skips everything between here and the end, so the ID is read as this runs.
		defer func() {
			outcome.QuestionID = call.QuestionID
			resolved.Done(outcome)
		}()
	}
	if err != nil {
		outcome.Status, outcome.Code = writeHTTPError(w, err, requestID, client)
		return
	}
	started := time.Now()
	var out FoundryQuestionOutput
	if tool == HTTPAskTool {
		out, err = askHTTP(w, r, resolved, call, bodyTimeout)
	} else {
		out, _, err = resolved.Service.GetFoundryQuestion(resolved.Context, resolved.Identity, call, GetFoundryQuestionInput{
			OntologyInput: OntologyInput{WorkspaceID: resolved.WorkspaceID, OntologyID: r.PathValue("ontologyId")}, QuestionID: r.PathValue("questionId"),
		})
	}
	if err != nil {
		outcome.Status, outcome.Code = writeHTTPError(w, err, requestID, client)
	} else if out.Done {
		outcome.Status = http.StatusOK
	} else {
		outcome.Status = http.StatusAccepted
		w.Header().Set("Location", "/v1/ontologies/"+url.PathEscape(r.PathValue("ontologyId"))+"/questions/"+url.PathEscape(out.ID))
		w.Header().Set("Retry-After", "1")
	}
	if resolved.Service.Logger != nil {
		resolved.Service.Logger.Info("Foundry HTTP Ask", "request_id", requestID, "method", r.Method,
			"duration_ms", time.Since(started).Milliseconds(), "status", out.Status, "error_code", outcome.Code)
	}
	if err == nil {
		w.WriteHeader(outcome.Status)
		_ = json.NewEncoder(w).Encode(out)
	}
}
```

<!-- implement: integration-httpClientToken -->

```go
func httpClientToken(caller, key string) string {
	sum := sha256.Sum256([]byte(caller + "\x00" + key))
	return hex.EncodeToString(sum[:])
}
```

<!-- implement: local-integrationHosts -->

```go
func integrationHosts(siteOrigin string) map[string]bool {
	hosts := map[string]bool{"localhost": true, "127.0.0.1": true, "::1": true, "host.docker.internal": true}
	if origin, err := url.Parse(siteOrigin); err == nil && origin.Hostname() != "" {
		hosts[strings.ToLower(origin.Hostname())] = true
	}
	return hosts
}
```

**逐行看三个极其细腻的 HTTP 工程防护：**
1. **`if r.Method == http.MethodHead` 显式拒绝**：Go 1.22+ 的 `GET /...` 路由默认也会匹配 `HEAD`，如果不拦，`HEAD` 会白白走完一遍查库逻辑甚至触发 25 秒长轮询！
2. **`http.NewResponseController(w).SetReadDeadline` 仅在 `r.ContentLength != 0` 时设置**：防慢速请求体（Slowloris）占用连接，同时避免对空请求体误触 `net/http` 的连接断线监听！
3. **`out.Done` 决定 `200 OK` 还是 `202 Accepted` + `Location` + `Retry-After: 1`**：25 秒长轮询稳稳落在 30 秒网关超时内；且 `httpClientToken(caller + "\x00" + key)` 把调用方身份混入幂等键哈希，不同服务传相同 UUID 绝不碰撞。
4. **`integrationHosts` 配合 `http.NewCrossOriginProtection()`**：彻底封死通过恶意域名 DNS Rebinding 偷调本机 `127.0.0.1:8081` MCP / HTTP Ask 的攻击！

*(同时可对照配套文件 `backend/integration/foundry.go` 了解 MCP 38 工具的 `untrustedContentNotice` 注入与 `prepare_operation → execute_operation` 5 分钟载荷哈希两阶段确认，以及 `backend/agent/` + `agent-host/` 如何用 `tools: []` 和 Codex `config/read` 读回校验防止恶意文档劫持本地 Shell。)*

## 10.4 脱敏公开看板快照：`PublicQuery` 与 `Public`（`dashboard/snapshot.go`）

工作区内打开看板实时调 `foundry-read` 现查现算（20 个 Tile 正好对齐单次 `MAX_READS = 20`）；而对外发布公开只读链接（`GET /v1/shared-dashboards/{token}`）时，必须存成经过严格脱敏的不可变快照！

在 `backend/dashboard/snapshot.go` 实现 `PublicQuery` 与 `Public`：

<!-- implement: dashboard-PublicQuery -->

```go
func PublicQuery(echo json.RawMessage) (json.RawMessage, error) {
	var q publicQuery
	if err := json.Unmarshal(echo, &q); err != nil || q.Start.Type == "" || len(q.Return) == 0 {
		return nil, errors.New("the read's query echo is not a query")
	}
	if q.Steps == nil {
		q.Steps = []publicStep{}
	}
	return json.Marshal(q)
}
```

<!-- implement: dashboard-Public -->

```go
func Public(answer json.RawMessage) (json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(answer))
	decoder.UseNumber()
	var out map[string]any
	if err := decoder.Decode(&out); err != nil || out == nil {
		return nil, errors.New("the read's answer is not a JSON object")
	}
	kind, _ := out["kind"].(string)
	if !outputKinds[kind] {
		return nil, fmt.Errorf("the read's answer is of kind %q, not a query's", kind)
	}
	if kind == "rows" {
		rows, ok := out["rows"].([]any)
		if !ok {
			return nil, errors.New("the read's rows are not a list")
		}
		for i, r := range rows {
			row, ok := r.(map[string]any)
			cells, cellsOK := row["cells"].([]any)
			if !ok || !cellsOK {
				return nil, errors.New("a row of the read has no cells")
			}
			for j, c := range cells {
				if e, ok := c.(map[string]any); ok && entityCell(e) {
					cells[j] = map[string]any{"type": e["type"], "name": e["name"]}
				}
			}
			rows[i] = map[string]any{"cells": cells, "edges": []any{}}
		}
	}
	return json.Marshal(cut(out))
}
```

**逐行看脱敏思路：**
- **`PublicQuery` 用白名单结构体 `publicQuery` 过一遍 `Unmarshal → Marshal`**：结构体里故意**不定义** `start.ids`、`start.text` 和 `where` 过滤条件值，反序列化再序列化自动把一切敏感筛选值丢得干干净净，只保留“查了哪些类型、走哪几跳、返回什么聚合”！
- **`Public` 用 `decoder.UseNumber()`**：防止 64 位整数在 `float64` 中转时丢精度；遍历 `rows` 时把每个 `entityCell` 裁剪成只剩 `{"type", "name"}`（彻底抹掉内部 `id`），并清空 `edges`，最后经过 `cut(out)` 截断超长字符串！

## 10.5 本章验收

```bash
cd "$LEARN/backend"
go build ./...
go test ./dashboard/... ./integration -run 'TestHTTP'
go test ./local -run 'TestIntegration'
go test ./workers/foundry-ask-worker -run 'TestRun|TestWithin|TestAsk'
python3 "$UPSTREAM/guide/tools/steps.py" check 10 "$LEARN"
```

所有单测绿灯且 `steps.py check 10 "$LEARN"` 通过！

**最后一个核心症状出现了**：从接入、建本体、写图库、数据治理、图探索到业务层多出口召回全部跑通了！但怎么科学评测：外部 Agent 接了我们的图谱后到底有没有真的被帮到？改了一条本体规则到底影响了多少条线上数据？客户填的自定义模型或 Ollama 到底支不支持严格工具调用？第 11 章，我们亲手实现**六层生产级评测与质量门禁体系**的最后 4 个核心后端单元！
