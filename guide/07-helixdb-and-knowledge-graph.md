# 第 7 章：HelixDB 接入与知识图谱落地（网关、代理围栏与图内证据模型）

**上一章留下的问题**：Ontology Agent 在执行 `Ingest`、`Extract`、`Revise`、`Read`、`Ask` 时都要频繁读写 HelixDB。如果直接把 HelixDB 的地址、控制面密钥（Provisioner Key）和租户头交给跑着 LLM 的 Sidecar，会立刻出现四个致命风险：
1. **越权串租户**：被 Prompt 注入或出 bug 的 Agent 带着密钥去改别的租户的图库；
2. **双写脑裂**：第 6 章的 `renewLease` 硬围栏拉响后，怎么让 Sidecar 正在发往 HelixDB 的请求毫秒级全部断开？
3. **只读口被走私写请求**：`Read` / `Ask` / `Revise` 只应允许读图，如果请求体里夹带重复 JSON 键 `{"request_type":"write","request_type":"read"}` 怎么办？
4. **多版本隔离与证据溯源**：单机只有一个 HelixDB 实例，多个 Load 怎么互不污染？实体、关系和来源证据在图数据库里长什么样？

**本章的做法**：亲手实现 Foundry 接入 HelixDB 的全部核心代码——控制面客户端 `helixgateway.Query`、读写代理 `graphproxy.Proxy`（3 函数）、只读代理 `graphproxy.ReadProxy` 防重复键走私，以及 Go 侧直查 HelixDB 的 `/v2/query` JSON AST 构造函数 `AskingQuery`（共 **6 个生产函数**）。

```text
先看哪一层要改（第 7 章 6 个手写单元）：
backend/pkg/helixgateway/helixgateway.go  → (*Client).Query           控制面直连 /v2/query，注入密钥与租户头，封顶响应 32 MiB
backend/graphproxy/graphproxy.go          → Serve                     为单次写任务在 127.0.0.1:0 起临时代理并绑定 BaseContext
                                          → (*Proxy).ServeHTTP        校验存活、路由、常量时间令牌与绑定重检，转发请求
                                          → readQuery                 严格限制 X-Helix-* 头白名单与 2 MiB 请求体上限
backend/graphproxy/readonly.go            → (*ReadProxy).ServeHTTP    强制 request_type=="read" 并重序列化防重复键走私
backend/ontologyagent/asking.go           → AskingQuery               Go 侧直查 HelixDB /v2/query JSON AST 实战
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 零信任隔离 Sidecar 与 HelixDB，实现“租户锁定、租约联动熔断、协议层只读强制、网关限流退避”，并落地完整的知识图谱实体/关系/来源证据模型 |
| **要实现什么** | `helixgateway-Query`、`graphproxy-Serve`、`graphproxy-ServeHTTP`、`graphproxy-readQuery`、`graphproxy-ReadProxy-ServeHTTP`、`ontologyagent-AskingQuery`（6 个生产函数） |
| **要调用什么** | HelixDB `POST /v2/query`、`X-Helix-Require-Writer`、`X-Helix-Await-Durable`、`subtle.ConstantTimeCompare`、`http.Server.BaseContext`、`context.AfterFunc` |
| **为什么这样做** | 整个 `backend/` Go 源码里没有手拼 HQL 文本——所有读写全部走 `/v2/query` JSON AST，经由 Go 回环代理把凭据、租户、读写权限和租约寿命牢牢锁死在控制面 |

## 7.1 准备本章工作区

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 07 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 07 | grep "^edit"
```

## 7.2 底层入口：控制面网关客户端 `helixgateway.Query`

在 `backend/pkg/helixgateway/helixgateway.go` 实现 `(*Client).Query`——这是整个 Foundry 后端发往 HelixDB 的唯一出口：

<!-- implement: helixgateway-Query -->

```go
func (c *Client) Query(ctx context.Context, endpoint, tenantID string, body []byte, extra http.Header) (Response, error) {
	if (c.ProvisionerKey == "" && !c.Keyless) || c.HTTP == nil || c.MaxResponseBytes <= 0 {
		return Response{}, fmt.Errorf("helixgateway: no provisioner key, HTTP client or response limit")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return Response{}, err
	}
	for name, values := range extra {
		for _, v := range values {
			req.Header.Add(name, v)
		}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", UserAgent())
	req.Header.Del("Authorization")
	if c.ProvisionerKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.ProvisionerKey)
	}
	if tenantID != "" {
		req.Header.Set("X-Helix-Tenant-ID", tenantID)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return Response{}, err
	}
	defer func() { _ = resp.Body.Close() }() // best-effort: read whole below
	if resp.ContentLength > c.MaxResponseBytes {
		return Response{}, ErrResponseTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, c.MaxResponseBytes+1))
	if err != nil {
		return Response{}, err
	}
	if int64(len(data)) > c.MaxResponseBytes {
		return Response{}, ErrResponseTooLarge
	}
	return Response{StatusCode: resp.StatusCode, ContentType: resp.Header.Get("Content-Type"), Body: data}, nil
}
```

**逐行看 `Query`：**
- **先拷贝 `extra`，再由控制面强行覆盖安全头**：先 `req.Header.Del("Authorization")` 再按 `ProvisionerKey` 注入，最后强制写 `X-Helix-Tenant-ID`——无论上游透传了什么额外头，都不可能覆盖认证与租户身份！
- **本地单机模式设 `Keyless: true`**：单机 HelixDB 不验 Bearer Token，所有本体共享一个实例并靠图内 `foundry_load` 属性隔离。
- **`io.LimitReader(resp.Body, c.MaxResponseBytes+1)`**：防超大响应体把后端内存打爆（默认封顶 `32 MiB`）。

## 7.3 读写代理：`graphproxy.Proxy` 与租约联动熔断（`graphproxy/graphproxy.go`）

每次 `GraphWorker` 执行一次 `Ingest`/`Extract`/`DeleteLoad` 尝试，就调用 `Serve` 在 `127.0.0.1:0` 临时开一个只服务本次尝试的代理，生成一次性 32 字节随机令牌传给 Ontology Agent。

在 `backend/graphproxy/graphproxy.go` 依次实现 `Serve`、`ServeHTTP` 和 `readQuery`：

<!-- implement: graphproxy-Serve -->

```go
func Serve(ctx context.Context, binding Binding, gateway Querier, recheck func(context.Context) error, admissionWait time.Duration) (*Proxy, error) {
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return nil, fmt.Errorf("graphproxy: token: %w", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("graphproxy: listen: %w", err)
	}
	p := &Proxy{
		ctx: ctx, binding: binding, gateway: gateway, token: base64.RawURLEncoding.EncodeToString(secret), listener: ln,
		bound: newRechecker(recheck, time.Now()), admissionWait: admissionWait, now: time.Now,
	}
	// Every request's context derives from ctx, so ending it cancels the gateway calls in flight.
	p.server = &http.Server{Handler: p, ReadHeaderTimeout: 10 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	go func() { _ = p.server.Serve(ln) }() // ends with Close
	return p, nil
}
```

<!-- implement: graphproxy-ServeHTTP -->

```go
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	refuse := refuser(w, r, p.binding.OntologyID)
	if p.ctx.Err() != nil {
		refuse(http.StatusServiceUnavailable, "the attempt this proxy served has ended")
		return
	}
	if !routed(r, refuse) {
		return
	}
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || subtle.ConstantTimeCompare([]byte(got), []byte(p.token)) != 1 {
		refuse(http.StatusUnauthorized, "the job's token is required")
		return
	}
	body, extra, ok := readQuery(r, passThrough, refuse)
	if !ok {
		return
	}
	if err := p.stillBound(r.Context()); err != nil {
		refuse(http.StatusForbidden, status.Convert(err).Message())
		return
	}
	f := forwarder{gateway: p.gateway, admissionWait: p.admissionWait, now: p.now}
	f.forward(r.Context(), w, refuse, p.binding, body, extra, p.stillBound)
}
```

<!-- implement: graphproxy-readQuery -->

```go
func readQuery(r *http.Request, allowed []string, refuse func(int, string)) ([]byte, http.Header, bool) {
	extra := http.Header{}
	for name, values := range r.Header {
		if !strings.HasPrefix(strings.ToLower(name), "x-helix-") {
			continue
		}
		canonical := http.CanonicalHeaderKey(name)
		if !slices.Contains(allowed, canonical) {
			refuse(http.StatusBadRequest, "the proxy chooses the database; "+canonical+" is not accepted")
			return nil, nil, false
		}
		extra[canonical] = values
	}
	if r.ContentLength > MaxRequestBytes {
		refuse(http.StatusRequestEntityTooLarge, fmt.Sprintf("a query is at most %d bytes", MaxRequestBytes))
		return nil, nil, false
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, MaxRequestBytes+1))
	if err != nil {
		refuse(http.StatusBadRequest, "the body could not be read")
		return nil, nil, false
	}
	if len(body) > MaxRequestBytes {
		refuse(http.StatusRequestEntityTooLarge, fmt.Sprintf("a query is at most %d bytes", MaxRequestBytes))
		return nil, nil, false
	}
	return body, extra, true
}
```

**逐行看 `graphproxy.go` 如何与第 6 章的租约硬围栏无缝咬合：**
1. **`BaseContext: func(net.Listener) context.Context { return ctx }`**：把 `http.Server` 每一个连接/请求的上下文直接派生自本次加载尝试的 `ctx`！一旦第 6 章 `renewLease` 的 `fence` 定时器拉响 `cancel()`，所有经由 `Proxy` 发往 HelixDB 的在途写请求**瞬间同时取消**！
2. **`readQuery` 拦截所有非法 `X-Helix-*` 头**：读写代理只放行 `passThrough = ["X-Helix-Require-Writer", "X-Helix-Await-Durable"]`；如果 Agent 企图自己带 `X-Helix-Tenant-ID`，直接返回 `400 Bad Request`！
3. **`p.stillBound` 每 `RecheckEvery = 30s` 重新核验绑定**：如果用户在加载中途删除了本体或暂停了数据库，最多 30 秒内代理就会返回 `403 Forbidden` 止血；而配套的 `forwarder.forward` 会对网关准入拒绝（`429` / `503 rate_limit_unavailable`）自动做抖动指数退避重试（`250ms` → `4s`），因为被准入拒绝的请求从未执行过，安全可重试！

## 7.4 只读代理：`ReadProxy.ServeHTTP` 防 JSON 重复键走私（`graphproxy/readonly.go`）

`foundry-read`、`AskWorker`、`Revise`、`HealWorker` 共用单 Pod 级只读代理 `ReadProxy`（每次读调用通过 `Register(ctx, binding, recheck)` 领一把临时令牌，`ctx` 结束时 `context.AfterFunc` 自动销毁令牌）。

现在在 `backend/graphproxy/readonly.go` 实现 `(*ReadProxy).ServeHTTP`——特别注意第 164–175 行的经典安全防线：

<!-- implement: graphproxy-ReadProxy-ServeHTTP -->

```go
func (p *ReadProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	call, registered := p.registered(r)
	refuse := refuser(w, r, call.binding.OntologyID)
	if !routed(r, refuse) {
		return
	}
	if !registered {
		refuse(http.StatusUnauthorized, "a live read's token is required")
		return
	}
	body, extra, ok := readQuery(r, readPassThrough, refuse)
	if !ok {
		return
	}
	stillBound := func(ctx context.Context) error { return call.bound.stillBound(ctx, p.now, call.binding.OntologyID) }
	if err := stillBound(r.Context()); err != nil {
		refuse(http.StatusForbidden, status.Convert(err).Message())
		return
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(body, &envelope); err != nil {
		refuse(http.StatusBadRequest, "the body is not a query request")
		return
	}
	var requestType string
	if _, alias := envelope["requestType"]; alias || json.Unmarshal(envelope["request_type"], &requestType) != nil || requestType != "read" {
		refuse(http.StatusForbidden, `only queries whose request_type is "read" are served`)
		return
	}
	// Written again from the object checked: a duplicate request_type the
	// gateway might read in place of this one is gone.
	body, err := json.Marshal(envelope)
	if err != nil {
		refuse(http.StatusBadRequest, "the body is not a query request")
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(call.ctx, cancel)
	defer stop()
	p.forward(ctx, w, refuse, call.binding, body, extra, stillBound)
}
```

**逐行看为什么必须“反序列化 → 检查 → 重新 `json.Marshal`”：**
- 如果只做校验、原样转发原始 `body`，恶意构造的 `{"request_type":"write","request_type":"read"}` 会骗过 Go 的 `json.Unmarshal`（Go 的 map 取最后一个键 `"read"`），但下游 Rust 或其他解析器若取第一个键 `"write"`，就会在只读代理上执行写操作！
- 重新 `json.Marshal(envelope)` 后，发往 HelixDB 的 JSON 保证只存在唯一一个 `"request_type":"read"`；同时拒绝驼峰别名 `requestType` 和 `X-Helix-Await-Durable` 头，彻底封死走私路径！

## 7.5 知识图谱在 HelixDB 里的实体、关系与来源证据模型

在 HelixDB 里，Foundry 把业务图谱与溯源账本统一建模在同一个图中，靠 **`foundry_load`**（等于创建它的 Load Job ULID）做全图隔离：

```text
[FoundryLoad]  Load 标记节点（记录 foundry_load、ontology_version="foundry-v1"；最先写、DeleteLoad 最后删）
[FoundryTx]    双时间事务节点（记录 SyncID/ChangeSeq 或 DocumentID/UploadedAt、有效时间 valid_time）

业务子图（标签按 ontology.toml 命名）：
  (Commitment) ──[promised_to, foundry_load, fact_key="fk_99", confidence=0.92]──► (Account)
   • foundry_load = <loadID>                                                        • foundry_load = <loadID>
   • norm_name = "5000 service credit"                                              • entity_key = "sACC-007"
   • amount_usd = 5000, due_on = 2026-11-30                                         • account_name = "Northwind Traders"
                                                                                    • account_name__nn = "northwind traders"
                                                                                           ▲
来源证据与治理子图（所有系统节点以 Foundry 开头，系统边以 FOUNDRY_ 开头）：                      │ FOUNDRY_CONCERNS
  (FoundryEvidence)                                                                  (FoundryReview)
   • kind="row": source, mapping, row_key                                             • review_key, reason="ambiguous"|...
   • kind="quote": doc_id, fact_key, start, end, quote, confidence                    • type, norm_name, doc_id, section, start, end
         │ FOUNDRY_FROM_SECTION
         ▼
  (FoundrySection, ordinal=0) ──[FOUNDRY_IN_DOCUMENT]──► (FoundryDocument, doc_id)
  (FoundryMention) ──[FOUNDRY_MENTION_OF]──► (Account / Contact / ...)
  (FoundryViolation)  ← Ingest Sweep 产出的约束违规记录
```

## 7.6 Go 侧直查 HelixDB 的 `/v2/query` AST 实战：`AskingQuery`（`ontologyagent/asking.go`）

最后实现 4 处 Go 直读 HelixDB 查询中最精炼的一处——`AskingQuery`（用于找出某 Load 里所有正在询问某个 `(type, norm_name)` 的待审文档 `doc_id`，为第 8 章跨文档别名回写提供输入）：

<!-- implement: ontologyagent-AskingQuery -->

```go
func AskingQuery(load, ty, name string) ([]byte, error) {
	predicates := []any{}
	for _, p := range [][2]string{{"foundry_load", load}, {"$label", "FoundryReview"}, {"type", ty}, {"norm_name", name}} {
		predicates = append(predicates, map[string]any{"eq": map[string]any{"left": map[string]string{"property": p[0]},
			"right": map[string]any{"constant": map[string]string{"string": p[1]}}}})
	}
	root := map[string]any{"value_map": map[string]any{"input": map[string]any{"limit": map[string]any{
		"input": map[string]any{"nodes_where": map[string]any{"predicate": map[string]any{"and": map[string]any{"predicates": predicates}}}},
		"count": map[string]int{"literal": AskingReviewsMax}}}, "properties": []string{"doc_id", "reason", "entity_key"}}}
	return json.Marshal(map[string]any{"request_type": "read", "query": map[string]any{"read": map[string]any{
		"entries": []any{map[string]any{"query": map[string]any{"name": "items", "root": root}}}, "returns": []string{"items"}}}})
}
```

**逐行看 HelixDB v3 查询 AST 的两个黄金性能原则：**
1. **`nodes_where` 用 `and` 同时匹配 `foundry_load`、`$label`、`type`、`norm_name`**：直接命中 HelixDB 的等值位图交集与 `IndexLevel::NAMES` 索引，绝不全表扫图！
2. **`count: {"literal": AskingReviewsMax}` + `value_map.properties: ["doc_id", "reason", "entity_key"]`**：`limit` 必须传字面量才能触发引擎提前终止，同时只投影需要的 3 个轻量字段，避开大体积的原文 `quote`！

## 7.7 本章验收

```bash
cd "$LEARN/backend"
go build ./...
go test ./pkg/helixgateway/... ./graphproxy/...
go test ./ontologyagent -run 'TestAsking'
python3 "$UPSTREAM/guide/tools/steps.py" check 07 "$LEARN"
```

特别留意 `graphproxy` 的单测：它会真实演练 **JSON 重复键走私拦截**、**非法 `X-Helix-*` 头拒绝**、**429/503 限流自动退避重试**以及 **`ctx` 取消即断流**！

**新的症状出现了**：现在实体、关系、证据和待审项都已经安全落进 HelixDB 了，但真实抽取必有歧义、冲突和未声明的新关系，自动化编排怕配出死循环，受限成员只能看授权数据源。第 8 章，我们把整套**数据治理闭环**亲手写实！
