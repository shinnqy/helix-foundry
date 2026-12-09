# 第 9 章：图探索后端、实时规则读取与前端复用接入

**上一章留下的问题**：数据治理闭环已经建好，现在要为前端的图探索器（Explorer）、有界表格（Records）、审核队列（Reviews）和文档阅读器（Documents）提供安全、快速、高并发可控的**后端读图能力**：
1. 浏览器一次打开仪表盘或实体详情页会发 `POST .../loads/{loadId}:read`（最多 20 条 `ReadItem`，覆盖 `entity`/`pattern`/`explain`/`violations`/`evidence`/`query`/`view` 7 种实时 Datalog 读取），后端怎么防止某个工作区并发读爆 Sidecar，且把响应大小和契约格式死死守住？
2. 审核列表和审核打标需要直接从 HelixDB 查 `FoundryReview`、`FOUNDRY_CONCERNS`、`FoundryEvidence` 和 `FOUNDRY_FROM_SECTION`——Go 后端怎么在一条 `/v2/query` 复合查询里把多跳关联一次性捞齐、做好游标翻页和 Load 切换保护，并且绝不信任前端传来的置信度？
3. 本指南聚焦后端，**前端（`src/web/areas/{explore,records,documents}`）将在第 12 章直接复制复用**——它究竟怎么对接这些后端接口，又在浏览器侧做了哪些配合（超级节点保护、UTF-8 偏移映射、`rehypeMarks` 高亮）？

**本章的做法**：亲手实现图探索与溯源背后的 **4 个核心后端读取函数**，并给出前端复用的接口契约与协同原理图。

```text
先看哪一层要改（第 9 章 4 个手写单元）：
backend/services/foundry-read/read.go  → (*reader).Read            7 类实时 Datalog 规则读取、预算封装、ReadProxy 注册与契约核验
                                       → (*workspaceLimit).acquire 单工作区并发读闸门（sync.Once 防重复释放）
backend/api/reviews.go                 → (*Service).ListFoundryReviews   一条 /v2/query 复合查询分页拉取审核项与 FOUNDRY_CONCERNS 实体
backend/api/review_labels.go           → (*Service).foundryFactQuote     服务端权威核验 FoundryEvidence + FOUNDRY_FROM_SECTION 引文置信度
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 提供并发受控的实时 Datalog 规则读取与证明树服务，以及安全、分页有界的 HelixDB 审核/证据直读接口，支撑前端图探索与文档高亮 |
| **要实现什么** | `foundryread-Read`、`foundryread-acquire`、`api-ListFoundryReviews`、`api-foundryFactQuote`（4 个生产函数） |
| **要调用什么** | `graphproxy.BindRead` + `ReadProxy.Register`、`ontologyagent.CheckReadResult`、HelixDB `range`/`out_e`/`out`/`dedup`/`value_map` |
| **为什么这样做** | 把“复杂规则计算”统一收敛到有并发和预算护栏的 `foundry-read`，把“高频简单元数据读”收敛到一次往返的 HelixDB 复合查询，前端直接复用无需重造轮子 |

## 9.1 准备本章工作区

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 09 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 09 | grep "^edit"
```

## 9.2 实时规则与证明读取服务：`foundry-read`（`services/foundry-read/read.go`）

`foundry-read` 支撑整个平台的 7 种语义读：`entity`（派生事实与标记）、`pattern`（规则谓词匹配）、`explain`（Datalog 证明树）、`violations`（约束违规分页）、`evidence`（行或文档引文证据）、`query`（强类型多跳路径查询与聚合）、`view`（受限成员权限裁剪后的本体）。

在 `backend/services/foundry-read/read.go` 中实现 `(*reader).Read` 与并发限流器 `(*workspaceLimit).acquire`：

<!-- implement: foundryread-Read -->

```go
func (r *reader) Read(ctx context.Context, req *foundryreadv1.ReadRequest) (*foundryreadv1.ReadResponse, error) {
	if req.GetWorkspaceId() == "" || req.GetOntologyId() == "" || req.GetLoadId() == "" || req.GetOntologyVersion() == "" || req.GetOntologyToml() == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_id, ontology_id, load_id, ontology_version and ontology_toml are required")
	}
	reads, err := ontologyagent.ParseReads(req.GetReadsJson())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	release, ok := r.limit.acquire(req.GetWorkspaceId())
	if !ok {
		return nil, status.Errorf(codes.ResourceExhausted, "the workspace already runs %d graph reads; try again when one ends", r.limit.max)
	}
	defer release()
	infoCtx, cancelInfo := context.WithTimeout(ctx, agentReadyWait)
	info, err := r.agent.Info(infoCtx)
	cancelInfo()
	if err != nil {
		log.From(ctx).Warn("foundry-read: the ontology agent is unavailable", "err", err)
		return nil, status.Error(codes.Unavailable, "the graph reader is unavailable; try again")
	}
	if info.GetContractVersion() != ontologyagent.ContractVersion {
		return nil, status.Errorf(codes.FailedPrecondition, "the graph reader speaks contract %s, not %s", info.GetContractVersion(), ontologyagent.ContractVersion)
	}
	binding, err := graphproxy.BindRead(ctx, r.db, r.dbs, req.GetWorkspaceId(), req.GetOntologyId())
	if err != nil {
		return nil, err // gRPC statuses: NotFound, FailedPrecondition, Unavailable
	}
	budget := ontologyagent.DefaultReadBudget
	callCtx, cancel := context.WithTimeout(ctx, time.Duration(budget.WallMS)*time.Millisecond+readTail)
	defer cancel() // ends the token and any of the call's reads still in flight
	// The call ends well within graphproxy.RecheckEvery, so its binding is not checked again.
	token, err := r.proxy.Register(callCtx, binding, nil)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "register read: %v", err)
	}
	var visibility *ontologyagent.Visibility
	if raw := req.GetVisibilityJson(); raw != "" {
		visibility = &ontologyagent.Visibility{}
		if err := json.Unmarshal([]byte(raw), visibility); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "visibility_json: %v", err)
		}
	}
	body, err := json.Marshal(ontologyagent.ReadRequest{
		RequestID: id.New(), Database: binding.TenantID, Load: req.GetLoadId(), OntologyTOML: req.GetOntologyToml(),
		OntologyVersion: req.GetOntologyVersion(),
		Helix: ontologyagent.HelixTarget{
			URL: r.proxy.URL(), Token: token, MaxRequestBytes: graphproxy.MaxRequestBytes, TimeoutSecs: helixTimeoutSecs,
		},
		AsOf: r.now().UTC().Format(time.DateOnly), Budget: budget, Reads: reads,
		Visibility: visibility, MappingsTOML: req.GetMappingsToml(),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encode read: %v", err)
	}
	result, err := r.agent.Read(callCtx, body)
	if err != nil {
		return nil, agentError(ctx, err)
	}
	if len(result) > MaxResultBytes {
		return nil, status.Errorf(codes.ResourceExhausted, "the reads' result is %d KiB, past the %d MiB a read returns; ask for fewer reads at once",
			len(result)>>10, MaxResultBytes>>20)
	}
	if err := ontologyagent.CheckReadResult(result, reads); err != nil {
		log.From(ctx).Error("foundry-read: unreadable result from the ontology agent", "err", err)
		return nil, status.Error(codes.Internal, "the graph reader returned a result Helix can't read")
	}
	return &foundryreadv1.ReadResponse{ResultJson: string(result)}, nil
}
```

<!-- implement: foundryread-acquire -->

```go
func (l *workspaceLimit) acquire(workspaceID string) (release func(), ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.running[workspaceID] >= l.max {
		return nil, false
	}
	l.running[workspaceID]++
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			if l.running[workspaceID]--; l.running[workspaceID] == 0 {
				delete(l.running, workspaceID)
			}
		})
	}, true
}
```

**逐行看 `foundry-read`：**
- **`AsOf: r.now().UTC().Format(time.DateOnly)`**：所有 Datalog 规则里的 `today` 都由控制面按当天 UTC 日期注入，绝不落盘物化！
- **`defer cancel()` 绑定 `r.proxy.Register(callCtx, binding, nil)`**：读完一返回，`callCtx` 立刻取消，`ReadProxy` 里的一次性令牌同步注销，且因为单次读的墙钟预算只有 `5000ms + readTail`（远小于 `RecheckEvery = 30s`），传 `nil` 省掉多余绑定重检。
- **`ontologyagent.CheckReadResult(result, reads)`**：返回前端前后端亲自做一次契约结构检验，并卡死 `MaxResultBytes = 3 MiB`。
- **`workspaceLimit.acquire` 用 `sync.Once` + 归零即 `delete`**：防重复 `release()` 把计数减成负数，同时避免大量工作区把 map 撑大泄漏内存。

## 9.3 单次往返复合读图：`ListFoundryReviews` 与 `foundryFactQuote`

看两处最经典的 Go 侧直读 HelixDB 实现——它们展示了如何在**一次 `/v2/query` HTTP 请求**里，利用变量引用（`{"var": "review_nodes"}`）同时捞出主节点、出边（`out_e`）和去重目标节点（`dedup(out)`），零 N+1 查询！

在 `backend/api/reviews.go` 实现 `ListFoundryReviews`：

<!-- implement: api-ListFoundryReviews -->

```go
func (s *Service) ListFoundryReviews(ctx context.Context, req *foundryv1.ListFoundryReviewsRequest) (*foundryv1.ListFoundryReviewsResponse, error) {
	o, err := s.liveFoundryOntology(ctx, req.GetWorkspaceId(), req.GetOntologyId())
	if err != nil {
		return nil, err
	}
	keys := req.GetReviewKeys()
	// A page token is the load its list read and where the next page
	// starts: <load id>:<offset>.
	tokenLoad, offset := "", 0
	switch token := req.GetPageToken(); {
	case len(keys) > maxReviewKeys:
		return nil, status.Errorf(codes.InvalidArgument, "review_keys names at most %d reviews", maxReviewKeys)
	case len(keys) > 0 && token != "":
		return nil, status.Error(codes.InvalidArgument, "review_keys and page_token can't be used together")
	case token != "":
		var at string
		tokenLoad, at, _ = strings.Cut(token, ":")
		offset, err = strconv.Atoi(at)
		if err != nil || tokenLoad == "" || offset <= 0 || offset > maxReviewOffset || strconv.Itoa(offset) != at {
			return nil, status.Error(codes.InvalidArgument, "page_token is not one this list returned")
		}
	}
	for _, key := range keys {
		if key == "" || len(key) > maxReviewKeyBytes || strings.ContainsFunc(key, unicode.IsControl) {
			return nil, status.Error(codes.InvalidArgument, "each review key is 1 to 256 bytes")
		}
	}
	if o.CurrentLoadID == nil {
		return nil, status.Error(codes.FailedPrecondition, "load the ontology before reading its reviews")
	}
	load, err := s.deps.DB.GetFoundryLoad(ctx, o.ID, *o.CurrentLoadID)
	switch {
	case errors.Is(err, foundrystore.ErrNotFound):
		return nil, status.Error(codes.NotFound, "load not found")
	case err != nil:
		return nil, status.Errorf(codes.Internal, "get load: %v", err)
	case !load.Status.Servable():
		return nil, status.Error(codes.FailedPrecondition, "the load is not ready")
	case tokenLoad != "" && tokenLoad != load.ID:
		return nil, status.Error(codes.FailedPrecondition, "another load became current since the first page: list the reviews again")
	case s.deps.Graph == nil:
		return nil, status.Error(codes.Unavailable, "graph reads are not available here")
	}
	predicates := []any{eqConstant("foundry_load", load.ID), eqConstant("$label", "FoundryReview")}
	if len(keys) > 0 {
		either := make([]any, 0, len(keys))
		for _, key := range keys {
			either = append(either, eqConstant("review_key", key))
		}
		predicates = append(predicates, map[string]any{"or": map[string]any{"predicates": either}})
	}
	// One past the page says whether another follows.
	end := offset + reviewPage + 1
	if len(keys) > 0 {
		end = len(keys)
	}
	reviews := map[string]any{"nodes": map[string]any{"reference": map[string]string{"var": "review_nodes"}}}
	concerns := func(step string) map[string]any {
		return map[string]any{step: map[string]any{"input": reviews, "label": "FOUNDRY_CONCERNS"}}
	}
	entries := []any{
		map[string]any{"query": map[string]any{"name": "review_nodes", "root": map[string]any{"range": map[string]any{
			"input": map[string]any{"nodes_where": map[string]any{"predicate": map[string]any{"and": map[string]any{"predicates": predicates}}}},
			"start": map[string]int{"literal": offset}, "end": map[string]int{"literal": end},
		}}}},
		map[string]any{"query": map[string]any{"name": "items", "root": map[string]any{"value_map": map[string]any{"input": reviews,
			"properties": append([]string{"$id"}, reviewProperties...)}}}},
		// The entities each concerns: the edges say whose, the nodes who.
		map[string]any{"query": map[string]any{"name": "review_concerns", "root": map[string]any{"edge_properties": map[string]any{"input": concerns("out_e")}}}},
		map[string]any{"query": map[string]any{"name": "concerned", "root": map[string]any{"values": map[string]any{
			"input":      map[string]any{"dedup": map[string]any{"input": concerns("out")}},
			"properties": []string{"$id", "$label", "entity_key", "norm_name", "name"},
		}}}},
	}
	body, err := json.Marshal(map[string]any{"request_type": "read", "query": map[string]any{"read": map[string]any{
		"entries": entries, "returns": []string{"items", "review_concerns", "concerned"}}}})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "build the read: %v", err)
	}
	code, out, err := s.deps.Graph.ReadQuery(ctx, o.TenantID, body)
	if err != nil {
		return nil, err
	}
	if code != 200 {
		return nil, status.Error(codes.Unavailable, "the review graph could not be read; try again")
	}
	var response struct {
		Items    []map[string]json.RawMessage `json:"items"`
		Concerns []struct {
			From int64 `json:"$from"`
			To   int64 `json:"$to"`
		} `json:"review_concerns"`
		Concerned []struct {
			ID        int64  `json:"$id"`
			Label     string `json:"$label"`
			EntityKey string `json:"entity_key"`
			NormName  string `json:"norm_name"`
			Name      string `json:"name"`
		} `json:"concerned"`
	}
	if err := json.Unmarshal(out, &response); err != nil {
		return nil, status.Error(codes.Internal, "read review graph response")
	}
	result := &foundryv1.ListFoundryReviewsResponse{LoadId: load.ID}
	if len(keys) == 0 && len(response.Items) > reviewPage {
		response.Items = response.Items[:reviewPage]
		if next := offset + reviewPage; next <= maxReviewOffset {
			result.NextPageToken = load.ID + ":" + strconv.Itoa(next)
		}
	}
	// An entity is one of the ontology's, by the identity a review names it
	// by: Foundry's own nodes, and one with neither, are left out.
	entities := map[int64]*foundryv1.FoundryReviewEntity{}
	for _, e := range response.Concerned {
		if e.Label != "" && !strings.HasPrefix(e.Label, "Foundry") && (e.EntityKey != "") != (e.NormName != "") {
			entities[e.ID] = &foundryv1.FoundryReviewEntity{Type: e.Label, EntityKey: e.EntityKey, NormName: e.NormName, Name: e.Name}
		}
	}
	concerned := map[int64][]*foundryv1.FoundryReviewEntity{}
	for _, edge := range response.Concerns {
		if e, ok := entities[edge.To]; ok && !slices.Contains(concerned[edge.From], e) {
			concerned[edge.From] = append(concerned[edge.From], e)
		}
	}
	// Whether a conflict can be approved is its link's: read the load's
	// schema once, only when one is listed.
	var oneValued func(link string) bool
	for _, item := range response.Items {
		r := foundryReviewToProto(item)
		var nodeID int64
		if json.Unmarshal(item["$id"], &nodeID) == nil {
			r.Entities = concerned[nodeID]
		}
		if r.GetReason() == "conflict" && r.GetSettle() == foundryv1.FoundryReviewSettle_FOUNDRY_REVIEW_SETTLE_RELEASE {
			if oneValued == nil {
				ontologyTOML, err := s.loadOntologyTOML(ctx, o.ID, load.VersionID)
				if err != nil {
					return nil, err
				}
				oneValued = func(link string) bool {
					one, err := foundrymodel.FoundryOneValuedLink(ontologyTOML, link)
					return err == nil && one
				}
			}
			if !oneValued(r.GetLink()) {
				r.Settle = foundryv1.FoundryReviewSettle_FOUNDRY_REVIEW_SETTLE_UNSPECIFIED
			}
		}
		result.Reviews = append(result.Reviews, r)
	}
	return result, nil
}
```

再在 `backend/api/review_labels.go` 实现 `foundryFactQuote`——它在审核员对“已入图随机抽样卡片”打标（第 11 章）时，由**服务端直接去 HelixDB 核对 `FoundryEvidence` + `FOUNDRY_FROM_SECTION` 的 `(ordinal, start, end)`**，权威读出真实的 `link` 和 `confidence`，彻底防止客户端伪造置信度污染准确率报表！

<!-- implement: api-foundryFactQuote -->

```go
func (s *Service) foundryFactQuote(ctx context.Context, o *foundrymodel.FoundryOntology, load, doc, factKey string, span foundrymodel.FoundryClaimSpan) (string, *float64, error) {
	eq := func(property, value string) any {
		return map[string]any{"eq": map[string]any{"left": map[string]string{"property": property}, "right": map[string]any{"constant": map[string]string{"string": value}}}}
	}
	ref := map[string]any{"nodes": map[string]any{"reference": map[string]string{"var": "quotes"}}}
	entries := []any{
		map[string]any{"query": map[string]any{"name": "quotes", "root": map[string]any{"limit": map[string]any{
			"input": map[string]any{"nodes_where": map[string]any{"predicate": map[string]any{"and": map[string]any{"predicates": []any{
				eq("$label", "FoundryEvidence"), eq("foundry_load", load), eq("fact_key", factKey), eq("doc_id", doc)}}}}},
			"count": map[string]int{"literal": 201}}}}},
		map[string]any{"query": map[string]any{"name": "items", "root": map[string]any{"values": map[string]any{"input": ref,
			"properties": []string{"$id", "start", "end", "link", "confidence"}}}}},
		map[string]any{"query": map[string]any{"name": "in_section", "root": map[string]any{"edge_properties": map[string]any{
			"input": map[string]any{"out_e": map[string]any{"input": ref, "label": "FOUNDRY_FROM_SECTION"}}}}}},
		map[string]any{"query": map[string]any{"name": "sections", "root": map[string]any{"values": map[string]any{
			"input": map[string]any{"out": map[string]any{"input": ref, "label": "FOUNDRY_FROM_SECTION"}}, "properties": []string{"$id", "ordinal"}}}}},
	}
	body, err := json.Marshal(map[string]any{"request_type": "read", "query": map[string]any{"read": map[string]any{
		"entries": entries, "returns": []string{"items", "in_section", "sections"}}}})
	if err != nil {
		return "", nil, err
	}
	if s.deps.Graph == nil {
		return "", nil, status.Error(codes.Unavailable, "graph reads are not available here")
	}
	code, out, err := s.deps.Graph.ReadQuery(ctx, o.TenantID, body)
	if err != nil {
		return "", nil, err
	}
	if code != 200 {
		return "", nil, status.Error(codes.Unavailable, "the graph could not be read; try again")
	}
	var response struct {
		Items []struct {
			ID         int64    `json:"$id"`
			Start      *uint32  `json:"start"`
			End        *uint32  `json:"end"`
			Link       string   `json:"link"`
			Confidence *float64 `json:"confidence"`
		} `json:"items"`
		InSection []struct {
			From int64 `json:"$from"`
			To   int64 `json:"$to"`
		} `json:"in_section"`
		Sections []struct {
			ID      int64   `json:"$id"`
			Ordinal *uint32 `json:"ordinal"`
		} `json:"sections"`
	}
	if err := json.Unmarshal(out, &response); err != nil {
		return "", nil, status.Error(codes.Internal, "read graph response")
	}
	ordinal := map[int64]uint32{}
	for _, sec := range response.Sections {
		if sec.Ordinal != nil {
			ordinal[sec.ID] = *sec.Ordinal
		}
	}
	section := map[int64]int64{}
	for _, e := range response.InSection {
		section[e.From] = e.To
	}
	for _, q := range response.Items {
		to, ok := section[q.ID]
		if !ok || q.Start == nil || q.End == nil || *q.Start != span.Start || *q.End != span.End || q.Link == "" {
			continue
		}
		if at, ok := ordinal[to]; !ok || at != span.Section {
			continue
		}
		if c := q.Confidence; c != nil && (*c < 0 || *c > 1) {
			return q.Link, nil, nil
		}
		return q.Link, q.Confidence, nil
	}
	return "", nil, status.Error(codes.NotFound, "the current load holds no such quote of the fact")
}
```

**逐行看两处直读 HelixDB 的经典套路：**
- **`tokenLoad != "" && tokenLoad != load.ID`**：翻页令牌格式是 `<loadID>:<offset>`；如果用户翻到第 3 页时后台刚好切到了新 Load，立刻报 `FailedPrecondition` 提示重新拉第一页，绝不把两个 Load 的数据拼在一起！
- **`range(offset, offset + reviewPage + 1)` 哨兵多查 1 条**：不用单独 `COUNT(*)` 就能精确知道有没有下一页。
- **懒加载 `oneValued`**：只有当前页真的出现 `reason == "conflict"` 才去 MySQL 读 `ontology.toml`，避免每页平白多一次数据库查询。

## 9.4 前端如何直接复用对接这些后端能力（第 12 章自动复制）

本指南不要求你手写前端 React/TypeScript 代码，第 12 章运行 `steps.py support 12 "$LEARN"` 会直接把完整 `src/` 复制过来即可开箱运行。作为后端工程师，只需清楚前端在四个区域如何与本章后端接口协同：

1. **图探索器（`src/web/areas/explore/`）**：
   - 节点显示名按 `naming.ts` 4 级优先级计算（`names` 首非空属性 → `key` 拼接 → `name` → `#id`），并用 `isFoundryStamp` 隐藏 `foundry_*`/`<prop>__nn`/`entity_key`。
   - **超级节点保护**：用 `count(limit(out(node), 1001))` 探测邻接表（6.7 万边超级节点仅 ~20ms，而 `in_e` 需 ~1s），超 1000 度停止自动展开；初始化按本体边数最多的前 3 个 Hub 类型采样最多 320 节点。
2. **有界表格 `Records`（`src/web/areas/records/`）**：位图计数 + `range(offset, offset+51)`（最大偏移 10,000）+ `<prop>__nn` 折叠检索。
3. **文档溯源高亮（`src/web/areas/documents/`）**：用 `utf16At()` 把 Rust UTF-8 字节偏移转为 JS UTF-16 下标，还原第 4 章 `BlankMDX` 抹空的 MDX 代码，再通过 `rehypeMarks` 在 HAST 纯文本叶子节点级包裹 `<mark>`，绝不破坏 Markdown 加粗/链接排版。
4. **审核队列与证明树（`src/shared/foundry-read.ts`、`src/web/areas/reviews/`）**：前端对 `explain` 证明树跑防环校验，并按每决策解锁事实数（ROI）排序 + 每 9 张插 1 张随机分层抽样卡（第 11 章）。

## 9.5 接入第 2 章骨架：在 `cmd/foundry` 内起跑真实 `foundry-read` 与 `api.Service` 审核查询

现在我们把本章手写的 `services/foundry-read`（含每工作区 4 并发隔离 `workspaceLimit`）与 `api.Service`（含 `ListFoundryReviews` 的防跨 Load 翻页令牌与 `FoundryReviewEntity` 组装）真正装配进你的 `cmd/foundry`！
- `POST /v1/explore/read?workspace=ws_a&delay_ms=400`：走真实 gRPC 调进程内启动的 `foundryread.Service`，验证每工作区超过 `MaxReadsPerWorkspace`（4 并发）立即返回 `429 ResourceExhausted`，而另一工作区 `ws_b` 丝毫不受影响！
- `GET /v1/explore/reviews?page_token=...`：走真实 `api.Service.ListFoundryReviews`，从图读源返回带实体挂载与 `settle` 判定的审核卡片，并验证传入旧 Load 的 `page_token`（如 `load-old:50`）立即被 `412 FailedPrecondition` 拒之门外！

### 1. 追加 import 与路由注册

在 `backend/cmd/foundry/main.go` 的 `// +guide:imports` 前追加包依赖：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:imports -->

```go
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/helixdb/helix-foundry/backend/api"
	"github.com/helixdb/helix-foundry/backend/config"
	foundryv1 "github.com/helixdb/helix-foundry/backend/pb/gen/go/helix/foundry/v1"
	foundryreadv1 "github.com/helixdb/helix-foundry/backend/pb/gen/go/helix/foundryread/v1"
	"github.com/helixdb/helix-foundry/backend/ports"
	foundryread "github.com/helixdb/helix-foundry/backend/services/foundry-read"
```

在 `// +guide:routes` 前挂载本章服务与路由：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:routes -->

```go
	registerCh09Explore(ctx, apiMux, logger, p)
```

### 2. 追加处理器与进程内 `foundry-read` / `api.Service` 装配

在 `// +guide:handlers` 前追加 `registerCh09Explore`：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:handlers -->

```go
type labReadAgentServer struct {
	agentv1.UnimplementedAgentServer
	delay atomic.Int64
}

func (s *labReadAgentServer) GetInfo(context.Context, *agentv1.GetInfoRequest) (*agentv1.GetInfoResponse, error) {
	return &agentv1.GetInfoResponse{ContractVersion: ontologyagent.ContractVersion}, nil
}

func (s *labReadAgentServer) Read(ctx context.Context, _ *agentv1.ReadRequest) (*agentv1.ReadResponse, error) {
	if ms := s.delay.Load(); ms > 0 {
		select {
		case <-time.After(time.Duration(ms) * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &agentv1.ReadResponse{
		ResultJson: `{"as_of":"2026-10-20","results":[{"ok":{"kind":"query"}}],"stats":{"instances":1,"wall_ms":1}}`,
	}, nil
}

type labExploreStore struct {
	store.Store
	currentLoad string
}

func (s *labExploreStore) GetFoundryOntology(_ context.Context, workspaceID, id string) (*model.FoundryOntology, error) {
	loadID := s.currentLoad
	return &model.FoundryOntology{
		ID: id, WorkspaceID: workspaceID, ProjectID: "proj_demo", TenantID: "tenant_" + workspaceID,
		CurrentLoadID: &loadID,
	}, nil
}

func (s *labExploreStore) GetFoundryLoad(_ context.Context, ontologyID, id string) (*model.FoundryLoad, error) {
	return &model.FoundryLoad{
		ID: id, OntologyID: ontologyID, VersionID: "ver_1", Status: model.FoundryLoadReady,
	}, nil
}

type labExploreDBs struct{ endpoint string }

func (d labExploreDBs) Get(_ context.Context, tenantID string) (ports.Database, error) {
	ws := strings.TrimPrefix(tenantID, "tenant_")
	return ports.Database{TenantID: tenantID, WorkspaceID: ws, ProjectID: "proj_demo", Name: "demo"}, nil
}
func (d labExploreDBs) Live(ctx context.Context, tenantID string) (ports.Database, error) {
	return d.Get(ctx, tenantID)
}
func (d labExploreDBs) Endpoint(_ context.Context, _, path string) (string, error) {
	return d.endpoint + path, nil
}

type labGraphReader struct{}

func (labGraphReader) ReadQuery(_ context.Context, _ string, _ []byte) (int, []byte, error) {
	body := `{"items":[{"$id":101,"review_key":"r-resolve","reason":"unresolved","type":"Customer","doc_id":"doc-a","norm_name":"globexx","candidates":["cus_1","cus_2"],"quote":"Globexx","section":1,"start":4,"end":11,"confidence":0.42}],"review_concerns":[{"$from":101,"$to":201}],"concerned":[{"$id":201,"$label":"Customer","entity_key":"cus_1","name":"Globex Corp"}]}`
	return http.StatusOK, []byte(body), nil
}

func freeLoopbackAddr() string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(os.Stderr, "alloc loopback port:", err)
		os.Exit(1)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func registerCh09Explore(ctx context.Context, mux *http.ServeMux, logger *slog.Logger, p *probes) {
	agentLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(os.Stderr, "ch09 read agent listen:", err)
		os.Exit(1)
	}
	readAgent := &labReadAgentServer{}
	agentGRPC := grpc.NewServer()
	agentv1.RegisterAgentServer(agentGRPC, readAgent)
	go func() { _ = agentGRPC.Serve(agentLn) }()

	readGRPCAddr := freeLoopbackAddr()
	readHTTPAddr := freeLoopbackAddr()
	cfg := &config.Config{}
	cfg.Host.Local = true
	cfg.Billing.Plans = []config.PlanConfig{{Code: "free"}}
	cfg.Foundry.Read.AgentAddr = agentLn.Addr().String()
	cfg.Foundry.Read.GRPC.Listen = readGRPCAddr
	cfg.Foundry.Read.HTTP.Listen = readHTTPAddr

	memStore := &labExploreStore{currentLoad: "load-1"}
	memDBs := labExploreDBs{endpoint: "http://127.0.0.1:6969"}
	readSvc, err := foundryread.New(foundryread.Deps{
		Cfg: cfg, Logger: logger, Health: p, DB: memStore, Databases: memDBs,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "ch09 foundry-read new:", err)
		os.Exit(1)
	}
	go func() { _ = readSvc.Start(ctx) }()

	readConn, err := grpc.NewClient(readGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintln(os.Stderr, "ch09 dial foundry-read:", err)
		os.Exit(1)
	}
	readClient := foundryreadv1.NewFoundryReadClient(readConn)

	apiSvc, err := api.New(api.Deps{
		Cfg: cfg, Logger: logger, DB: memStore, Databases: memDBs, Graph: labGraphReader{},
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "ch09 api.New:", err)
		os.Exit(1)
	}

	mux.HandleFunc("POST /v1/explore/read", func(w http.ResponseWriter, r *http.Request) {
		ws := r.URL.Query().Get("workspace")
		if ws == "" {
			ws = "ws_a"
		}
		if d := r.URL.Query().Get("delay_ms"); d != "" {
			if ms, err := strconv.ParseInt(d, 10, 64); err == nil {
				readAgent.delay.Store(ms)
			}
		}
		resp, err := readClient.Read(r.Context(), &foundryreadv1.ReadRequest{
			WorkspaceId:     ws,
			OntologyId:      "ont_1",
			LoadId:          "load-1",
			OntologyVersion: "1",
			OntologyToml:    "[ontology]\nname = \"demo\"\n",
			ReadsJson:       `[{"query":{"start":{"type":"Customer"}}}]`,
		})
		if err != nil {
			code := http.StatusInternalServerError
			switch status.Code(err) {
			case codes.ResourceExhausted:
				code = http.StatusTooManyRequests
			case codes.InvalidArgument:
				code = http.StatusBadRequest
			}
			writeJSON(w, code, map[string]any{"workspace": ws, "grpc_code": status.Code(err).String(), "error": status.Convert(err).Message()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"workspace": ws, "result": json.RawMessage(resp.GetResultJson())})
	})

	mux.HandleFunc("GET /v1/explore/reviews", func(w http.ResponseWriter, r *http.Request) {
		actor := ports.Actor{
			Source:      ports.SourceUser,
			UserID:      "usr_demo",
			WorkspaceID: "ws_a",
			QueryRead:   ports.AllProjects(),
		}
		out, err := apiSvc.ListFoundryReviews(ports.WithActor(r.Context(), actor), &foundryv1.ListFoundryReviewsRequest{
			WorkspaceId: "ws_a",
			OntologyId:  "ont_1",
			PageToken:   r.URL.Query().Get("page_token"),
		})
		if err != nil {
			code := http.StatusInternalServerError
			switch status.Code(err) {
			case codes.FailedPrecondition:
				code = http.StatusPreconditionFailed
			case codes.InvalidArgument:
				code = http.StatusBadRequest
			}
			writeJSON(w, code, map[string]any{"grpc_code": status.Code(err).String(), "error": status.Convert(err).Message()})
			return
		}
		writeJSON(w, http.StatusOK, out)
	})
}
```

## 9.6 本章验收（完全脱离原项目，在你的 `$LEARN` 中实跑验证）

### 第一步：启动你自己的 `cmd/foundry`

```bash
cd "$LEARN/backend"
go run ./cmd/foundry -listen 127.0.0.1:18081 -health-listen 127.0.0.1:18083
```

### 第二步：另开终端，逐项验证本章 2 个核心工程问题

1. **验证 `foundry-read` 单工作区并发上限（4 并发隔离：第 5 个起打满 `429 ResourceExhausted`，另一工作区 `ws_b` 秒回 `200`！）**

```bash
# 对 ws_a 同时发起 6 个各耗时 500ms 的 Read 请求 + 对 ws_b 发起 1 个并发请求
for i in $(seq 1 6); do
  curl -s -o /dev/null -w "ws_a#$i -> HTTP %{http_code}\n" -X POST 'http://127.0.0.1:18081/v1/explore/read?workspace=ws_a&delay_ms=500' &
done
sleep 0.1
curl -s -o /dev/null -w "ws_b#1 -> HTTP %{http_code}\n" -X POST 'http://127.0.0.1:18081/v1/explore/read?workspace=ws_b&delay_ms=500' &
wait
```

预期输出：
- `ws_a` 的 6 个并发请求中，恰好 **4 个返回 `HTTP 200`**，超出并发配额的 **2 个立刻返回 `HTTP 429`（`ResourceExhausted`）**；
- 与此同时，另一个工作区 **`ws_b#1` 稳稳返回 `HTTP 200`**，彻底证明租户间读并发完全隔离！

2. **验证 `api.Service.ListFoundryReviews`：实体挂载、处置判定与跨 Load 翻页令牌拦截**

```bash
# 2a) 拉取当前 Load（load-1）审核队列：应返回 r-resolve 及其关联实体 Globex Corp！
curl -sf 'http://127.0.0.1:18081/v1/explore/reviews'
echo

# 2b) 模拟后台切 Load 后前端拿着旧令牌 load-old:50 翻页：应立刻返回 HTTP 412 (FailedPrecondition)！
curl -s -w '\nHTTP %{http_code}\n' 'http://127.0.0.1:18081/v1/explore/reviews?page_token=load-old:50'
```

### 第三步：运行本章包内单元测试 +（可选）与原仓库对齐检查

停掉 `cmd/foundry` 后执行：

```bash
cd "$LEARN/backend"
go build ./...
go test -v ./services/foundry-read/...
go test -v ./api -run 'TestListFoundryReviews|TestFoundryFactQuote|TestSettleFoundryReviewLabel'
# 可选：核对与上游代码一致
python3 "$UPSTREAM/guide/tools/steps.py" check 09 "$LEARN"
```

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| `ws_a` 10 个请求全部返回 200 未触发 429 | `foundry-read` 漏调 `r.limit.acquire(req.GetWorkspaceId())` 或 `MaxReadsPerWorkspace` 配额过大 | 检查 `services/foundry-read/read.go` 的 `acquire` 与 `defer release()` |
| 传入 `page_token=load-old:50` 仍返回 200 | `ListFoundryReviews` 未比对 `tokenLoad != load.ID` | 检查 `api/reviews.go` 中令牌解析段 |
| `go test ./api` 报 `no tests to run` | `SettleFoundryReviewLabel` 测试函数名拼写差异 | 直接运行 `go test -v ./api -run 'TestListFoundryReviews|TestFoundryFactQuote'` |

**新的症状出现了**：现在内部探索和审核都打通了，但业务系统、外部 AI Agent（Claude Code / Cursor / 自研 Bot）和对外看板需要稳定召回图谱里的知识——怎么跑多步 `Ask` 并防运行期间权限被撤回？HTTP Ask 怎么做到 25 秒长轮询 `200`/`202` + 断网重传不重复扣费？本地端口怎么防 DNS Rebinding？对外公开看板怎么彻底脱敏内部 ID 和过滤条件？第 10 章，我们打通**业务层召回与外部集成**！
