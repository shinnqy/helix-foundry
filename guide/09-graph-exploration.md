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

## 9.5 本章验收

```bash
cd "$LEARN/backend"
go build ./...
go test ./services/foundry-read/...
go test ./api -run 'TestListFoundryReviews|TestFoundryFactQuote|TestSaveFoundryReviewLabel'
python3 "$UPSTREAM/guide/tools/steps.py" check 09 "$LEARN"
```

所有单测通过且 `steps.py check 09 "$LEARN"` 匹配！

**新的症状出现了**：现在内部探索和审核都打通了，但业务系统、外部 AI Agent（Claude Code / Cursor / 自研 Bot）和对外看板需要稳定召回图谱里的知识——怎么跑多步 `Ask` 并防运行期间权限被撤回？HTTP Ask 怎么做到 25 秒长轮询 `200`/`202` + 断网重传不重复扣费？本地端口怎么防 DNS Rebinding？对外公开看板怎么彻底脱敏内部 ID 和过滤条件？第 10 章，我们打通**业务层召回与外部集成**！
