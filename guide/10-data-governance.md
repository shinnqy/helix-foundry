# 第 10 章：数据治理闭环、审核回写与决定复用

**上一章留下的问题**：第 9 章让我们能在图里查到客户和它的来源证据，但真实文档抽取永远充满不确定性——比如合同里只写了简称“Brightmoor”而图里有两个相似客户候选、或者两份合同对 `notice_days` 给出了冲突值、再或者某条低置信度关系被引擎暂扣等待人工放行。要把这些歧义变成高质量知识图谱，必须解决三个硬核治理问题：
1. **审核队列翻页不能串版**：管理员翻到第 2 页时后台刚好切到了新 `load`，不能把两份图的审核卡片拼在一起；
2. **绝不信任前端提交的审核上下文**：前端只需提交“审核项 ID + 人工选择”，服务端必须亲自回图库核实该审核项的原类型、原文片段、候选目标实体是否真的存在于当前 load；
3. **决定必须能跨越重试和下次加载复用，且版本演进后自动淘汰过期决定**：同一份合同重试抽取时，人工已确认过的实体消歧必须自动带入；一旦新版本删掉了某个实体或属性，对应的老决定必须被安全滤除，绝不能把引擎搞崩！

## 由外往里改：本章在全局中的位置

```text
1. 拉取待审队列: GET /ontologies/{id}/reviews?page_token=<load>:<offset>
                  └─► api.Service.ListFoundryReviews ─► 直读 HelixDB（FoundryReview + FOUNDRY_CONCERNS）

2. 提交人工裁决: POST /ontologies/{id}/reviews/{reviewId}:settle
                  └─► api.Service.SettleFoundryReview
                        ├─► 回查 HelixDB 核实权威审核项 + 核实目标实体存在 + 校验属性值类型
                        └─► 落库 MySQL(foundry_review_decisions) + 排入增量重送图任务（resend）

3. 下次抽取复用: foundry-graph-worker ─► runner.decisions()
                                           ├─► 分页读取本 load 决定 + Extractable() 滤除过期决定
                                           ├─► 毫秒截断 DecidedAt + 跨文档收敛最早 AliasDecision
                                           └─► 随 ExtractRequest 一并交给外部引擎！
```

## 本章任务卡

| 维度 | 说明 |
| --- | --- |
| **要解决什么** | 建立“防串版拉取队列 → 服务端权威核实回写裁决 → 下次抽取自动复用且自动淘汰失效决定”的完整人工在环数据治理闭环 |
| **要实现什么** | 动手实现 2 个函数：`api.Service.ListFoundryReviews`（固定提交）、`api.Service.SettleFoundryReview`（固定提交）；跟读 1 个核心函数：`foundry-graph-worker.runner.decisions`（固定提交） |
| **要调用什么** | HelixDB 直读查询（`Graph.ReadQuery`）、`FoundryOneValuedLink` / `FoundryDecisionTypes`（本体模式校验）、MySQL `SettleFoundry*` / `ListFoundryLoadDecisions` |
| **为什么这样做** | ① 翻页令牌内置 `<loadId>:<offset>`，切图瞬间以 `FailedPrecondition` 提醒重拉；② 服务端在落库前校验目标实体存在性与属性类型合法性，否则只要存进一条非法决定，今后每次加载的 `Extract` 都会全盘失败；③ `decisions` 统一截断时间戳到毫秒并收敛最早别名，保证跨重试与跨文档的确定性 |

在同一个学习目录执行准备命令，查看本章需要动手填写的位置：

```bash
step support 10 "$LEARN"
step files 10
```

## 10.1 从审核队列拿到一条可核实的问题：`ListFoundryReviews`

打开 `backend/api/reviews.go`，顺着 `ListFoundryReviews` 看后端如何直接向 HelixDB 拼出一次多子查询：既查出本页的 `FoundryReview` 节点，又沿着 `FOUNDRY_CONCERNS` 出边一次性带回每张审核卡片关联的真实业务实体。

<details>
<summary>api/reviews.go · (s *Service) ListFoundryReviews（动手实现，固定提交）</summary>

<!-- implement: backend/api/reviews.go -->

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

</details>

**逐行看 `ListFoundryReviews`（四个细腻的工程细节）：**
1. **防串版翻页令牌 `<loadId>:<offset>` + 严格格式校验**：不仅拦截 `tokenLoad != load.ID`（切 Load 立刻报 `FailedPrecondition`），还用 `strconv.Itoa(offset) != at` 拒绝 `"load-1:050"` 这类手改过的伪造令牌。
2. **哨兵多查 1 条（`end := offset + reviewPage + 1`）**：不用再发一次 `COUNT` 查询就能精确判断有没有下一页。
3. **只挂载真正的业务实体（`!strings.HasPrefix(e.Label, "Foundry") && (e.EntityKey != "") != (e.NormName != "")`）**：过滤掉 `FoundryDocument` 等内部辅助节点和缺身份的脏节点，避免把内部元节点混进前端审核卡片。
4. **懒加载 `oneValued`**：只有当前页真的出现 `reason == "conflict"` 时才去 MySQL 读一遍 `ontology.toml` 判断该关系边是不是单值边，避免平时白查数据库！

> **对照阅读 `api/review_labels.go` 的 `foundryFactQuote`**：例如 Brightmoor 合同第 1 页同时出现了“书面通知至少 30 天”和“账单逾期 30 天”两条 30 天条款——单看数值根本分不清审核员选的是哪一条，必须把文档 ID、段落序号、`[start, end)` 原文区间和事实键合在一起向图库核验！

## 10.2 从一次人工选择到可重放的决定：`SettleFoundryReview`

审核员在界面点击确认后，`SettleFoundryReview` 接手。它绝不盲信前端传来的任何元数据，而是先按 `review_key` 从当前 load 的图里把权威审核项读出来，按三大裁决分支（暂扣声明 `low_confidence/unverified/conflict`、名称消歧 `unresolved/ambiguous/...`、属性冲突 `prop_conflict`）分别核对类型与目标实体，再持久化并排入增量重送任务（`resend`）。

在 `backend/api/review_decisions.go` 实现 `SettleFoundryReview`：

<details>
<summary>api/review_decisions.go · (s *Service) SettleFoundryReview（动手实现，固定提交）</summary>

<!-- implement: backend/api/review_decisions.go -->

```go
func (s *Service) SettleFoundryReview(ctx context.Context, req *foundryv1.SettleFoundryReviewRequest) (*foundryv1.FoundryReviewDecisionResponse, error) {
	o, err := s.liveFoundryOntology(ctx, req.GetWorkspaceId(), req.GetOntologyId())
	if err != nil {
		return nil, err
	}
	if req.GetReviewId() == "" || req.GetDecision() == nil {
		return nil, status.Error(codes.InvalidArgument, "review_id and decision are required")
	}
	drawn, err := foundrymodel.ParseFoundryReviewDrawn(req.GetDrawn())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if actor(ctx).UserID == "" {
		return nil, status.Error(codes.Unauthenticated, "a user is required to settle a review")
	}
	if o.CurrentLoadID == nil {
		return nil, status.Error(codes.FailedPrecondition, "load the ontology before settling a review")
	}
	load, err := s.deps.DB.GetFoundryLoad(ctx, o.ID, *o.CurrentLoadID)
	if errors.Is(err, foundrystore.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "load not found")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get load: %v", err)
	}
	if !load.Status.Servable() {
		return nil, status.Error(codes.FailedPrecondition, "the load is not ready")
	}
	rows, err := s.foundryDecisionRead(ctx, o, load.ID, map[string]string{"$label": "FoundryReview", "review_key": req.GetReviewId()}, []string{"reason", "type", "doc_id", "norm_name", "entity_key", "prop", "values", "claim_key", "section", "start", "end", "suggested_link", "statement", "confidence"})
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 {
		return nil, status.Error(codes.NotFound, "review not found in the current load")
	}
	review := rows[0]
	text := func(key string) string { var s string; _ = json.Unmarshal(review[key], &s); return s }
	d := &foundrymodel.FoundryReviewDecision{ID: id.New(), OntologyID: o.ID, Type: text("type"), DecidedByUserID: actor(ctx).UserID, Drawn: drawn}
	// A held claim names no type: the engine reads what it states from its
	// document. A claim held as conflicting with what a link that holds one
	// value holds is one from contract 4.14.0, where the approval decides
	// the link; on another link it is a property that differs from the
	// fact's, which no approval changes, and it isn't settled.
	switch reason := text("reason"); reason {
	case "low_confidence", "unverified", "conflict":
		if reason == "conflict" {
			ontologyTOML, err := s.loadOntologyTOML(ctx, o.ID, load.VersionID)
			if err != nil {
				return nil, err
			}
			one, err := foundrymodel.FoundryOneValuedLink(ontologyTOML, text("suggested_link"))
			if err != nil {
				return nil, status.Error(codes.Internal, "read load schema")
			}
			if !one {
				return nil, status.Error(codes.FailedPrecondition, "this claim conflicts with a property of a fact the graph holds; only a conflict on a link that holds one value can be approved")
			}
		}
		if err := settleHeldClaim(req, d, review); err != nil {
			return nil, err
		}
		if d.Kind == foundrymodel.FoundryReviewReject {
			if err := s.deps.DB.SettleFoundryReject(ctx, o.WorkspaceID, load.ID, d); err != nil {
				return nil, settleFoundryReviewError(err)
			}
		} else {
			userID := actor(ctx).UserID
			resend := &foundrymodel.FoundryGraphJob{ID: id.New(), RequestedByUserID: &userID}
			if _, err := s.deps.DB.SettleFoundryReleases(ctx, o.WorkspaceID, load.ID, []*foundrymodel.FoundryReviewDecision{d}, resend); err != nil {
				return nil, settleFoundryReviewError(err)
			}
		}
		if drawn != nil && *drawn == foundrymodel.FoundryDrawnRandom {
			if err := s.labelDrawnClaim(ctx, o, load.ID, d, review); err != nil {
				return nil, err
			}
		}
		return &foundryv1.FoundryReviewDecisionResponse{Decision: foundryReviewDecisionProto(d)}, nil
	}
	if d.Type == "" {
		return nil, status.Error(codes.FailedPrecondition, "this review is missing its identity; start a new load before settling it")
	}
	ontologyTOML, err := s.loadOntologyTOML(ctx, o.ID, load.VersionID)
	if err != nil {
		return nil, err
	}
	types, err := foundrymodel.FoundryDecisionTypes(ontologyTOML)
	if err != nil {
		return nil, status.Error(codes.Internal, "read load schema")
	}
	ty, ok := types[d.Type]
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "the review type is not in the loaded version")
	}
	switch text("reason") {
	// A name the load matched to no one row, or linked on less than a person's
	// word: by the model, by its legal form, by part of a row's name, or by an
	// identifier that is the name the text calls it by.
	case "unresolved", "ambiguous", "collision", "identifier_conflict", "adjudicated", "legal_form", "part_name", "own_name":
		choice := req.GetDecision().GetResolve()
		if choice == nil {
			return nil, status.Error(codes.InvalidArgument, "this review requires a resolve decision")
		}
		doc, name := text("doc_id"), text("norm_name")
		d.Kind = foundrymodel.FoundryReviewResolve
		d.DocID = &doc
		d.NormName = &name
		switch target := choice.GetTarget().(type) {
		case *foundryv1.FoundryResolveChoice_EntityKey:
			if target.EntityKey == "" {
				return nil, status.Error(codes.InvalidArgument, "entity_key must not be empty")
			}
			d.EntityKey = &target.EntityKey
		case *foundryv1.FoundryResolveChoice_NotInData:
			if !target.NotInData {
				return nil, status.Error(codes.InvalidArgument, "not_in_data must be true")
			}
		default:
			return nil, status.Error(codes.InvalidArgument, "choose an entity or not_in_data")
		}
	case "prop_conflict":
		choice := req.GetDecision().GetProp()
		if choice.GetValue() == nil {
			return nil, status.Error(codes.InvalidArgument, "this review requires a prop decision")
		}
		entity, prop := text("entity_key"), text("prop")
		d.Kind = foundrymodel.FoundryReviewProp
		d.EntityKey = &entity
		d.Prop = &prop
		// The engine's PropQuote records, each naming the document it quotes:
		// what the value chosen came from, so a grantee covers it only by
		// covering them. Unreadable quotes record none, and leave the decision
		// covered by no one.
		var quotes []struct {
			DocID string `json:"doc_id"`
		}
		_ = json.Unmarshal([]byte(text("values")), &quotes)
		for _, q := range quotes {
			if q.DocID != "" && !slices.Contains(d.DocumentIDs, q.DocID) {
				d.DocumentIDs = append(d.DocumentIDs, q.DocID)
			}
		}
		propType, ok := ty.Props[prop]
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "the property is not in the loaded version")
		}
		// Stored as the engine reads it back, and refused when the engine
		// would refuse it: one such decision fails every later load's Extract.
		// An integer is written from its int64, so it keeps every digit.
		var (
			raw []byte
			err error
		)
		switch v := choice.GetValue().(type) {
		case *foundryv1.FoundryPropValue_Null:
			raw = []byte("null")
		case *foundryv1.FoundryPropValue_Text:
			raw, err = json.Marshal(v.Text)
		case *foundryv1.FoundryPropValue_Integer:
			raw = strconv.AppendInt(nil, v.Integer, 10)
		case *foundryv1.FoundryPropValue_Number:
			raw, err = json.Marshal(v.Number)
		case *foundryv1.FoundryPropValue_Boolean:
			raw = strconv.AppendBool(nil, v.Boolean)
		}
		if err == nil {
			d.Value, err = propType.DecisionValue(raw)
		}
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "the chosen value does not match the property's type")
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "this review kind cannot be settled")
	}
	if err := d.Validate(); err != nil {
		return nil, status.Error(codes.FailedPrecondition, "the review is missing its decision identity")
	}
	if d.EntityKey != nil {
		// Keyed and named types use different graph identities.
		prop := "entity_key"
		if len(ty.Key) == 0 {
			prop = "norm_name"
		}
		entities, err := s.foundryDecisionRead(ctx, o, load.ID, map[string]string{"$label": d.Type, prop: *d.EntityKey}, []string{prop})
		if err != nil {
			return nil, err
		}
		if len(entities) != 1 {
			return nil, status.Error(codes.InvalidArgument, "the chosen entity is not in this load")
		}
	}
	userID := actor(ctx).UserID
	resend := &foundrymodel.FoundryGraphJob{ID: id.New(), RequestedByUserID: &userID}
	if d.Kind == foundrymodel.FoundryReviewProp {
		if _, err := s.deps.DB.SettleFoundryValue(ctx, o.WorkspaceID, load.ID, d, resend); err != nil {
			return nil, settleFoundryReviewError(err)
		}
		return &foundryv1.FoundryReviewDecisionResponse{Decision: foundryReviewDecisionProto(d)}, nil
	}
	// A name the load already links, by a rung a person can overturn, isn't
	// settled in place: the engine says bound. Its decision is saved for the
	// next load, which reads the document again with it; a load made current
	// since the review was read gets it as one saved before it became current.
	if !ontologyagent.AsksAboutName(text("reason")) {
		if _, err := s.deps.DB.SettleFoundryBoundResolve(ctx, o.WorkspaceID, load.ID, d, resend); err != nil {
			return nil, settleFoundryReviewError(err)
		}
		return &foundryv1.FoundryReviewDecisionResponse{Decision: foundryReviewDecisionProto(d)}, nil
	}
	var asking []string
	if d.EntityKey != nil {
		if asking, err = s.documentsAsking(ctx, o, load.ID, d.Type, *d.NormName); err != nil {
			return nil, err
		}
	}
	if _, err := s.deps.DB.SettleFoundryResolve(ctx, o.WorkspaceID, load.ID, d, asking, resend); err != nil {
		return nil, settleFoundryReviewError(err)
	}
	return &foundryv1.FoundryReviewDecisionResponse{Decision: foundryReviewDecisionProto(d)}, nil
}
```

</details>

**逐行看 `SettleFoundryReview`（三个极关键的数据正确性护栏）：**
1. **`prop_conflict` 必须记录来源文档列表 `d.DocumentIDs`**：这样在第 9 章、第 11 章面向受限成员查询时，如果某个属性冲突决策来自一份“该成员无权查看的机密合同”，系统才能通过 `DocumentIDs` 精准扣留该属性，绝不走漏机密！
2. **严格按本体类型校验 `propType.DecisionValue(raw)` 且整数用 `strconv.AppendInt`**：只要有一条类型不对的决定写进 MySQL，今后每次全量加载的 `Extract` 都会被引擎直接拒绝；整数直接按 int64 格式化，绝不经 `float64` 丢精度。
3. **落库前亲自去图里确认目标实体存在（`len(entities) != 1` 即拒绝）**：区分有主键类型（按 `entity_key` 查）和按名称类型（按 `norm_name` 查）；此外，一旦消歧确认了某个简称指向某实体，还会通过 `s.documentsAsking` 一并通知同 load 里所有提到同一个简称的其他文档一起生效！

## 10.3 决定如何跨越重试与下次抽取自动复用：`runner.decisions`

随后跟读 `workers/foundry-graph-worker/decisions.go` 中的 `runner.decisions`：当 `graph-worker` 再次对该文档集跑 `Extract` 时，它会按本次本体模式过滤出仍然有效的历史决定，连同跨文档收敛出的最早别名（`AliasDecision`）一起喂给抽取引擎——已经人工确认过的客户，绝不会因为任务重试或下次同步又跑出来弹窗问一遍！

<details>
<summary>workers/foundry-graph-worker/decisions.go · (r *runner) decisions（跟读已有函数，固定提交）</summary>

<!-- implement: backend/workers/foundry-graph-worker/decisions.go -->

```go
func (r *runner) decisions(ctx context.Context, job *model.FoundryGraphJob, ontologyTOML string, docs []ontologyagent.ExtractDocument,
	a *attempt) ([]ontologyagent.ExtractDecision, error) {
	types, err := model.FoundryDecisionTypes(ontologyTOML)
	if err != nil {
		return nil, permanent("the version has invalid ontology TOML", err)
	}
	ids := make([]string, 0, len(docs))
	sent := map[string]bool{}
	for _, d := range docs {
		ids = append(ids, d.DocID)
		sent[d.DocID] = true
	}
	var out []ontologyagent.ExtractDecision
	// kinds counts the decisions listed so far of each kind.
	kinds := map[model.FoundryReviewDecisionKind]int{}
	add := func(d ontologyagent.ExtractDecision) error {
		out = append(out, d)
		if kinds[d.Kind]++; kinds[d.Kind] > maxKindDecisions {
			return tooLarge(fmt.Sprintf("this extract needs more than %d review decisions of one kind; reduce its documents or decisions", maxKindDecisions), nil)
		}
		if len(out) > maxExtractDecisions {
			return tooLarge(fmt.Sprintf("this extract needs more than %d review decisions; reduce its documents or decisions", maxExtractDecisions), nil)
		}
		return nil
	}
	// claims are the releases and withdraws listed so far, by id.
	claims := map[string]bool{}
	after, stale := "", 0
	for {
		page, err := r.db.ListFoundryLoadDecisions(ctx, job.LoadID, after, ids, 1000)
		if err != nil {
			return nil, retry("could not read review decisions; Helix will retry", err)
		}
		for _, d := range page {
			if !d.Extractable(types) {
				stale++
				continue
			}
			// decided_at is NOT NULL: a zero time is a broken row, not a time to send.
			if d.DecidedAt.IsZero() {
				return nil, permanent(fmt.Sprintf("review decision %s has no decision time", d.ID), nil)
			}
			decision := ontologyagent.ExtractDecision{Kind: d.Kind, Type: d.Type, EntityKey: d.EntityKey, DecisionID: d.ID, DecidedAt: d.DecidedAt.UTC()}
			switch d.Kind {
			case model.FoundryReviewResolve:
				if !sent[*d.DocID] {
					continue
				}
				decision.DocID, decision.NormName = *d.DocID, *d.NormName
			case model.FoundryReviewProp:
				decision.Prop, decision.Value = *d.Prop, d.Value
			case model.FoundryReviewReject:
				// No load's list holds one: it is a person's word to the
				// site, and the engine knows no such decision.
				continue
			case model.FoundryReviewRelease, model.FoundryReviewWithdraw:
				// A withdraw is the release as it was sent (contract 4.16.0),
				// time included: the engine takes back what that decision
				// wrote. One id is one decision, and the engine refuses a
				// request naming one as both; the list holds one row an id.
				if !sent[*d.DocID] {
					continue
				}
				if claims[d.ID] {
					return nil, permanent(fmt.Sprintf("review decision %s is listed twice", d.ID), nil)
				}
				claims[d.ID] = true
				decision.DocID, decision.ClaimKey, decision.StatementHash = *d.DocID, *d.ClaimKey, *d.StatementHash
				decision.Section, decision.Start, decision.End = d.ClaimSpan.Section, d.ClaimSpan.Start, d.ClaimSpan.End
				// From contract 4.14.0 the last decided of a link's approvals
				// is its decision, on a link that holds one value, and an
				// undated quote's decision takes effect from when it was
				// decided. The engine keeps a written
				// approval's time to the millisecond and ranks the one it
				// writes by the time sent, so sent to the millisecond two
				// approvals rank alike whichever is written first.
				decision.DecidedAt = decision.DecidedAt.Truncate(time.Millisecond)
			}
			if err := add(decision); err != nil {
				return nil, err
			}
		}
		if len(page) < 1000 {
			break
		}
		next := page[len(page)-1].ID
		if next <= after {
			return nil, permanent("review decision paging did not advance", nil)
		}
		after = next
	}
	// The earliest decided of each type, name and entity the documents write.
	earliest := map[[3]string]*model.FoundryReviewDecision{}
	for _, doc := range docs {
		for _, d := range a.aliases[doc.DocID] {
			k := [3]string{d.Type, *d.NormName, *d.EntityKey}
			if e := earliest[k]; e == nil || d.DecidedAt.Before(e.DecidedAt) || d.DecidedAt.Equal(e.DecidedAt) && d.ID < e.ID {
				earliest[k] = d
			}
		}
	}
	aliases := slices.SortedFunc(maps.Values(earliest), func(x, y *model.FoundryReviewDecision) int { return strings.Compare(x.ID, y.ID) })
	for _, d := range aliases {
		if !d.Fits(types) {
			stale++
			continue
		}
		if d.DecidedAt.IsZero() {
			return nil, permanent(fmt.Sprintf("review decision %s has no decision time", d.ID), nil)
		}
		// An alias may take its resolve's id: the engine holds ids apart
		// only among releases and withdraws.
		if err := add(ontologyagent.ExtractDecision{Kind: ontologyagent.AliasDecision, Type: d.Type, NormName: *d.NormName, EntityKey: d.EntityKey,
			DecisionID: d.ID, DecidedAt: d.DecidedAt.UTC()}); err != nil {
			return nil, err
		}
	}
	if stale > 0 {
		log.From(ctx).Info("graph job: left out review decisions the version no longer takes", "job", job.ID, "count", stale)
	}
	if len(aliases) > 0 {
		log.From(ctx).Info("graph job: sends aliases its documents write", "job", job.ID, "load", job.LoadID, "count", len(aliases))
	}
	return out, nil
}
```

</details>

**逐行看 `runner.decisions`：**
- **`!d.Extractable(types)` 优雅跳过过期决定**：当新版本体删掉某个属性或实体类型时，不报错中断加载，只记下 `stale++` 并打日志跳过。
- **`decision.DecidedAt.Truncate(time.Millisecond)`**：引擎落盘存储时间戳精确到毫秒；发送前先截断到毫秒，确保两次顺序不同的批处理对同一毫秒内的批准排序完全一致！
- **跨文档别名取最早决定（`earliest` 按 `DecidedAt`、平手按 `ID`）**：多份文档曾对同一个简称做过消歧时，稳定收敛到唯一一条 `AliasDecision`，输出完全确定可重放。

## 10.4 验收：验证审核回写与决定复用双方向

在学习工程中运行两个方向的闭环测试：`TestListFoundryReviews` / `TestSettleFoundryReview` 验证 API 层直读图、实体核验与决定落库；`TestExtractReviewDecisions*` 验证抽取调用方把有效决定带入、把过期决定安全跳过：

```bash
go -C "$LEARN/backend" test -count=1 ./api -run 'Test(ListFoundryReviews|SettleFoundryReview)$'
go -C "$LEARN/backend" test -count=1 ./workers/foundry-graph-worker -run 'TestExtractReviewDecisions($|LeftOutOnceStale$)'
step check 10 "$LEARN"
```

> **在已有当前可查询 load 的部署上**：调用 `GET …/ontologies/{ontologyId}/reviews` 拿到真实 `reviewKey`，核对 `quote`、`docId` 和 `candidates` 后，按 `settle` 类型提交 `POST …/reviews/{reviewId}:settle`（例如名称消歧请求体为 `{"decision":{"resolve":{"entityKey":"…"}}}`），观察响应里的应用进度并重读队列。想继续追踪同类缺口为何反复出现，可延伸阅读 `workers/foundry-heal-worker`（自愈审计）；自动化工作流的 DAG 拓扑校验独立在 `backend/automation`。

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| `TestListFoundryReviews` 报切 Load 翻页未被拦截 | 漏了 `tokenLoad != "" && tokenLoad != load.ID` 校验 | 检查 `api/reviews.go` 中 `load` 校验 switch |
| `TestSettleFoundryReview` 报属性冲突决策未拦截非法类型 | 未按 `propType.DecisionValue(raw)` 校验或漏了 `strconv.AppendInt` | 检查 `api/review_decisions.go` 的 `prop_conflict` 分支 |
| `TestExtractReviewDecisionsLeftOutOnceStale` 失败 | `decisions()` 漏了 `!d.Extractable(types)` 跳过逻辑 | 检查 `workers/foundry-graph-worker/decisions.go` |

**新的症状出现了**：现在数据已经洗干净、入好图，歧义也能被审核员闭环消化并持续复用。终于到了回到第 1 章开头那个终极问题的时刻——销售直接在 Ask 里问：**“Brightmoor 目前买了多少席位，续约时想减到多少，最迟哪天必须给出书面通知？”** 一次多步图谱问答可能要跑十几秒甚至几十秒，还要流式吐出推理事件、防止中途被管理员撤权后泄露答案、并支持外部 Agent 通过 HTTP Ask 幂等长轮询调用！第 11 章，我们打通**业务层召回、多轮问答与外部集成**！

[上一章 · 图探索后端、实时规则读取与来源证据](09-graph-exploration.md)

[下一章 · 业务层召回、多轮问答与外部集成](11-business-recall.md)
