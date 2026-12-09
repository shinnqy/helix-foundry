# 第 10 章：数据治理闭环、审核回写与决定复用

如果合同写的是一个简称，图中却有两个可能对应的客户，用户需要看到这条判断的原文和候选记录。本章沿一次审核决定，看它如何影响当前加载以及下一次抽取。

在同一个学习目录执行 `step support 10 "$LEARN"`，用 `step files 10` 查看编辑位置。

## 10.1 从审核队列拿到一条可核实的问题

打开 `api/reviews.go`，从 `ListFoundryReviews` 往下读：服务先找到本体当前的 load，再按条件分页读取队列，把 `reviewKey`、文档、原文片段和候选实体交给界面。前端提交的是一个选择；服务端还要从当前 load 再读取审核项，确认这个选择与目前的事实相容。若用户打开页面后已经换过 load，旧页面上的一行可能已失效。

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

对照 `api/review_labels.go` 的 `foundryFactQuote`。例如有人说“通知期 30 天”，同页的逾期条款也写了 30 天。文档、引用位置、对应事实和原文需要合在一起核对，仅凭相同的数值无法判断审核选中了哪一条。

## 10.2 从一次选择到可重放的决定

在 `SettleFoundryReview` 里从 `reviewID` 找原审核项，注意哪些字段来自可信的当前图，哪些是用户的选择。名称消歧可选择目标实体或标为数据中不存在；属性冲突和待批准的声明有各自的决定类型。决定与文档及事实身份一起持久化，有些决定还会排入重新发送任务。返回的 `applied` 说明当前应用进度。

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

随后打开 graph worker 的 `decisions`。下一次处理该文档时，worker 按本次本体和来源整理可复用的决定，丢开已经失效的目标。这样在同一份合同上再做抽取时，已确认的客户不会仅仅因为任务重试而再次等待人工选择。新版已把审核安排在读图之后，`loadId`、实体键和证据范围都可以沿用前一章的理解。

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

## 10.3 验证决定属于哪一份图

```bash
go -C "$LEARN/backend" test -count=1 ./api -run 'Test(ListFoundryReviews|SettleFoundryReview)$'
go -C "$LEARN/backend" test -count=1 ./workers/foundry-graph-worker -run 'TestExtractReviewDecisions($|LeftOutOnceStale$)'
step check 10 "$LEARN"
```

`TestSettleFoundryReview` 构造带来源、候选者和当前 load 的审核项，检查保存的决定记录了文档及作出选择的人。第二组测试换到抽取调用方，分别验证有效的决定被带入、过期的决定被舍弃。这样可以在没有活动图库的学习环境里复验两个方向。

在已有当前 load 的部署上，用 `GET …/ontologies/{ontologyId}/reviews` 取得真实 `reviewKey`。选择前核对 `quote`、`docId` 和 `candidates`；`POST …/reviews/{reviewId}:settle` 的 `decision` 要与该审核项的 `settle` 类型对应。例如排队的是名称消歧，在 UI 选择已有客户时，请求体的形状是 `{"decision":{"resolve":{"entityKey":"…"}}}`。这里应填入这条审核项返回的候选键。重新发送前再看响应里的应用进度，然后重读队列和决定列表。要追踪同类问题为何再次出现，再读 `workers/foundry-heal-worker` 的审计；自动化工作流的 DAG 校验独立放在 `backend/automation`。

[上一章 · 图探索后端、实时规则读取与来源证据](09-graph-exploration.md)

[下一章 · 业务层召回、多轮问答与外部集成](11-business-recall.md)
