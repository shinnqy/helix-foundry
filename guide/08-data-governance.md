# 第 8 章：数据治理闭环（审核回写、自愈审计、自动化 DAG 与细粒度授权）

**上一章留下的问题**：知识图谱已经在 HelixDB 里跑起来了，但要让企业放心长期使用，必须把四个治理闭环焊死：
1. **审核决策原位回写与跨文档别名**：业务同学在审核队列里确认了 `resolve`（消歧）、`prop`（属性冲突选值）、`release`/`withdraw`（放行/撤回暂扣声明），后端怎么把它们校验过滤、毫秒对齐时间戳、推导跨文档 `AliasDecision` 并批量喂给 `GraphWorker` 做 `$0` 原位重放？
2. **自愈审计（Self-Healing Audit）**：夜间审计每页查 1,000 份文档，遇到大文档触发 60 秒截断怎么自适应降页继续？用户忽略某条建议后，什么条件下重新浮现？
3. **受控自动化工作流（`automation` DAG）**：怎么从拓扑上彻底消灭环路和孤立不可达节点？
4. **数据源级细粒度授权（`access.Grants`）**：如何不复制图库，精准算出受限成员能看哪些表/文档、**哪些属性因为来历涉及未授权文档必须扣留（`Withheld`）**，并在异步问答跑完后复验权限是否中途缩水？

**本章的做法**：亲手实现这四条治理防线对应的 **7 个核心后端生产函数**。

```text
先看哪一层要改（第 8 章 7 个手写单元）：
backend/workers/foundry-graph-worker/decisions.go  → (*runner).decisions       分页装载 5 类决策、毫秒截断排序、生成跨文档 Alias
backend/store/model/foundry_heal.go                → (*FoundryHealFinding).Next 聪明忽略状态机（2 倍支持或新拼写重新浮现）
backend/workers/foundry-heal-worker/run.go         → (*runner).audit           自适应页减半（60s 截断折半）+ 写任务礼让中止
backend/automation/spec.go                         → (Spec).topological        Kahn 拓扑排序（精准区分成环 vs 不可达）
backend/access/grants.go                           → (Grants).Covers           判断授权是否完整覆盖整份 Load
                                                   → (Grants).Part             计算部分 Load 可见性 + 属性扣留 Withheld
                                                   → (Part).Holds              运行期撤权复验（防止权限缩小后延迟泄漏）
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 打通“人工纠错 `$0` 跨文档生效 → 夜间自适应自愈审计 → 防环自动化编排 → 细粒度数据源授权与撤权安全”的治理闭环 |
| **要实现什么** | `graphworker-decisions`、`heal-Finding-Next`、`heal-audit`、`automation-topological`、`access-Grants-Covers`、`access-Grants-Part`、`access-Part-Holds`（7 个生产函数） |
| **要调用什么** | `FoundryDecisionTypes`/`Extractable`、`FoundryHealSpellings`、`Agent.Audit`、Kahn 拓扑排序、`Grants`/`Holdings`/`PropRef` |
| **为什么这样做** | 治理不是事后补丁：审核决策绑定版本与文档来源，直接联动 `access.Withheld` 权限裁剪；自愈审计自动适应超大文档且礼让写任务，保证治理绝不拖垮主业务 |

## 8.1 准备本章工作区

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 08 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 08 | grep "^edit"
```

## 8.2 审核队列 5 类决策与跨文档别名：`decisions`（`foundry-graph-worker/decisions.go`）

用户在审核页面提交的 5 类决策（`resolve`、`prop`、`release`、`reject`、`withdraw`）落进 MySQL 后，由 `GraphWorker` 在执行 `Extract` 或 `resend`（`max_usd = 0`）前通过 `(*runner).decisions` 统一组装下发。

在 `backend/workers/foundry-graph-worker/decisions.go` 实现 `decisions`：

<!-- implement: graphworker-decisions -->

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

**逐行看 `decisions()` 的四个工业级细节：**
1. **`!d.Extractable(types)` 静默跳过旧版本不兼容的决策**：防止一次版本变更后残留的脏决策把整个 `Extract` 批次炸毁。
2. **`decision.DecidedAt.Truncate(time.Millisecond)`**：在单值边（`cardinality = "one"`）上引擎按决策时间排序取代冲突边，而图库存储精度为毫秒；提前截断到毫秒保证“无论先写 A 再写 B 还是先写 B 再写 A”，最终胜出结果 100% 确定！
3. **`tooLarge` 错误驱动上层 `sendSplit` 自动折半拆批**：当单批决策超过 `10,000/类` 或 `50,000/总计` 时返回 `tooLarge`，调用方会把文档批次一分为二递归发送，永不撑爆单次 gRPC 消息！
4. **跨文档 `AliasDecision` 取 `(Type, NormName, EntityKey)` 中最早的一次决策**：同一实体别名在多份文档中被人工确认过时，只发最早那一条，且由 `a.aliases[doc.DocID]`（经 `pkg/namewords` 按词匹配过滤）精准定向下发！

## 8.3 自愈审计：聪明忽略状态机与自适应页减半

在 `backend/store/model/foundry_heal.go` 实现 `(*FoundryHealFinding).Next`，在 `backend/workers/foundry-heal-worker/run.go` 实现 `(*runner).audit`：

<!-- implement: heal-Finding-Next -->

```go
func (stored *FoundryHealFinding) Next(seen FoundryHealSeen, loadID, versionID string) *FoundryHealFinding {
	open := &FoundryHealFinding{
		Fingerprint: seen.Fingerprint, Kind: seen.Kind, Status: FoundryHealOpen, LoadID: loadID, BaseVersionID: versionID,
		Finding: seen.Finding, Support: seen.Support, Sources: seen.Sources,
	}
	if stored == nil {
		if !seen.Shown() {
			return nil
		}
		return open
	}
	open.OntologyID = stored.OntologyID
	switch stored.Status {
	case FoundryHealOpen, FoundryHealSuperseded:
		return open
	case FoundryHealDismissed:
		dismissedWith := FoundryHealSpellings(stored.Finding)
		respelled := slices.ContainsFunc(FoundryHealSpellings(seen.Finding), func(s string) bool { return !slices.Contains(dismissedWith, s) })
		if stored.Dismissal == nil || seen.Support >= 2*stored.Dismissal.Support || respelled {
			return open
		}
	}
	kept := *stored
	kept.LoadID, kept.BaseVersionID, kept.Support, kept.Sources = loadID, versionID, seen.Support, seen.Sources
	return &kept
}
```

<!-- implement: heal-audit -->

```go
func (r *runner) audit(ctx context.Context, due model.FoundryHealDue, runID string, started time.Time) (audited, error) {
	var a audited
	infoCtx, cancelInfo := context.WithTimeout(ctx, agentReadyWait)
	info, err := r.agent.Info(infoCtx)
	cancelInfo()
	if err != nil {
		return a, fmt.Errorf("the ontology agent is unavailable: %w", err)
	}
	if info.GetContractVersion() != ontologyagent.ContractVersion {
		return a, fmt.Errorf("the ontology agent speaks contract %s, not %s", info.GetContractVersion(), ontologyagent.ContractVersion)
	}
	load := due.Load
	version, err := r.db.GetOntologyVersion(ctx, due.OntologyID, load.VersionID)
	if err != nil {
		return a, fmt.Errorf("read the load's version: %w", err)
	}
	var def ontologyagent.Definition
	if err := json.Unmarshal(version.Definition, &def); err != nil || version.Format != model.OntologyFormatAgentBundle {
		return a, fmt.Errorf("the load's version is not an ontology agent draft: %v", err)
	}
	// A load's ingest report is its load job's, whose id is the load's.
	var rows *ontologyagent.AuditRows
	switch job, err := r.db.GetFoundryGraphJob(ctx, due.OntologyID, load.ID); {
	case errors.Is(err, store.ErrNotFound):
	case err != nil:
		return a, fmt.Errorf("read the load's job: %w", err)
	default:
		rows = ontologyagent.IngestRowErrors(job.Report)
	}
	t, err := r.open(ctx, due)
	if err != nil {
		return a, fmt.Errorf("reach the ontology's database: %w", err)
	}
	defer t.close()

	request := ontologyagent.AuditRequest{
		Database: t.database, Load: load.ID, OntologyTOML: def.OntologyTOML, OntologyVersion: load.OntologyVersion(),
		MappingsTOML: def.MappingsTOML, Helix: t.helix, Rows: rows,
	}
	for after, size := "", r.pageSize; ; {
		if a.pages > 0 && time.Since(started) >= r.maxRun {
			a.stopped = true
			return a, nil
		}
		ids, err := r.db.ListFoundryHealDocuments(ctx, load.ID, after, size)
		if err != nil {
			return a, err
		}
		if len(ids) == 0 && request.Rows == nil {
			return a, nil
		}
		request.RequestID, request.DocIDs = runID+":"+strconv.Itoa(a.pages), append([]string{}, ids...)
		result, err := r.page(ctx, request)
		a.pages++
		if err != nil {
			return a, err
		}
		switch changed, err := r.db.FoundryHealLoadChanged(ctx, runID, due.OntologyID, load.ID); {
		case err != nil:
			return a, err
		case changed:
			a.stopped = true
			return a, nil
		}
		if len(result.Cut) > 0 {
			pages.WithLabelValues("cut").Inc()
			a.cuts++
			if len(ids) <= 1 {
				a.stopped = true
				return a, nil
			}
			size = max(1, len(ids)/2)
			continue
		}
		pages.WithLabelValues("done").Inc()
		if err := a.sums.Add(result.Findings); err != nil {
			return a, err
		}
		if request.Rows != nil {
			a.rowsMeasured, request.Rows = result.RowsMeasured, nil
		}
		if len(ids) < size {
			return a, nil
		}
		after, size = ids[len(ids)-1], min(r.pageSize, 2*size)
	}
}
```

**逐行看自愈审计的两个亮点：**
- **`Next` 的聪明忽略**：用户点过 Dismiss 后，只有当新证据支撑量达到**忽略时的 2 倍**（`seen.Support >= 2*stored.Dismissal.Support`）或发现了**新的规范拼写**（`respelled`）时才重新弹出，既不反复打扰用户，又不放过迅速恶化的本体缺口！
- **`audit` 的 AIMD 自适应分页**：每页一结束先调 `FoundryHealLoadChanged` 检查该本体是否新起了图谱写任务（是则立刻让路停下）；如果单页碰到 60 秒墙钟截断（`len(result.Cut) > 0`），不丢进度，直接把 `size = max(1, len(ids)/2)` 折半原地重试；恢复通畅后再 `min(r.pageSize, 2*size)` 倍增回升！

## 8.4 受控自动化 DAG 拓扑校验：`topological`（`automation/spec.go`）

在 `backend/automation/spec.go` 实现 `(Spec).topological`，确保所有用户编排的自动化工作流严格无环、全部节点从唯一 Trigger 可达，且能用人话告诉用户具体是哪个节点“成了环”还是“没连上”：

<!-- implement: automation-topological -->

```go
func (s Spec) topological(trigger string) ([]string, error) {
	in := map[string]int{}
	for _, e := range s.edges {
		in[e.To]++
	}
	ready := []string{trigger}
	var order []string
	for len(ready) > 0 {
		id := ready[0]
		ready = ready[1:]
		order = append(order, id)
		for _, n := range s.nodes {
			if !slices.ContainsFunc(s.edges, func(e Edge) bool { return e.From == id && e.To == n.ID }) {
				continue
			}
			if in[n.ID]--; in[n.ID] == 0 {
				ready = append(ready, n.ID)
			}
		}
	}
	if len(order) == len(s.nodes) {
		return order, nil
	}
	// What the walk never reached is in a cycle, or out of the trigger's reach.
	for _, n := range s.nodes {
		if slices.Contains(order, n.ID) {
			continue
		}
		if s.reaches(trigger, n.ID) {
			return nil, fmt.Errorf("node %s is in a cycle: a workflow's edges go one way", n.ID)
		}
		return nil, fmt.Errorf("node %s isn't reached from the trigger: connect it", n.ID)
	}
	panic("automation: a node is missing from the order")
}
```

**逐行看 `topological`：**
- Kahn 算法从 `trigger` 出发遍历完成后，若 `len(order) < len(s.nodes)`，对未入队节点再做一次 `s.reaches(trigger, n.ID)`——能从 trigger 走到却入度降不到 0 的，100% 在环里；根本走不到的，则是孤立未连线的节点！直接给出精准可修复的提示文案。

## 8.5 数据源级细粒度授权与部分 Load 裁剪（`access/grants.go`）

如何在**不复制多套图谱**的前提下，让受限成员只看到他被授权的那几张表和文档集？更棘手的是：如果 `Account.notice_days` 是管理员从一份**未授权给该成员的合同**里选出来的属性冲突决策值，怎么防止通过属性泄露机密？

在 `backend/access/grants.go` 实现 `Covers`、`Part` 和 `Holds`：

<!-- implement: access-Grants-Covers -->

```go
func (g Grants) Covers(in Inputs) bool {
	m := g.Missing(in)
	holds := len(in.Tables)+len(in.Sets) > 0 || in.Enrichment
	return holds && len(m.Tables)+len(m.Sets)+len(m.DecisionSets) == 0 && !m.Enrichment && !m.Uncoverable && !m.Unknown
}
```

<!-- implement: access-Grants-Part -->

```go
func (g Grants) Part(h Holdings) Part {
	out := Part{Enrichment: h.Enrichment && g.enrichment, AllDocuments: len(h.Documents) > 0}
	addSet := func(s SetRef) {
		if !slices.Contains(out.Sets, s) {
			out.Sets = append(out.Sets, s)
		}
	}
	for _, t := range h.Tables {
		if g.CoversTable(t) {
			out.Tables = append(out.Tables, t)
		}
	}
	for _, f := range h.Files {
		if g.CoversSet(f.Set) {
			out.Files = append(out.Files, f.ID)
			addSet(f.Set)
		}
	}
	for _, d := range h.Documents {
		if g.CoversSet(d.Set) {
			out.Documents = append(out.Documents, d.ID)
			addSet(d.Set)
		} else {
			out.AllDocuments = false
		}
	}
	for _, d := range h.Decisions {
		if d.Recorded && g.Covers(Inputs{Sets: d.Sets}) {
			for _, s := range d.Sets {
				if !slices.Contains(out.DecisionSets, s) {
					out.DecisionSets = append(out.DecisionSets, s)
				}
			}
			continue
		}
		prop := PropRef{Type: d.Type, Prop: d.Prop}
		if !slices.Contains(out.Withheld, prop) {
			out.Withheld = append(out.Withheld, prop)
		}
	}
	return out
}
```

<!-- implement: access-Part-Holds -->

```go
func (p Part) Holds(before Part) bool {
	subset := func(have, had []string) bool {
		return !slices.ContainsFunc(had, func(x string) bool { return !slices.Contains(have, x) })
	}
	documents := p.AllDocuments || !before.AllDocuments && subset(p.Documents, before.Documents)
	tables := !slices.ContainsFunc(before.Tables, func(t TableRef) bool { return !slices.Contains(p.Tables, t) })
	withheld := !slices.ContainsFunc(p.Withheld, func(w PropRef) bool { return !slices.Contains(before.Withheld, w) })
	return documents && tables && withheld && subset(p.Files, before.Files) && (p.Enrichment || !before.Enrichment)
}
```

**逐行看 `Grants.Part` 与 `Part.Holds`：**
- **`h.Decisions` 循环（第 339–352 行）**：检查每一条属性冲突决策的来源文档集 `d.Sets`——只要没有记录来源或授权没覆盖全部来源文档集，就把 `(d.Type, d.Prop)` 塞进 `out.Withheld`！Ontology Agent 收到 `Visibility.Withheld` 后会在图谱读取时把该属性完全遮蔽！
- **`p.Holds(before)`**：用于第 10 章 `AskWorker` 的**运行期撤权复验**——注意 `withheld` 的子集方向刚好和 `tables`/`documents` 相反：**如果现在需要扣留的属性比提问开始时多出了任何一项（权限变窄了），`Holds` 立刻返回 `false`**，提问结果当场作废！

## 8.6 接入第 2 章骨架：给 `cmd/foundry` 挂上数据治理三大接口

现在我们把本章手写的 3 套治理核心逻辑直接插进你的 `cmd/foundry/main.go`，暴露 3 个可直接 `curl` 验证的端点：
- `POST /v1/automations/plan`：调用 `automation.ParseSpec`，返回 `topological` 拓扑排序结果，并精准区分**有环节点**与**孤立不可达节点**；
- `POST /v1/access/visibility`：调用 `access.NewGrants`、`Grants.Part` 与 `Part.Holds`，实时演练受限成员未授权合同的冲突属性自动进入 `Withheld` 遮蔽列表，以及**运行期撤权后 `holds: false`**；
- `POST /v1/heal/evaluate`：调用 `model.FoundryHealFinding.Next`，实证自愈发现 `3→5` 保持 `dismissed`、`3→6`（2 倍翻番）或新拼写立刻重新浮出为 `open`！

### 1. 追加 import 与路由注册

在 `backend/cmd/foundry/main.go` 的 `// +guide:imports` 前追加包依赖：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:imports -->

```go
	"github.com/helixdb/helix-foundry/backend/access"
	"github.com/helixdb/helix-foundry/backend/automation"
```

在 `// +guide:routes` 前挂载本章路由：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:routes -->

```go
	registerCh08Governance(apiMux)
```

### 2. 追加处理器实现

在 `// +guide:handlers` 前追加 `registerCh08Governance`：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:handlers -->

```go
func registerCh08Governance(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/automations/plan", func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		spec, err := automation.ParseSpec(raw)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"valid": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"valid":      true,
			"trigger_id": spec.TriggerID(),
			"order":      spec.Order(),
		})
	})

	mux.HandleFunc("POST /v1/access/visibility", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			GrantedSets     []string `json:"granted_sets"`
			AfterRevokeSets []string `json:"after_revoke_sets"`
			TableConnector  string   `json:"table_connector"`
			TableName       string   `json:"table_name"`
			DocID           string   `json:"doc_id"`
			DocSet          string   `json:"doc_set"`
			DecisionProp    string   `json:"decision_prop"`
			DecisionSets    []string `json:"decision_sets"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		buildGrants := func(sets []string) access.Grants {
			var ts []access.Target
			if req.TableConnector != "" {
				ts = append(ts, access.TableTarget(req.TableConnector, req.TableName))
			}
			for _, s := range sets {
				ts = append(ts, access.DocumentSetTarget(s))
			}
			return access.NewGrants(ts)
		}
		var decSets []access.SetRef
		for _, s := range req.DecisionSets {
			decSets = append(decSets, access.SetRef{SetID: s})
		}
		h := access.Holdings{
			Tables:    []access.TableRef{{ConnectorID: req.TableConnector, Table: req.TableName}},
			Documents: []access.DocumentRef{{ID: req.DocID, Set: access.SetRef{SetID: req.DocSet}}},
			Decisions: []access.PropDecision{{Type: "Account", Prop: req.DecisionProp, Recorded: true, Sets: decSets}},
		}
		before := buildGrants(req.GrantedSets).Part(h)
		after := buildGrants(req.AfterRevokeSets).Part(h)
		writeJSON(w, http.StatusOK, map[string]any{
			"before_withheld": before.Withheld,
			"after_withheld":  after.Withheld,
			"holds":           after.Holds(before),
		})
	})

	mux.HandleFunc("POST /v1/heal/evaluate", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			DismissedSupport   int64    `json:"dismissed_support"`
			DismissedSpellings []string `json:"dismissed_spellings"`
			SeenSupport        int64    `json:"seen_support"`
			SeenSpellings      []string `json:"seen_spellings"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		storedPayload, _ := json.Marshal(map[string]any{"signal": map[string]any{"spellings": req.DismissedSpellings}})
		seenPayload, _ := json.Marshal(map[string]any{"signal": map[string]any{"spellings": req.SeenSpellings}})
		stored := &model.FoundryHealFinding{
			OntologyID: "ont_demo", Fingerprint: "alias:Customer:globex", Kind: "alias", Status: model.FoundryHealDismissed,
			Support: req.DismissedSupport, Finding: storedPayload,
			Dismissal: &model.FoundryHealDismissal{ByUserID: "usr_demo", Support: req.DismissedSupport},
		}
		next := stored.Next(model.FoundryHealSeen{
			Fingerprint: "alias:Customer:globex", Kind: "alias", Support: req.SeenSupport, Finding: seenPayload,
		}, "load_2", "ver_1")
		writeJSON(w, http.StatusOK, map[string]any{
			"status":  next.Status,
			"support": next.Support,
		})
	})
}
```

## 8.7 本章验收（完全脱离原项目，在你的 `$LEARN` 中实跑验证）

### 第一步：启动你自己的 `cmd/foundry`

```bash
cd "$LEARN/backend"
go run ./cmd/foundry -listen 127.0.0.1:18081 -health-listen 127.0.0.1:18083
```

### 第二步：另开终端，逐项验证本章 3 个核心治理闭环

1. **验证 `automation.topological`：合法工作流拓扑排序 + 环检测 + 孤立节点拒绝**

```bash
# 1a) 合法 3 步工作流（trigger → action → notify）：应返回 valid=true, order=["start","sync","mail"]
curl -sf -X POST http://127.0.0.1:18081/v1/automations/plan \
  -H 'Content-Type: application/json' \
  -d '{"v":1,"nodes":[
    {"id":"start","kind":"trigger","config":{"kind":"schedule","every":"week","weekday":"monday","at":"09:00","time_zone":"UTC"},"position":{"x":0,"y":0}},
    {"id":"sync","kind":"action","config":{"operation":"sync_connector","connector_id":"01STRIPE"},"position":{"x":100,"y":0}},
    {"id":"mail","kind":"notify","config":{"message":"Done"},"position":{"x":200,"y":0}}
  ],"edges":[{"from":"start","to":"sync"},{"from":"sync","to":"mail"}]}'
echo

# 1b) 故意加上回边 mail → sync 制造死循环：应返回 HTTP 400 且错误信息点名 "in a cycle"！
curl -s -w '\nHTTP %{http_code}\n' -X POST http://127.0.0.1:18081/v1/automations/plan \
  -H 'Content-Type: application/json' \
  -d '{"v":1,"nodes":[
    {"id":"start","kind":"trigger","config":{"kind":"schedule","every":"week","weekday":"monday","at":"09:00","time_zone":"UTC"},"position":{"x":0,"y":0}},
    {"id":"sync","kind":"action","config":{"operation":"sync_connector","connector_id":"01STRIPE"},"position":{"x":100,"y":0}},
    {"id":"mail","kind":"notify","config":{"message":"Done"},"position":{"x":200,"y":0}}
  ],"edges":[{"from":"start","to":"sync"},{"from":"sync","to":"mail"},{"from":"mail","to":"sync"}]}'
```

2. **验证 `access.Grants.Part` 与 `Part.Holds`：机密合同冲突属性遮蔽 + 运行期撤权感知**

```bash
# 场景：Account.notice_days 决策依赖 ["set_public","set_secret"]。
# - 查询开始时成员同时有 set_public 与 set_secret（before_withheld 为空）；
# - 查询途中管理员撤掉了 set_secret（after_revoke_sets 仅剩 ["set_public"]）！
curl -sf -X POST http://127.0.0.1:18081/v1/access/visibility \
  -H 'Content-Type: application/json' \
  -d '{
    "granted_sets": ["set_public", "set_secret"],
    "after_revoke_sets": ["set_public"],
    "table_connector": "conn_1",
    "table_name": "accounts",
    "doc_id": "doc_1",
    "doc_set": "set_public",
    "decision_prop": "notice_days",
    "decision_sets": ["set_public", "set_secret"]
  }'
echo
# 预期：before_withheld=null, after_withheld=[{"Type":"Account","Prop":"notice_days"}], holds=false!
```

3. **验证 `FoundryHealFinding.Next`：聪明忽略（`3→5` 保持忽略，`3→6` 翻倍重新浮出，新拼写重新浮出）**

```bash
# 3a) 支撑量 3 → 5（未满 2 倍）且无新拼写：保持 dismissed！
curl -sf -X POST http://127.0.0.1:18081/v1/heal/evaluate \
  -H 'Content-Type: application/json' \
  -d '{"dismissed_support":3,"dismissed_spellings":["Globex"],"seen_support":5,"seen_spellings":["Globex"]}'
echo

# 3b) 支撑量 3 → 6（达到 2 倍阈值）：重新浮出为 open！
curl -sf -X POST http://127.0.0.1:18081/v1/heal/evaluate \
  -H 'Content-Type: application/json' \
  -d '{"dismissed_support":3,"dismissed_spellings":["Globex"],"seen_support":6,"seen_spellings":["Globex"]}'
echo

# 3c) 支撑量仍是 4，但出现新拼写 "Globexx"：立刻重新浮出为 open！
curl -sf -X POST http://127.0.0.1:18081/v1/heal/evaluate \
  -H 'Content-Type: application/json' \
  -d '{"dismissed_support":3,"dismissed_spellings":["Globex"],"seen_support":4,"seen_spellings":["Globex","Globexx"]}'
echo
```

### 第三步：运行本章包内单元测试 +（可选）与原仓库对齐检查

停掉 `cmd/foundry` 后执行：

```bash
cd "$LEARN/backend"
go build ./...
go test -v ./automation/...
go test -v ./access -run 'TestGrants|TestPart'
go test -v ./store/model -run 'TestFoundryHeal'
# 可选：核对与上游代码一致
python3 "$UPSTREAM/guide/tools/steps.py" check 08 "$LEARN"
```

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| 撤权后 `holds` 仍返回 `true` | `Part.Holds` 里 `withheld` 的子集方向写反了（新 `withheld` 必须是旧 `withheld` 的子集，而不是反过来！） | 检查 `access/grants.go` 中 `Part.Holds` |
| `3 → 6` 未重新浮出为 `open` | 阈值写成了严格大于 `>` 而非 `>= 2*stored.Dismissal.Support` | 检查 `store/model/foundry_heal.go` 的 `Next` |
| 回边测试报错信息写成了孤立节点 | `topological` 漏调 `s.reaches(trigger, n.ID)` 区分环与不可达 | 检查 `automation/spec.go` 的 `topological` |

**新的症状出现了**：治理闭环已经跑起来了，现在业务同学要打开浏览器探索图谱——实时算 Datalog 规则和证明树怎么防止单个工作区把读服务打满？审核列表和引文证据是怎么直接从 HelixDB 查出来的？前端图探索、Records 表格和文档高亮又该怎么直接复用对接这些后端接口？第 9 章，我们打通**图探索后端与前端复用接入**！
