# 第 11 章：六层生产级评测体系与完整单进程后端总装

**上一章留下的问题**：数据接进来了、本体建好了、图谱写进 HelixDB 了、外部 Agent 和看板也能召回了。最后还差两步，整个后端才算真正功德圆满：
1. **怎么科学评测与质量门禁**：外部 Agent 或自动化跑完用例怎么自动核验断言与本体缺口？怎么聚合 5 阶段价值漏斗？业务同学改了一条 Datalog 规则怎么不碰生产图谱就实景干跑？怎么提前活体探测外部模型的 5 个角色？
2. **怎么把全部子系统总装成生产单进程**：第 2 章我们只写了一个 90 行的最小 Walking Skeleton `cmd/foundry/main.go`。现在 8 个后台 Worker、`api`、`services/foundry-read` 和 `local/directory` 已经全部就位，如何把它们总装进真正带 `init-secrets`、MySQL `ClientFoundRows` 连接池、自动迁移、AI 探测和**逆序优雅停机**的生产 `cmd/foundry` 二进制？

> **先坦诚交代边界**：本仓库（`helix-foundry`）内部**没有**存放离线黄金问答评测集，Rust `ontology-agent` 引擎源码也位于独立仓库。本项目把评测直接做进了生产控制面、契约层和审核队列里，形成了 **6 层生产级评测与质量门禁体系**。

**本章的做法**：`steps.py support 11` 引入最后 81 个后端文件（`foundry-ontology-worker`、其余后台 Worker、`local/` 编排以及真正的 `cmd/foundry/*`，并**自动把第 2 章的最小 `main.go` 升级为待填回的真实 `cmd/foundry/main.go`**）。本章分两部分亲手完成最后 **8 个核心生产函数**：前半段实现 4 个评测核心函数，后半段亲手总装真正的 `cmd/foundry`（`main`、`run`、`openDB`、`serve`）！

```text
先看哪一层要改（第 11 章 8 个手写单元）：
【第一部分：生产级评测与质量门禁（4 个）】
backend/workers/foundry-ask-worker/assess.go      → (*assessor).attempt   LLM-as-a-Judge 用例评估（0 调用短路 + 月度预算 + Assess RPC）
backend/api/workflow_insights.go                  → insightTotals         聚合 5 阶段价值漏斗、五级 Verdict、断言支撑与缺口分布
backend/workers/foundry-ask-worker/probe.go       → (*prober).probe       5 角色能力活体探针 + Founder 独立工具链检查
backend/workers/foundry-ontology-worker/revise.go → (*reviser).run        挂载当前 Load 只读代理干跑 Datalog 规则并生成 EvidenceCard

【第二部分：完整单进程总装（4 个，升级第 2 章最小骨架）】
backend/cmd/foundry/main.go                       → main                  CLI 双模式分发：离线 init-secrets vs 启动服务
backend/cmd/foundry/run.go                        → run                   迁移、建默认工作区/桶、探测 AI、装配前端与 8 个 Worker
                                                  → openDB                MySQL 连接池与三项关键驱动开关（ClientFoundRows）
                                                  → serve                 errgroup 并发启动、就绪探针、逆序优雅停机
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 持续量化“用例召回价值、抽取无偏精度、本体修改收益、自愈底噪与模型能力基线”，并把第 2～11 章的全部后端子系统总装为完整的单进程生产二进制 |
| **要实现什么** | `assess-attempt`、`api-insightTotals`、`probe-probe`、`revise-run` + `foundry-main`、`foundry-run`、`foundry-openDB`、`foundry-serve`（共 8 个生产函数） |
| **要调用什么** | `Agent.Assess`/`Probe`/`Revise`、`llm.CheckTools`、`graphproxy.ReadProxy`、`gomysql.ParseDSN`（`ClientFoundRows`）、`errgroup.WithContext` |
| **为什么这样做** | 把评测内嵌进每次用例运行、本体修订和模型切换；所有底层包与 Worker 全部就绪后再写 `cmd/foundry` 总装，每一步都严格遵守 Go 包依赖，告别第 2 章“一上来就面对 700 个文件”的认知过载 |

## 11.1 准备本章工作区

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 11 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 11 | grep "^edit"
```

> **注意**：只要你第 2 章的 `backend/cmd/foundry/main.go` 保持着最小骨架原样，`support 11` 会自动把它替换成真实上游的挖空版 `main.go`；如果你之前自己改过该文件，先删除旧的 `backend/cmd/foundry/main.go` 再执行 `support 11` 即可。

## 11.2 第一层：生产态 LLM-as-a-Judge 用例评估（`assess.go` + `workflow_insights.go`）

每当一个绑定了 `use_case_run_id` 的外部 Agent 或自动化运行结束，后台 `AskWorker` 的 `assessor` 就会领到这条评估任务，把“原始请求 + 按 `seq` 编号的全部图谱调用与结果 + 最终回答 + 当时本体版本”送给 `Agent.Assess`，产出结构化评判：
- `verdict`：五级总评（`essential` / `helpful` / `marginal` / `unused` / `misleading`）
- `claims[]`：拆出回答里的每条主要断言，逐条判定 `supported` / `unsupported` / `contradicted` 并标注对应的调用 `calls: [seq]`
- `gaps[]`：按 `missing_type` / `missing_link` / `missing_property` / `missing_data` / `wrong_data` / `other` 精准归类本体缺口
- `suggestions[]`：给出可直接指导本体迭代的修改建议

在 `backend/workers/foundry-ask-worker/assess.go` 实现 `(*assessor).attempt`：

<!-- implement: assess-attempt -->

```go
func (a *assessor) attempt(ctx context.Context, claimed *model.FoundryWorkflowAssessment) model.FoundryWorkflowAssessmentOutcome {
	if claimed.Attempts > a.cfg.MaxAttempts {
		// Its earlier attempts' workers stopped before storing what came of
		// them, as many times as a failure gets.
		return model.FoundryWorkflowAssessmentOutcome{Status: model.FoundryWorkflowAssessmentFailed,
			Error: "the assessment kept stopping before it finished"}
	}
	request, err := a.request(ctx, claimed)
	if err != nil {
		return a.retry(claimed, 0, "the run couldn't be read; Helix will retry")
	}
	if len(request.Calls) == 0 {
		// Queued before a run that made no call stopped being queued: there
		// is nothing of the ontology to assess, so it costs nothing.
		return model.FoundryWorkflowAssessmentOutcome{Status: model.FoundryWorkflowAssessmentSkipped, Error: model.FoundryWorkflowNeverCalled}
	}
	spent, err := a.db.SumFoundryWorkflowAssessmentSpend(ctx, claimed.WorkspaceID, a.month(a.now()))
	if err != nil {
		return a.retry(claimed, 0, "the month's spend couldn't be read; Helix will retry")
	}
	if spent+a.cfg.MaxMicros() > a.cfg.MonthlyMicros() {
		return model.FoundryWorkflowAssessmentOutcome{Status: model.FoundryWorkflowAssessmentSkipped,
			Error: fmt.Sprintf("this workspace's $%.2f of run assessments for the month is spent", a.cfg.MonthlyUSD)}
	}
	info, err := a.agent.Info(ctx)
	if err != nil {
		return a.retry(claimed, 0, "the ontology agent is unavailable; Helix will retry")
	}
	if info.GetContractVersion() != ontologyagent.ContractVersion {
		// A sidecar from before this backend: waiting costs no attempt.
		return a.waitForAgent(fmt.Sprintf("the ontology agent speaks contract %s, not %s; Helix will retry",
			info.GetContractVersion(), ontologyagent.ContractVersion))
	}
	resolved, err := a.ai.ResolveServed(ctx, claimed.WorkspaceID, info.GetProviders())
	if err != nil {
		c := ai.ResolveFailure(err).Logged(ctx, err)
		if c.Permanent {
			return model.FoundryWorkflowAssessmentOutcome{Status: model.FoundryWorkflowAssessmentFailed, Error: c.Message}
		}
		return a.retry(claimed, 0, c.Message)
	}
	m := resolved.Ask()
	request.Models = ontologyagent.AssessModels{Endpoint: m.Endpoint, Assess: m.Ask}
	body, err := json.Marshal(request)
	if err != nil {
		return model.FoundryWorkflowAssessmentOutcome{Status: model.FoundryWorkflowAssessmentFailed, Error: "the run couldn't be sent to the ontology agent"}
	}
	raw, err := a.agent.Assess(ctx, body, resolved.Key)
	switch status.Code(err) {
	case codes.OK:
	case codes.Unimplemented:
		return a.waitForAgent("the ontology agent doesn't assess runs yet; Helix will retry")
	case codes.InvalidArgument, codes.FailedPrecondition:
		log.From(ctx).Error("foundry assess: the agent refused the request", "run", claimed.RunID, "err", err)
		return model.FoundryWorkflowAssessmentOutcome{Status: model.FoundryWorkflowAssessmentFailed,
			Error: "the ontology agent couldn't assess this run"}
	default:
		return a.retry(claimed, 0, "the ontology agent is unavailable; Helix will retry")
	}
	result, err := ontologyagent.DecodeAssessResult(raw)
	if err != nil {
		log.From(ctx).Error("foundry assess: the agent's result isn't the contract's", "run", claimed.RunID, "err", err)
		return model.FoundryWorkflowAssessmentOutcome{Status: model.FoundryWorkflowAssessmentFailed,
			Error: "the ontology agent's assessment couldn't be read"}
	}
	spentNow := int64(math.Round(result.Usage.USD * 1e6))
	if result.Failure != "" {
		c := ai.AssessFailure(resolved, result.Failure).Logged(ctx, fmt.Errorf("assess failed: %s", result.Failure))
		if c.Permanent {
			return model.FoundryWorkflowAssessmentOutcome{Status: model.FoundryWorkflowAssessmentFailed,
				Failure: string(result.Failure), Error: c.Message, USDMicros: spentNow}
		}
		o := a.retry(claimed, spentNow, c.Message)
		o.Failure = string(result.Failure)
		return o
	}
	return model.FoundryWorkflowAssessmentOutcome{Status: model.FoundryWorkflowAssessmentDone, Verdict: result.Verdict,
		Assessment: result.Assessment, LeftOut: result.LeftOut, USDMicros: spentNow}
}
```

再在 `backend/api/workflow_insights.go` 实现 `insightTotals`，把成百上千次运行汇总成 **5 阶段漏斗**与断言支撑统计：

<!-- implement: api-insightTotals -->

```go
func insightTotals(runs []*foundrymodel.FoundryWorkflowInsightRun) *foundryv1.FoundryWorkflowInsightTotals {
	t := &foundryv1.FoundryWorkflowInsightTotals{Runs: int32(len(runs))}
	verdicts, kinds := map[string]int64{}, map[string]int32{}
	for _, r := range runs {
		if r.Status == foundrymodel.FoundryWorkflowRunOpen {
			t.Open++
		} else {
			t.Finished++
		}
		c := r.Counts
		if c.Accesses > 0 {
			t.Used++
		}
		t.Reads += c.Reads
		t.Questions += c.Questions
		t.Sends += c.Sends
		t.Uploads += c.Uploads
		if r.Assessment != nil {
			t.AssessmentUsdMicros += r.Assessment.USDMicros
		}
		if insightNeverCalled(r) {
			t.NeverCalled++
			continue
		}
		a := insightDone(r)
		if a == nil || a.Verdict == "" {
			continue
		}
		t.Assessed++
		if insightHelped(a.Verdict) {
			t.Helped++
		}
		verdicts[a.Verdict]++
		said := assessedOf(r)
		for _, support := range said.claims {
			switch support {
			case "supported":
				t.ClaimsSupported++
			case "unsupported":
				t.ClaimsUnsupported++
			case "contradicted":
				t.ClaimsContradicted++
			}
		}
		named := map[string]bool{}
		for _, g := range said.gaps {
			if !named[g.kind] {
				named[g.kind] = true
				kinds[g.kind]++
			}
		}
	}
	for _, v := range foundrymodel.FoundryWorkflowVerdicts {
		if n := verdicts[v]; n > 0 {
			t.Verdicts = append(t.Verdicts, &foundryv1.FoundryWorkflowVerdictCount{Verdict: v, Runs: n})
		}
	}
	for _, k := range insightGapKinds {
		if n := kinds[k]; n > 0 {
			t.GapKinds = append(t.GapKinds, &foundryv1.FoundryWorkflowGapCount{Kind: k, Runs: n})
		}
	}
	return t
}
```

**逐行看 `attempt` 与 `insightTotals`：**
- **`len(request.Calls) == 0` 零成本短路**：一次运行若根本没调用过图谱，直接跳过标 `NeverCalled`，不花一分钱。
- **`spent + a.cfg.MaxMicros() > a.cfg.MonthlyMicros()`**：按单次最大花费保守预判月度评估预算，彻底防止评估任务烧穿账单。
- **`codes.Unimplemented` / 契约不匹配走 `waitForAgent`（不扣尝试次数）**：滚动发布期间 Sidecar 可能比后端晚几秒升级，等待而不误杀评估任务。
- **`named := map[string]bool{}` 按 run 去重统计 `GapKinds`**：同一场运行里出现 5 次 `missing_link`，在“受某类缺口影响的运行数”里只计 1 次，避免单次异常运行把统计分布拉偏！

## 11.3 第二层：模型能力活体探针 `prober.probe`（`foundry-ask-worker/probe.go`）

企业自配外部模型或本地 Ollama 时，经常出现“支持接口但不支持工具调用”、“严格 JSON Schema 失败”、“上下文太小”或“Ollama 后台镜像悄悄变了 Digest”。

在 `backend/workers/foundry-ask-worker/probe.go` 实现 `(*prober).probe`——配置生效前必须先过 5 角色活体实测 + Founder 独立线缆工具检查：

<!-- implement: probe-probe -->

```go
func (p *prober) probe(ctx context.Context, c *model.FoundryAIConfig) (model.FoundryAIProbeOutcome, error) {
	cantRun := func(why string, err error) (model.FoundryAIProbeOutcome, error) {
		return model.FoundryAIProbeOutcome{}, fmt.Errorf("%w: %s: %w", errCantRun, why, err)
	}
	settings, err := ai.DecodeSettings(c.Settings)
	if err != nil {
		return cantRun("read the settings", err)
	}
	var key ontologyagent.ModelKey
	switch {
	case c.Secret != nil && p.keys == nil:
		return cantRun("open the key", ai.ErrNoKeyring)
	case c.Secret != nil:
		if key, err = ai.OpenKey(p.keys, c); err != nil {
			return cantRun("open the key", ai.ErrKeyUnreadable)
		}
	}
	request := p.deployment.ProbeRequest(c.ID, settings, p.cfg.Timeout)
	// The kind the agent calls: Cohere's is an OpenAI-compatible server.
	served := string(request.Endpoint.Provider.Kind())
	infoCtx, cancelInfo := context.WithTimeout(ctx, config.AskReadyWait)
	info, err := p.agent.Info(infoCtx)
	cancelInfo()
	switch {
	case err != nil:
		return cantRun("reach the ontology agent", err)
	case info.GetContractVersion() != ontologyagent.ContractVersion:
		return cantRun("check the ontology agent", fmt.Errorf("it speaks contract %s, not %s", info.GetContractVersion(), ontologyagent.ContractVersion))
	case !slices.Contains(info.GetProviders(), served):
		return cantRun("check the ontology agent", fmt.Errorf("%w: %s", ai.ErrNotServed, served))
	}
	body, err := json.Marshal(request)
	if err != nil {
		return cantRun("write the probe", err)
	}
	callCtx, cancelCall := context.WithTimeout(ctx, p.cfg.Timeout+probeTail)
	defer cancelCall()
	raw, err := p.agent.Probe(callCtx, body, key)
	if err != nil {
		return cantRun("probe", err)
	}
	roles := make([]ontologyagent.ProbeRole, len(request.Checks))
	for i, check := range request.Checks {
		roles[i] = check.Role
	}
	result, err := ontologyagent.DecodeProbeResult(raw, roles)
	if err != nil {
		return cantRun("read the probe's result", err)
	}
	found := ai.ReportOf(result)
	f := result.Failed()
	if err := found.Usable(); f == nil && err != nil {
		return cantRun("read the probe's result", err)
	}
	if f == nil && p.checkTools != nil {
		resolved := ai.Resolved{
			Source: ai.SourceWorkspace, Settings: settings, Key: key, ConfigID: c.ID, Report: found,
			CallTimeout: p.deployment.CallTimeout, Rules: p.deployment.Rules,
		}
		// Its own time, which the lease counts past the probe's
		// (config.AIToolCheckTimeout), however long the sidecar took.
		checkCtx, cancelCheck := context.WithTimeout(ctx, config.AIToolCheckTimeout)
		check, err := p.checkTools(checkCtx, resolved)
		cancelCheck()
		if err != nil {
			log.From(ctx).Warn("the Assistant's tool check couldn't run; the setting stays unchecked", "err", err)
		}
		found.Assistant = check
		assistantChecks.WithLabelValues(string(check)).Inc()
	}
	report, err := json.Marshal(found)
	if err != nil {
		return cantRun("write the probe's report", err)
	}
	outcome := model.FoundryAIProbeOutcome{Report: report}
	if f != nil {
		outcome.Failure = &model.FoundryAIProbeFailure{Failure: string(f.Failure), Detail: string(f.Detail)}
	}
	return outcome, nil
}
```

**逐行看 `probe()`：**
- **双通道分离检测**：先走 Sidecar `Agent.Probe` 测 5 个模型角色（`draft`/`ask`/`extract`/`verify`/`title`）并记录 Ollama 的 `Digest`；通过后再走 Go 侧独立 SDK 链路 `p.checkTools`（`llm.CheckTools`）给 Founder 单独测工具调用——即使 Founder 的独立检查失败，也**绝不阻断**主本体配置生效，只是精准记录 `found.Assistant` 并在 Founder 对话时给出清晰拒绝理由！

## 11.4 第三层：本体修改实景图评估闸门 `reviser.run`（`foundry-ontology-worker/revise.go`）

最后实现第 5 章预告过的无 LLM 成本实景图评估——`(*reviser).run`：每当业务同学手工编辑 `ontology.toml` 或 `mappings.toml`（含 `DryRun = true` 预览），后端挂载当前线上 Load 的只读代理送给 `Agent.Revise`，在不改动图库的前提下直接跑完 Datalog 规则校验，产出每项修改的 `EvidenceCard` 与 `Findings`！

在 `backend/workers/foundry-ontology-worker/revise.go` 实现 `(*reviser).run`：

<!-- implement: revise-run -->

```go
func (r *reviser) run(ctx context.Context, gen *model.OntologyGeneration) (revisionResult, error) {
	var out revisionResult
	permanent := func(message string, err error) error {
		return &ontologygen.Failure{Message: message, Permanent: true, Err: err}
	}
	infoCtx, cancelInfo := context.WithTimeout(ctx, 30*time.Second)
	info, err := r.agent.Info(infoCtx)
	cancelInfo()
	if err != nil {
		return out, err
	}
	if info.GetContractVersion() != ontologyagent.ContractVersion {
		return out, permanent("the ontology agent contract does not match", nil)
	}
	deleting, err := r.db.WorkspaceDeleting(ctx, gen.WorkspaceID)
	if errors.Is(err, store.ErrNotFound) || err == nil && deleting {
		return out, permanent("the workspace was deleted", nil)
	}
	if err != nil {
		return out, err
	}
	o, err := r.db.GetFoundryOntology(ctx, gen.WorkspaceID, gen.OntologyID)
	if errors.Is(err, store.ErrNotFound) || err == nil && o.DeletedAt != nil {
		return out, permanent("the ontology was deleted", nil)
	}
	if err != nil {
		return out, err
	}
	rev := gen.Input.Revise
	if rev == nil {
		return out, permanent("revision input is missing", nil)
	}
	parent, err := r.db.GetOntologyVersion(ctx, gen.OntologyID, rev.ParentVersionID)
	if errors.Is(err, store.ErrNotFound) {
		return out, permanent("the parent version is unavailable", err)
	}
	if err != nil {
		return out, err
	}
	var def ontologyagent.Definition
	if err := json.Unmarshal(parent.Definition, &def); err != nil || parent.Format != model.OntologyFormatAgentBundle || def.Status != ontologyagent.StatusDone || !json.Valid(def.Draft) || !json.Valid(def.Questions) {
		return out, permanent("the parent is not a finished agent draft", err)
	}
	request := ontologyagent.ReviseRequest{Definition: ontologyagent.ReviseDefinition{OntologyTOML: def.OntologyTOML, MappingsTOML: def.MappingsTOML, DraftJSON: string(def.Draft), QuestionsJSON: string(def.Questions)}, Edits: rev.Edits}
	if o.CurrentLoadID != nil {
		load, err := r.db.GetFoundryLoad(ctx, o.ID, *o.CurrentLoadID)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return out, err
		}
		if err == nil && load.Status.Servable() {
			// The engine measures on the load only if the revision keeps the
			// types, links and props of the load's version, and reads what
			// People enrichment filled on it from that version's mappings.
			loaded, err := r.db.GetOntologyVersion(ctx, gen.OntologyID, load.VersionID)
			if err != nil {
				return out, err
			}
			var loadedDef ontologyagent.Definition
			if err := json.Unmarshal(loaded.Definition, &loadedDef); err != nil || loaded.Format != model.OntologyFormatAgentBundle {
				return out, permanent("the current load's version is not an ontology agent draft", err)
			}
			evaluation, close, err := r.openEvaluation(ctx, gen, load)
			switch code := status.Code(err); {
			case err == nil:
				defer close()
				evaluation.OntologyTOML, evaluation.MappingsTOML = loadedDef.OntologyTOML, loadedDef.MappingsTOML
				request.Eval = &evaluation
			case code == codes.NotFound:
				// The load's database is gone for good: nothing can be
				// measured, which the engine treats as no comparable load.
			case code == codes.FailedPrecondition:
				// Queries paused or the cluster mid-change, which may lift
				// before the attempts run out; the reason is the customer's.
				return out, &ontologygen.Failure{Message: status.Convert(err).Message(), Err: err}
			default:
				return out, err
			}
		}
	}
	body, err := json.Marshal(request)
	if err != nil {
		return out, permanent("invalid revision input", err)
	}
	raw, err := r.agent.Revise(ctx, body)
	switch status.Code(err) {
	case codes.OK:
	case codes.InvalidArgument, codes.Unimplemented:
		return out, permanent("the ontology agent refused the revision call", err)
	case codes.Unavailable, codes.ResourceExhausted:
		// The agent shutting down or at its two revisions, or reading the load
		// failed in a way a retry may clear: no result, so the attempts retry it.
		return out, &ontologygen.Failure{Message: "the ontology agent could not finish the revision; Helix will retry", Err: err}
	case codes.Internal:
		// The agent's own bug on this input: retried within
		// ontologyagent.InternalAttempts, as a draft's turn is.
		return out, &ontologygen.Failure{Message: ontologyagent.InternalMessage("revise this ontology"), Internal: true, Err: err}
	default:
		return out, err
	}
	if len(raw) > 3<<20 {
		return out, permanent("the revision result exceeds 3 MiB", nil)
	}
	result, err := ontologyagent.DecodeReviseResult(raw)
	if err != nil {
		return out, permanent("the ontology agent returned an invalid revision", err)
	}
	// Definition is stored only with a new version, never with a preview.
	revised := result.Definition
	result.Definition = nil
	out.report, err = json.Marshal(result)
	if err != nil {
		return out, permanent("could not encode revision findings", err)
	}
	if result.Status == ontologyagent.ReviseRefused {
		return out, permanent("the ontology agent refused these edits; see findings", nil)
	}
	if rev.DryRun {
		return out, nil
	}
	def.Rules = result.Rules
	def.ParentVersionID = parent.ID
	def.OntologyTOML, def.MappingsTOML = revised.OntologyTOML, revised.MappingsTOML
	def.Draft, def.Questions = json.RawMessage(revised.DraftJSON), json.RawMessage(revised.QuestionsJSON)
	def.Summary, def.Usage = nil, ontologyagent.Usage{}
	out.definition, err = json.Marshal(def)
	if len(out.definition) > 3<<20 {
		return revisionResult{}, permanent("the revised definition exceeds 3 MiB", nil)
	}
	return out, err
}
```

**逐行看 `reviser.run` 的两个精妙处：**
- **`evaluation.OntologyTOML, evaluation.MappingsTOML = loadedDef...`**：注意 `parent`（你要改的父版本）和 `loaded`（当前图库里加载的版本）可能是两个不同版本！传给 `Eval` 的必须是当前图库里**实际加载那份版本**的 TOML，引擎才能准确判断图谱是否可比！
- **`result.Definition = nil` 再序列化 `out.report`**：预览报告（`DryRun`）只存 `Cards`/`Findings`/`Rules`，绝不把几 MB 的新定义塞进报告表里占空间；只有 `DryRun == false` 且未 `ReviseRefused` 才产出新的不可变 `out.definition`。

## 11.5 其余三层评测体系全景（配套源码与契约）

除了上面亲手写完的 3 层后端评测，本项目还内建了另外 3 层评测闭环：

1. **第四层：无偏抽取精度与 5% 双盲复核（前端 `reviews/queue.ts` + 后端第 9 章 `foundryFactQuote`）**：
   - 把置信度分成 6 桶（`0.9`/`0.8`/`0.7`/`0.6`/`low`/`none`），每 9 张高优审核卡插入 1 张跨桶确定性随机抽样卡（同时从“待审卡”和“已自动入图的 `FoundryEvidence`”抽样，消灭选择偏差！），并用 5% 槽位隐藏他人结论让第二位审核员盲测，算出**分桶真实准确率曲线**和**标注者间一致率**。
2. **第五层：自愈草案的三臂统计评测门禁（`contract/ontology_agent/check_result.json`）**：
   - 在同一批文档和行样本上同时跑三臂：**`base_replay`**（`$0` 重放线上现状）vs **`base_fresh`**（重跑老本体测出 LLM 自身随机波动底噪！）vs **`draft`**（只重跑受草案影响的调用），算出每条边的事实漂移 `shifts[]`、防静默合并的 `exempt_conflicts[]`、以及 6 类统计 `Advisory`（如 `couldnt_detect` 样本量不足检出退化），彻底避免拿两臂 A/B 拟合模型随机噪声！
3. **第六层：跨语言契约双向校验与全栈真机回归**：
   - 11 份 JSON Schema 锁死在 `contract/ontology_agent/`（`4.26.0`），前端用 Ajv 2020-12（`tests/unit/agent-contract.test.ts`）、Go 后端用 `google/jsonschema-go`（`backend/ontologyagent/contracttest/`）双向校验，另有 `tests/stack/run.sh` 真实 Docker 全栈与 `agent-host/test/real-{claude,codex}.test.ts` 真实 CLI 沙箱对抗测试。

## 11.6 完整后端单进程总装：`cmd/foundry`（升级第 2 章最小骨架）

至此，后端全部数据接入、文档管道、MySQL 状态机、Ontology Agent、HelixDB 代理、数据治理、图探索、业务召回和评测子系统都已经写实。现在把第 2 章那份 90 行的最小骨架，正式升级为真正的单进程总装二进制 **`cmd/foundry`**！

### 1. 命令行双模式入口（`cmd/foundry/main.go`）

`foundry` 单机二进制承担两个职责：
1. 容器编排首步执行的离线命令 `foundry init-secrets`（无网络、原子一次性写出 `site-token`/`s3-secret`/`mysql-password`/`connector-key`，绝不覆盖已有密钥）；
2. 默认主模式 `foundry --config foundry.yaml`，加载分层配置并启动整个服务。

把 `backend/cmd/foundry/main.go` 里的 `main` 替换为：

<!-- implement: foundry-main -->

```go
func main() {
	flags := flag.NewFlagSet("foundry", flag.ContinueOnError)
	path := flags.String("config", "", "path to the configuration YAML")
	if err := flags.Parse(os.Args[1:]); err != nil {
		os.Exit(2)
	}
	if args := flags.Args(); len(args) > 0 {
		if args[0] != "init-secrets" {
			fmt.Fprintf(os.Stderr, "foundry: unknown command %q\n", args[0])
			os.Exit(2)
		}
		logger := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("command", "init-secrets")
		if err := runInitSecrets(args[1:], os.Getenv, logger); err != nil {
			fmt.Fprintln(os.Stderr, "init-secrets:", err)
			os.Exit(1)
		}
		return
	}
	cfg, err := load(*path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(1)
	}
	if err := run(context.Background(), cfg); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}
```

**逐行看 `main()`：**
- `init-secrets` 故意在 `load(*path)` **之前**拦截执行：因为 `init-secrets` 运行在 `network_mode: none` 的初始化容器里，此时既没有配置文件也没有 MySQL 密码，必须完全离线运行。

### 2. 主启动编排 `run`、MySQL 连接池 `openDB` 与逆序停机 `serve`（`cmd/foundry/run.go`）

打开 `backend/cmd/foundry/run.go`，先实现 `run`——按严格依赖顺序完成“连库 → 迁移 → 初始化种子 → 建桶 → 探测 AI → 装配前端与全部 Worker → 监听健康端口 → 托管运行”：

<!-- implement: foundry-run -->

```go
func run(parent context.Context, cfg *Config) error {
	ctx, stop := signal.NotifyContext(parent, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	logger := log.New(cfg.Log.Format, cfg.Log.Level)
	// Code that logs with no logger of its own, such as each call's
	// grpc.unary line, logs in the same format and level.
	slog.SetDefault(logger)
	ctx = log.Into(ctx, logger)
	fcfg := cfg.foundry()

	db, err := openDB(ctx, cfg.DB.DSN)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	logger.Info("running db migrations")
	if err := local.Migrate(ctx, db); err != nil {
		return err
	}
	dir := directory.NewStore(db)
	if err := dir.SeedOwner(ctx); err != nil {
		return err
	}
	directorySvc := directory.NewService(dir, cfg.Local.HelixURL, helixgateway.NewHTTPClient(directory.QueryTimeout))
	switch seeded, err := directorySvc.SeedWorkspace(ctx); {
	case err != nil:
		return err
	case seeded != nil:
		logger.Info("created the owner's first workspace", "workspace", seeded.GetId(), "name", seeded.GetDisplayName())
	}
	awsCfg := local.AWSConfig(cfg.AWS.Region, cfg.Local.S3)
	if err := local.CreateBucket(ctx, s3.NewFromConfig(awsCfg), fcfg.Foundry.Sync.DataBucket); err != nil {
		return err
	}
	detector, err := newDetector(fcfg, logger, os.Getenv)
	if err != nil {
		return err
	}
	if detector != nil {
		detector.Detect(ctx)
	}

	st := store.NewMySQL(db, local.Workspaces{})
	probes := newProbes(db.PingContext, logger)
	f, err := newFront(ctx, cfg, logger, probes, directorySvc, dir, st, awsCfg, detector)
	if err != nil {
		return err
	}
	dbs := local.Databases{Directory: dir, HelixURL: cfg.Local.HelixURL}
	parts, err := buildWorkers(fcfg, logger, probes, st, awsCfg, dbs, f.sessions)
	if err != nil {
		_ = f.Stop(ctx)
		return err
	}
	healthLn, err := net.Listen("tcp", cfg.Local.Listen.Health)
	if err != nil {
		_ = f.Stop(ctx)
		return fmt.Errorf("health listen %s: %w", cfg.Local.Listen.Health, err)
	}
	return serve(ctx, logger, probes, healthLn, append([]component{f}, parts...))
}
```

**逐行看 `run()`：**
- **`local.Migrate` 顺序**：先执行单机目录的迁移（`local/directory/migrations`），再执行 Foundry 业务表迁移（`store/migrations`），这样托管版和单机版共用一套 `store/`。
- **`append([]component{f}, parts...)`**：故意把对外前端 `f` 放在切片**索引 0**，后面依次是 `foundry-read` 和各个 Worker——紧接着在 `serve()` 里逆序关闭时，Worker 就会先停、前端最后停！
- **失败清理**：`buildWorkers` 或 `net.Listen` 失败时主动 `_ = f.Stop(ctx)`，防止前面已经建好的前端监听器和内部 `bufconn` 泄漏。

紧接着实现 `openDB`（依然在 `backend/cmd/foundry/run.go`）：

<!-- implement: foundry-openDB -->

```go
func openDB(ctx context.Context, dsn string) (*sql.DB, error) {
	mc, err := gomysql.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse db.dsn: %w", err)
	}
	// Times scan as time.Time; parameters are interpolated, so statements
	// run on the text protocol; and an UPDATE reports the rows it matched,
	// so a guarded write that changes nothing is not taken for a missing
	// row.
	mc.ParseTime, mc.InterpolateParams, mc.ClientFoundRows = true, true, true
	connector, err := gomysql.NewConnector(mc)
	if err != nil {
		return nil, fmt.Errorf("configure mysql: %w", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)
	// The database may still be starting: wait for it a while.
	for attempt := 1; ; attempt++ {
		pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err = db.PingContext(pingCtx)
		cancel()
		if err == nil || attempt == 30 || ctx.Err() != nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	return db, nil
}
```

**逐行看 `openDB()`（避开一个极隐蔽的 MySQL 大坑）：**
- **`mc.ClientFoundRows = true`**：默认情况下，MySQL 对 `UPDATE ... SET lease_until=? WHERE id=? AND lease_owner=?` 返回的是**值发生变化的行数**！如果续约在同一毫秒内重复执行，`lease_until` 值没变，MySQL 返回 `RowsAffected() == 0`——你的 Worker 就会误以为租约被抢走而把正常任务自杀掉！打开 `ClientFoundRows` 后，只要 `WHERE` 命中了该行，返回值就一定是 `1`。
- **启动等待循环（最多 30 次 × 1 秒）**：容器编排里 MySQL 刚拉起时可能还差几秒才就绪，每次 `PingContext` 单独套 `10s` 超时，避免单次半开连接把启动永远卡死。

最后实现 `serve`（`backend/cmd/foundry/run.go`），把第 2 章里单 Worker 的启停逻辑升级为完整的多组件 `errgroup` + 逆序优雅停机：

<!-- implement: foundry-serve -->

```go
func serve(ctx context.Context, logger *slog.Logger, probes *probes, healthLn net.Listener, parts []component) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", probes.LivenessHandler())
	mux.HandleFunc("/readyz", probes.ReadinessHandler())
	mux.Handle("/metrics", promhttp.Handler())
	healthSrv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	eg, egCtx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		if err := healthSrv.Serve(healthLn); !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("health: %w", err)
		}
		return nil
	})
	for _, p := range parts {
		eg.Go(func() error {
			logger.Info("started", "part", p.Name())
			if err := p.Start(egCtx); err != nil && !errors.Is(err, context.Canceled) {
				return fmt.Errorf("%s: %w", p.Name(), err)
			}
			return nil
		})
	}
	probes.markReady()
	logger.Info("foundry ready")

	<-egCtx.Done()
	logger.Info("foundry shutdown", "reason", egCtx.Err())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	for i := len(parts) - 1; i >= 0; i-- {
		if err := parts[i].Stop(shutdownCtx); err != nil {
			logger.Error("stop", "part", parts[i].Name(), "err", err)
		}
	}
	_ = healthSrv.Shutdown(shutdownCtx)
	if err := eg.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
```

**逐行看 `serve()`：**
- **健康/指标监听独立隔离**：`/healthz`、`/readyz`、`/metrics` 挂在独立的 `healthLn`（`127.0.0.1:8083`），绝不暴露在面向外部 Agent 的 `8081` 端口上。
- **`for i := len(parts) - 1; i >= 0; i--` 逆序关闭**：先把所有后台 Worker 停干净（让在途同步/加载优雅退回队列），再停 `foundry-read`，最后停 `parts[0]` 前端！

## 11.7 本章验收（运行你亲手总装的生产级 `cmd/foundry`！）

从第 2 章一路演进到第 10 章的学习版 `cmd/foundry/main.go`，在本章运行 `steps.py support 11 "$LEARN"` 并手写完 `main`/`run`/`openDB`/`serve` 后，已正式升级为**原项目的完整生产总装二进制 `cmd/foundry`**！我们分三步在 `$LEARN` 中独立验收：

### 第一步：实测生产 `cmd/foundry` 的离线密钥初始化与幂等防覆盖（`init-secrets`）

```bash
cd "$LEARN/backend"
go build -o /tmp/foundry-prod ./cmd/foundry

# 1) 首次运行 init-secrets：离线生成 4 个 0400 密钥文件（site-token / s3-secret / mysql-password / connector-key）
rm -rf /tmp/foundry-sec
/tmp/foundry-prod init-secrets --dir /tmp/foundry-sec
ls -la /tmp/foundry-sec
KEY1=$(cat /tmp/foundry-sec/connector-key)

# 2) 故意传入不同的环境变量再跑一次：必须打印 "kept the stored secret" 且 connector-key 纹丝不动！
FOUNDRY_CONNECTOR_KEY="AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=" \
  /tmp/foundry-prod init-secrets --dir /tmp/foundry-sec
KEY2=$(cat /tmp/foundry-sec/connector-key)
test "$KEY1" = "$KEY2" && echo "IDEMPOTENT OK: connector-key preserved!"

# 3) 验证非法子命令返回退出码 2
/tmp/foundry-prod unknown-cmd; echo "UNKNOWN CMD EXIT: $?"
rm -rf /tmp/foundry-sec /tmp/foundry-prod
```

预期输出：
- 第一次生成 4 个权限为 `-r--------`（`0400`）的文件；
- 第二次打印 `WARN kept the stored secret; the variable that differs from it is ignored`，且 `IDEMPOTENT OK: connector-key preserved!`；
- 非法子命令立即打印 `foundry: unknown command "unknown-cmd"` 并返回退出码 `2`。

### 第二步：验证四层评测实现与生产总装单测

```bash
cd "$LEARN/backend"
go build ./...
go test -v ./workers/foundry-ask-worker -run 'TestAssess|TestProbe'
go test -v ./workers/foundry-ontology-worker -run 'TestRevise'
go test -v ./api -run 'TestWorkflowInsights'
go test -v ./cmd/foundry -run 'TestServe|TestInitSecrets|TestBakedConfig'
```

重点观察这 4 组测试真实跑通了什么：
- **`TestAssess` & `TestProbe`**：LLM-as-a-Judge 用例评估重试状态机，以及 5 角色（Draft/Extract/Ask/Agent/Heal）活体探针；
- **`TestRevise`**：实景图规则干跑预览（`DryRun` 不写定义、违规自动 `ReviseRefused`）；
- **`TestWorkflowInsights`**：5 阶段价值漏斗统计；
- **`TestServe` & `TestInitSecrets` & `TestBakedConfig`**：真实验证 `serve()` 逆序关闭组件顺序、健康端口独立隔离、以及 `init-secrets` 权限与防覆盖。

### 第三步：（可选）与原仓库逐字节对齐检查

```bash
python3 "$UPSTREAM/guide/tools/steps.py" check 11 "$LEARN"
```

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| `steps.py support 11` 后提示冲突或残留旧骨架路由 | 手动编辑了 `cmd/foundry/main.go` 且未让第 11 章接管 | 第 11 章用真实生产 `cmd/foundry/*` 整体替换第 2–10 章演进的 `cmd/foundry/main.go`，确保只保留 `main` 等 4 处实现 |
| `TestServe` 报关闭顺序不符 | `serve()` 里循环写成了正序 `0 → len-1` | 必须逆序 `for i := len(parts) - 1; i >= 0; i--`（先停 Worker，最后停前端） |
| `openDB` 连真实 MySQL 后续约误报 `lease lost` | 漏设 `mc.ClientFoundRows = true` | 检查 `cmd/foundry/run.go` 中 `openDB` |

至此，全部 **60 个核心后端生产函数（2,447 行真实源码）** 已经全部手写填回并通过实战验收与单测，整个 `backend/` 与原项目固定提交逐字节一致！下一章（第 12 章），我们用 `steps.py support 12` 直接复制复用前端与 `agent-host/`，合拢成与原项目固定提交逐字节一致的完整全栈项目，并完成最终整仓验收！
