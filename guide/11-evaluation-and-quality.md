# 第 11 章：怎么评测——六层生产级评测与质量门禁体系

**上一章留下的问题**：数据接进来了、本体建好了、图谱写进 HelixDB 了、外部 Agent 和看板也能召回了。但没有评测体系的 AI + 知识图谱平台等于蒙眼狂奔：
1. 外部客服 Agent 或自动化工作流调用我们的图谱跑完一个用例（Use Case）后，怎么自动逐句核验它最终回答里哪些断言有图谱支撑、哪些自相矛盾、本体缺了什么类型或关系？
2. 怎么把过去 30–90 天成百上千次运行聚合成老板一眼能看懂的 **5 阶段价值漏斗（Started → Finished → Used → Assessed → Helped）** 与缺口分布？
3. 业务同学想手工修改一条 Datalog 规则，怎么在不改动生产图谱的前提下，直接挂着线上当前 Load 实测新规则并输出 `EvidenceCard`？
4. 用户在设置里接入自部署的 Ollama、vLLM 或企业 OpenAI 兼容网关，怎么提前活体探测 5 个模型角色的工具调用、JSON Schema 严格度和 Ollama 模型 Digest 漂移？

> **先坦诚交代边界**：本仓库（`helix-foundry`）内部**没有**存放离线黄金问答评测集，Rust `ontology-agent` 引擎源码也位于独立仓库。本项目把评测直接做进了生产控制面、契约层和审核队列里，形成了 **6 层生产级评测与质量门禁体系**。

**本章的做法**：亲手实现其中最核心的 **4 个后端评测生产函数**（LLM-as-a-Judge 裁判执行、5 阶段价值漏斗聚合、5 角色模型活体探针、实景图 `ReviseEval` 评估），并完整梳理前端审核队列 1/10 分层随机抽样 + 5% 双盲复核（服务端核验函数 `foundryFactQuote` 已在第 9 章实现）、三臂噪声标定门禁 `Check`（`contract/ontology_agent/check_result.json`）以及双向契约回归测试。

```text
先看哪一层要改（第 11 章 4 个手写单元）：
backend/workers/foundry-ask-worker/assess.go   → (*assessor).attempt   LLM-as-a-Judge 用例评估（0 调用短路 + 月度预算 + Assess RPC）
backend/api/workflow_insights.go               → insightTotals         聚合 5 阶段价值漏斗、五级 Verdict、断言支撑与缺口分布
backend/workers/foundry-ask-worker/probe.go    → (*prober).probe       5 角色能力活体探针 + Founder 独立工具链检查
backend/workers/foundry-ontology-worker/revise.go → (*reviser).run     挂载当前 Load 只读代理干跑 Datalog 规则并生成 EvidenceCard
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 在真实生产环境持续量化“用例召回价值、抽取无偏精度、本体修改收益、自愈噪声底噪与模型能力基线” |
| **要实现什么** | `assess-attempt`、`api-insightTotals`、`probe-probe`、`revise-run`（4 个生产函数） |
| **要调用什么** | `Agent.Assess`、`Agent.Probe`、`Agent.Revise`、`llm.CheckTools`、`graphproxy.ReadProxy`、JSON Schema 双向校验 |
| **为什么这样做** | 把评测从“上线前偶尔跑一次的离线脚本”升级为内嵌在每次用例运行、每次审核、每次本体修订和每次模型切换里的自动化门禁 |

## 11.1 准备本章工作区

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 11 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 11 | grep "^edit"
```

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

## 11.6 本章验收

```bash
cd "$LEARN/backend"
go build ./...
go test ./workers/foundry-ask-worker -run 'TestAssess|TestProbe'
go test ./workers/foundry-ontology-worker -run 'TestRevise'
go test ./api -run 'TestWorkflowInsights'
python3 "$UPSTREAM/guide/tools/steps.py" check 11 "$LEARN"
```

至此，全部 **60 个核心后端生产函数（2,447 行真实源码）** 已经全部手写填回并通过编译与单测！下一章（第 12 章），我们用 `steps.py support 12` 直接复制复用前端与 `agent-host/`，合拢成与原项目固定提交逐字节一致的完整全栈项目，并完成最终整仓验收！
