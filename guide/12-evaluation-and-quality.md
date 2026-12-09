# 第 12 章：质量评测、全栈合拢与最终验收

“Brightmoor 要减到 80 席”只回答了一部分。终章把用户问题、一次运行实际用到的版本和引用放到一起。先证明业务事实，再看 Foundry 怎样记录一项使用任务是否得到帮助。

在同一个学习目录执行 `step support 12 "$LEARN"`，用 `step files 12` 查看编辑位置。

## 12.1 给业务答案找三个可以证伪的依据

| 答案中的判断                                 | 核验位置                                         | 会被发现的错误                 |
| -------------------------------------------- | ------------------------------------------------ | ------------------------------ |
| 当前购买 120 席                              | `ACC-1023 → SUB-2028` 的 `subscriptions.seats`   | 把愿望写成已生效的订阅         |
| 希望续约时减到 80 席                         | `Brightmoor renewal call 2026-10-21.md` 的请求段 | 把数据库行误引为客户原话       |
| 书面通知至少提前 30 天，纪要给出 10 月 31 日 | 订单合同第一页条款 1、2，纪要的 Notice 段        | 误引同页“发票逾期 30 天”的条款 |

```bash
db exec -T postgres psql -U acme -d acme -c \
  "SELECT a.account_id,a.name,s.subscription_id,s.seats,s.current_term_end FROM accounts a JOIN subscriptions s USING (account_id) WHERE s.subscription_id='SUB-2028'"
go -C "$LEARN/backend" test -count=1 -v "$LAB/snapshot_test.go"
export ACME_PDF="$LEARN/backend/sample/acme/Brightmoor Facilities order form.pdf"
go -C "$LEARN/backend" test -count=1 -v "$LAB/contract_test.go"
rg -n '120 seats to 80|31 October' "$LEARN/backend/sample/acme/Brightmoor renewal call 2026-10-21.md"
```

这里能直接核对的是确定的业务事实。如果外部引擎提供了答案，再逐项核对它返回的 load、源行或文档引用；漏掉证据、混淆当前与未来都应计作缺项。

## 12.2 从一项使用任务进入评测

在 `workers/foundry-ask-worker/assess.go` 读 `assessor.tick → run → attempt`。被评估的对象是一项 workflow 的一次运行。`request` 收集输入、输出、调用记录，以及它实际读取的 load 对应的本体定义。模型给出结论后，worker 验证结果，再记录已完成、可重试或失败的状态。`GetFoundryWorkflowInsights` 汇总这些记录，区分真正调用过本体与没有调用的运行。

<details>
<summary>workers/foundry-ask-worker/assess.go · (a *assessor) attempt（动手实现，固定提交）</summary>

<!-- implement: backend/workers/foundry-ask-worker/assess.go -->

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

</details>
<details>
<summary>api/workflow_insights.go · insightTotals（动手实现，固定提交）</summary>

<!-- implement: backend/api/workflow_insights.go -->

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

</details>

`TestAssessorAssessesARun` 的夹具问的是 Globex 的续约，记录的是 `helpful` 和一项遗漏。打开该测试，特别核对 `requestID`、定义版本和被计入的调用类型。它证明评测数据的组装和写回。修改本体的独立评测在 ontology worker 的 `reviser.run`，它还检查规则是否全部评估过。

```bash
go -C "$LEARN/backend" test -count=1 ./workers/foundry-ask-worker -run 'Test(AssessorAssessesARun|AssessCallsAreTheContractsShape)$'
go -C "$LEARN/backend" test -count=1 ./workers/foundry-ontology-worker -run '^TestRevisionRefusesUnevaluatedRules$'
```

## 12.3 把完整工程与固定源码合拢

前几章逐次加入的是产品的服务和 worker。本章恢复其余驱动、完整配置和配套测试，同时补齐前端、mock 和契约。沿 `cmd/foundry/run.go` 最后读一次 `run → newFront / buildWorkers → serve`：这里能找到先前逐一运行过的构造器。同一 `main.go` 仍是普通启动和 `init-secrets` 的入口。

```bash
step audit 12
step check 12 "$LEARN"
go -C "$LEARN/backend" build ./...
go -C "$LEARN/backend" vet ./...
```

`check` 逐文件核对固定提交，包括核心 Go 文件；请先做源码核对，再生成前端依赖与构建产物。用自己的后端再启动一次时继续载入 `$LAB/foundry.env`，保持 `HELIX_FOUNDRY__AI__DEFAULT__PROVIDER=none`。要验证站点本身，从 `$LEARN` 使用项目指定的 Node 和 pnpm 版本，执行 `pnpm install --frozen-lockfile`、`pnpm typecheck`、`pnpm lint`、`pnpm test`、`pnpm e2e`。Playwright 使用产品 mock，验证页面行为；Go 集成测试另需要独立测试数据库，配置见 `backend/compose.test.yaml`。

完整前端还带有一次跨页面的 Acme 回放。`tests/e2e/sample.spec.ts` 从新工作区进入样例，连接数据库、上传文档、生成、加载，直到第一次问答；重新打开页面后应从已有记录继续。运行 `pnpm e2e tests/e2e/sample.spec.ts --project=hosted` 可以专看这条路径。它使用 Playwright 的 mock 后端。与前面直接查询 MySQL、读快照和解析 PDF 的结果合看，就能判断是 UI 传错了标识，还是后端没有产生预期数据。

## 12.4 出错时，从丢失的第一个结果查起

| 已有结果           | 缺少结果             | 从哪里定位                                                      |
| ------------------ | -------------------- | --------------------------------------------------------------- |
| 能发现六张表       | 重启后找不到连接     | 比对工作区、MySQL 数据库和保存的连接 ID                         |
| 有连接和同步任务   | 没有表快照           | 查 `sync.status/error`、worker 领取日志和 S3 对象写入           |
| 快照和文档集都存在 | 没有可加载版本       | 查 generation 的输入表、来源标识，以及 `LoadRefusal` 返回的原因 |
| load 已受理        | 没有可读图           | 查 graph job 阶段、固定的对象位置和外部 Ingest 服务             |
| 图能读，问答缺证据 | 引用打不开或范围不对 | 查问题使用的 load、版本和调用人的来源权限，再核对原文           |

最终可以从一次页面操作一直讲到那条状态记录由谁写入、下一步由谁读取。前端样式、登录、计费和其余驱动可在需要时阅读。[源码覆盖表](appendix-b-coverage.md)

[上一章 · 业务层召回、多轮问答与外部集成](11-business-recall.md)

[返回指南目录](README.md)
