# 第 12 章：质量评测、全栈合拢与最终验收

**上一章留下的问题**：第 11 章已经能通过 Ask 吐出自然语言答案，但如果系统只说一句“Brightmoor 想减到 80 席，提前 30 天通知”，你怎么确定它没有把“客户的续约愿望（80 席）”错当成“当前已生效的付费席位（120 席）”？又怎么确定它引用的“30 天”是合同第 1 页的通知条款，而不是同一页上那句“发票逾期 30 天”？放眼整个企业工作流，管理者更需要一份量化仪表盘：**哪些工作流真的用上了本体？评测结论是“有帮助”还是“有遗漏/自相矛盾”？**

此外，为了让前面 11 章保持极简聚焦，我们把重复的连接器驱动、完整配置、全套配套测试、契约文件和前端站点留到了最后——本章将一键合拢成与固定提交 `9ffd68f0de6a686930e7ea85485f28dc1ad9cab8` **逐字节一致的完整全栈工程**！

## 由外往里改：本章在全局中的位置

```text
业务工作流运行结束（含第 9 章 ReadFoundryGraph 与第 11 章 AskFoundryQuestion 记下的调用轨迹）
    │
    ▼
foundry-ask-worker (assessor) ──► attempt()
                                    ├─► 空调用 run（len(Calls)==0）直接 Skipped（$0 费用！）
                                    ├─► 月度评测预算检查 + 契约版本等待（不耗 MaxAttempts）
                                    └─► gRPC Agent.Assess（LLM-as-a-Judge 逐条声明打标：supported/unsupported/contradicted）
                                              │
                                              ▼
api/workflow_insights.go ───────► insightTotals() ──► 5 阶段价值漏斗（Runs → Used → Assessed → Helped + 缺口分类）

全栈合拢: step support 12 ─► 恢复全部驱动/配置/前端/契约 ─► step audit 12 + step check 12 + go build/vet
```

## 本章任务卡

| 维度 | 说明 |
| --- | --- |
| **要解决什么** | 建立可证伪的业务事实验证方法与生产级工作流自动评测/价值漏斗统计，并将学习工程收敛为与固定提交逐字节一致的完整全栈项目 |
| **要实现什么** | 动手实现 2 个函数（均为固定提交）：`foundry-ask-worker.assessor.attempt`、`api.insightTotals` |
| **要调用什么** | `ontologyagent.Client.Assess` / `DecodeAssessResult`、MySQL `SumFoundryWorkflowAssessmentSpend`、全仓 `steps.py audit/check` + `go vet` |
| **为什么这样做** | ① 评测本身要花模型费，必须拦截空调用 run 与月度超额预算，并对旧版 Agent 宽容等待不扣重试次数；② 统计漏斗把“运行总数 / 实际调用本体的次数 / 完成评测次数 / 真正有帮助次数”和“每条声明的支撑度”拆开看，彻底杜绝虚荣指标 |

在同一个学习目录执行准备命令，查看本章需要动手填写的位置：

```bash
step support 12 "$LEARN"
step files 12
```

## 12.1 走一遍：给 Brightmoor 续约答案找三个可以证伪的硬依据

回到第 1 章开头的问题，任何一份合格的业务答案都必须能经受下面三项可证伪核验——漏掉证据、把客户愿望当成已生效订阅、或者引错同页条款，全部算作缺项：

| 答案中的关键判断 | 权威核验位置 | 这项核验能抓出什么错误 |
| --- | --- | --- |
| 当前付费席位是 **120 席**，到期日 2026-11-30 | `ACC-1023 → SUB-2028` 的 `subscriptions.seats` 与 S3 快照 | 把电话里的减席愿望误当成已生效合同 |
| 客户希望续约时减到 **80 席** | `Brightmoor renewal call 2026-10-21.md` 的请求段 | 把数据库行误引为客户口头诉求 |
| 书面通知至少提前 **30 天**（纪要折算为 10 月 31 日） | 订单合同 PDF 第 1 页条款 1、2 与纪要的 Notice 段 | 误引同一页上“发票逾期 30 天”的无关条款 |

现在直接用你前面几章沉淀下来的真实数据库、S3 快照、WASM PDFium 读取器和纪要原文跑一遍端到端核验：

```bash
db exec -T postgres psql -U acme -d acme -c \
  "SELECT a.account_id,a.name,s.subscription_id,s.seats,s.current_term_end FROM accounts a JOIN subscriptions s USING (account_id) WHERE s.subscription_id='SUB-2028'"
go -C "$LEARN/backend" test -count=1 -v "$LAB/snapshot_test.go"
export ACME_PDF="$LEARN/backend/sample/acme/Brightmoor Facilities order form.pdf"
go -C "$LEARN/backend" test -count=1 -v "$LAB/contract_test.go"
rg -n '120 seats to 80|31 October' "$LEARN/backend/sample/acme/Brightmoor renewal call 2026-10-21.md"
```

## 12.2 从一项工作流运行进入生产评测：`assessor.attempt` 与 `insightTotals`

在真实生产中不可能全靠人工逐条查 SQL 和 PDF，Foundry 在 `workers/foundry-ask-worker/assess.go` 里内置了自动化裁判流水线（`assessor.tick → run → attempt`）：收集某次 workflow 运行的输入、输出、第 9/11 章记录的全部读/问轨迹以及对应 `load` 的本体定义，送给 Agent 的 `Assess` 接口逐条打标；再由 `api/workflow_insights.go` 中的 `insightTotals` 聚合成面向管理者的价值漏斗！

在 `backend/workers/foundry-ask-worker/assess.go` 实现 `attempt`，在 `backend/api/workflow_insights.go` 实现 `insightTotals`：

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

**逐行看 `assessor.attempt` 与 `insightTotals`：**
1. **`len(request.Calls) == 0` 直接 `Skipped`（零成本）**：如果某次业务工作流自始至终没调过一次本体读或问，没有可评内容，立刻跳过省掉全部评测费用。
2. **滚动升级友好（`waitForAgent`）**：当后台刚升级新后端、而旁路 Ontology Agent 容器还没来得及升级（契约版本不匹配或返回 `Unimplemented`）时，用 `waitForAgent` 等待升级且**不消耗 `MaxAttempts`**！
3. **无论成功还是 `result.Failure != ""` 都记下 `spentNow`（美元微元）**：确保工作区月度预算统计精确无漏账。
4. **`insightTotals` 的单 run 缺口去重（`named := map[string]bool{}`）**：如果某次运行里出现了 3 个同类型的缺口，按“受影响的运行次数”计作 `1` 而不是 `3`，并按固定枚举顺序输出 `Verdicts` 和 `GapKinds`，让前端图表顺序完全稳定！

运行评测与本体修订干跑（`reviser.run` 拦截未评测规则）的核心单测——打开 `TestAssessorAssessesARun` 时特别留意 `requestID`、版本定义和被计入的调用类型：

```bash
go -C "$LEARN/backend" test -count=1 ./workers/foundry-ask-worker -run 'Test(AssessorAssessesARun|AssessCallsAreTheContractsShape)$'
go -C "$LEARN/backend" test -count=1 ./workers/foundry-ontology-worker -run '^TestRevisionRefusesUnevaluatedRules$'
```

## 12.3 把完整工程与固定源码合拢，完成最终整仓验收

前面 10 章逐次引入了核心服务与 worker；本章运行 `step support 12 "$LEARN"` 后，剩余的全部连接器驱动、完整配置、配套测试、JSON Schema 契约、前端站点与 mock 都已合拢到位。最后再回读一遍 `cmd/foundry/run.go` 里的 `run → newFront / buildWorkers → serve`：现在里面每一行构造器，你都已经亲手从外往里走过一遍！

执行最终四项整仓核验（**请务必先执行 `step check 12 "$LEARN"` 再安装前端 `node_modules`，避免构建产物影响严格文件比对**）：

```bash
step audit 12
step check 12 "$LEARN"
go -C "$LEARN/backend" build ./...
go -C "$LEARN/backend" vet ./...
```

预期结果：
- `step audit 12` 校验全部 11 个实践章节（02～12）共 **43 处手写与跟读代码片段**全部通过；
- `step check 12 "$LEARN"` 与固定提交 `9ffd68f0de6a686930e7ea85485f28dc1ad9cab8` 全部 **1,754 个文件**逐字节匹配；
- 完整后端 `go build ./...` 与 `go vet ./...` 零报错、零警告！

> **可选：前端站点与全栈 E2E 复验**
> - 重新启动完整后端时继续载入 `$LAB/foundry.env`，保持 `HELIX_FOUNDRY__AI__DEFAULT__PROVIDER=none`；
> - 在 `$LEARN` 下使用项目指定的 Node 24 与 pnpm 执行 `pnpm install --frozen-lockfile`、`pnpm typecheck`、`pnpm lint`、`pnpm test`、`pnpm e2e`（Playwright 使用产品 mock 验证 UI 行为）；其中 `pnpm e2e tests/e2e/sample.spec.ts --project=hosted` 专门演练 Acme 端到端跨页面回放（新建工作区 → 接库 → 上传 → 生成 → 加载 → 问答 → 刷新续看）；
> - Go 全套数据库集成测试配置见 `backend/compose.test.yaml`。

## 12.4 实战排障速查：出错时，从丢失的第一个结果查起

| 已有结果 | 缺少的下一步结果 | 优先排查路径（对应章节） |
| --- | --- | --- |
| 能发现 6 张表和主外键 | 重启后查不回连接器 | 比对工作区 ID、MySQL 库名与保存的 `$LAB/connector-id`（第 3 章） |
| 已有连接和同步任务号 | S3 里没有表快照 | 查 `sync.status/error`、`foundry-sync-worker` 认领日志与对象存储健康状态（第 4 章） |
| 数据未改却每次重写全部快照 | `s3_key` 每次变化 | 检查 `publishFull` 的 `ContentDigest` 比较与 `TouchConnectorTable` 早退分支（第 5 章） |
| 快照和文档集都已存在 | 拿不到可加载版本 `versionId` | 查 generation 钉死的输入表、`TableSourceID` 与 `LoadRefusal` 拒绝原因（第 7～8 章） |
| `load` 已受理并返回 ID | 图里读不到数据 | 查 graph job 阶段、钉死的对象位置、租约围栏与外部 Ingest 服务（第 8～9 章） |
| 图能读，问答缺证据或越权 | 引用打不开或权限范围不对 | 查问题绑定的 `loadId`/`versionId`、调用者 `Visibility` 与 `still.within(held)` 复验（第 9～11 章） |

恭喜你走完全部 12 章！现在，从浏览器里一次点击开始，你可以顺着每一条标识（`connectorId → syncId → setId/documentId → versionId → loadId → questionId`），把每一张表由谁写入、哪段代码负责校验和防错、下一步由谁消费全部讲得清清楚楚。前端样式、登录、计费和其余连接器驱动可在需要时按[源码覆盖表](appendix-b-coverage.md)直接对照源码阅读。

[上一章 · 业务层召回、多轮问答与外部集成](11-business-recall.md)

[返回指南目录](README.md)
