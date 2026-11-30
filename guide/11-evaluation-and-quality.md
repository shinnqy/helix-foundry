# 第 11 章：怎么评测——六层生产级评测与质量门禁体系

**上一章留下的问题**：数据接进来了、本体建好了、图谱写进 HelixDB 了、外部 Agent 也能通过 MCP 和 HTTP 召回了。但在真实工程落地中，**没有评测的 AI + 知识图谱系统就是蒙着眼睛开飞机**：
1. 怎么知道外部 Agent 调了我们的图谱之后，最终答复到底是被图谱“真帮到了”，还是其实忽略了图谱甚至被图谱误导了？
2. 审核队列里人们只审“低置信度、有歧义”的卡片，如果只看这些卡片算准确率，会有严重的**选择偏差（Selection Bias）**——那些高置信度直接入图的事实，实际准确率到底是多少？
3. 改了一条 Datalog 规则，或者采纳了一条自愈建议修改了 Link 描述，怎么在上线前科学判断“新版本比老版本好”，而且不被 LLM 本身的**随机波动（Stochastic Noise）**骗过去？
4. 用户在设置里填了一个自定义 OpenAI 兼容服务器或本地 Ollama 模型，怎么提前测出它到底能不能稳定调工具、能不能严格输出 JSON Schema？

> **先坦诚交代边界**：在本仓库（`helix-foundry`）内部，**没有**存放离线黄金问答评测集（例如 `evals/golden.jsonl`），Rust 侧的 `ontology-agent` 引擎源码也位于独立仓库。但本项目直接在生产控制面、前端审核队列、契约层和 CI 里**原生内建了六层极其硬核的评测与质量门禁体系**——比单纯写一个离线评测脚本更具实战参考价值！

```text
先看六层评测覆盖了哪几个环节：
① 业务消费层评测  → AskWorker.Assess (LLM-as-a-Judge 逐句核验 Agent 用例运行 + 5 阶段漏斗洞察)
② 人工无偏抽样评测 → ReviewQueue 1/10 分层随机抽样 + 5% 双盲交叉复核 (review_labels.go)
③ 本体修改实时评测 → OntologyWorker.ReviseEval (基于当前真实图谱干跑 Datalog + EvidenceCard 门控)
④ 自愈草案三臂评测 → contract/check_result.json (Base Replay vs Base Fresh 测底噪 vs Draft + Shift 门禁)
⑤ 模型能力活体探针 → AskWorker.Probe + llm.CheckTools (5 角色工具调用/Schema/上下文/Digest 漂移)
⑥ 契约与全栈回归   → Ajv 2020-12 + Go jsonschema-go 双向校验 + 真实 Docker 全栈与真实 CLI 沙箱 E2E
```

## 本章任务卡

| | |
|---|---|
| **要解决什么** | 在没有静态离线数据集的生产环境里，持续量化“模型能力、本体质量、抽取精度、变更收益与业务召回价值” |
| **要实现什么** | `Assess` 异步裁判与漏斗洞察、`ReviewQueue` 分层随机抽样与 5% 双盲复核、三臂 `Check` 统计门禁原理、`Probe` 探针、双向 JSON Schema 契约测试 |
| **要调用什么** | `Agent.Assess`、`Agent.Revise`、`Agent.Probe`、`SHA-256` 确定性抽样、`foundryFactQuote` 服务端权威复核、`Ajv` / `jsonschema-go` |
| **为什么这样做** | 把评测从“上线前偶尔跑一次的手工活”变成“内嵌在每次编辑、每次审核、每次 Agent 调用里的自动化闭环”，让每一次本体迭代都有硬数据支撑 |

---

## 11.1 第一层：生产态 LLM-as-a-Judge 用例评估（`Assess` + 漏斗洞察）

**要解决什么问题**：你在公司里建了一个“客户续约分析”用例（Use Case，对应源码里的 `foundry_workflows`），外部客服 Agent 或自动化工作流（`automation`）每次处理工单时，都带着 `use_case_run_id` 调用 Foundry 的 Read / Ask / Upload 接口，最后提交自己的最终回答 `finish_use_case_run(answer)`。**怎么自动评判：我们的本体和图谱到底有没有帮到它？哪里帮了、哪里缺了？**

看本项目 `backend/workers/foundry-ask-worker/assess.go` 与 `contract/ontology_agent/assess_result.json` 的完整实现：

```text
外部 Agent / Automation 运行结束 (FinishFoundryWorkflowRun)
  │
  ▼
AskWorker.assessor.tick()（每次 tick 最多认领 assessPerTick=10 条，独立租约续约）
  ├─ 零成本短路：如果这次运行根本没调过图谱 (len(request.Calls) == 0) → 直接标 Skipped ($0！)
  ├─ 预算闸门：检查工作区本月评估花费 SumFoundryWorkflowAssessmentSpend，超月度上限则跳过
  ├─ 组装上下文：本次原始请求 + 该 run 记录的全部图谱访问记录（按 seq 编号的读取/提问结果）+ 最终回答 + 当时的本体版本
  ▼
调 Agent.Assess（用工作区的 Ask 模型做裁判，context 超限时自动裁剪并在 left_out[] 诚实标出被跳过的 seq！）
  │
  ▼
结构化评测报告 Assessment（落盘到 foundry_workflow_runs）：
  1. verdict（五级总评）："essential" | "helpful" | "marginal" | "unused" | "misleading"
  2. claims[]（逐句事实核验）：拆出回答里的每条关键断言：
     • text:    "Northwind 有 12,000 美元逾期账单"
     • support: "supported" | "unsupported" | "contradicted"
     • calls:   [2, 3]  ← 精确指出哪几次图谱调用支撑/反驳了这句话！
  3. gaps[]（本体缺口分类）：
     • kind: "missing_type" | "missing_link" | "missing_property" | "missing_data" | "wrong_data" | "other"
     • what: "本体缺少客户所在销售大区属性，导致无法按大区汇总"
     • calls: [4]
  4. suggestions[]（可执行改进建议）：直接指导下一轮本体迭代！
```

### 聚合洞察漏斗（`backend/api/workflow_insights.go`）

单次评估只是点，把过去 30～90 天（最多 `insightRuns = 5000` 次运行）聚合起来并与上一个周期对比，就能算出最直观的业务 ROI **五阶段漏斗**：

```text
Started (发起运行) → Finished (正常完成) → Used (调用了图谱) → Assessed (完成评估) → Helped (verdict ∈ {essential, helpful})
```

同时按 `normalizeIssue` 归并出现频率最高的 `gaps` 和 `suggestions`，并统计全局 `ClaimsSupported / ClaimsUnsupported / ClaimsContradicted`——老板一眼就能看到“图谱让回答支撑率从 71% 提到了 94%，当前排名第一的缺口是缺少 `Region` 实体”。

---

## 11.2 第二层：审核队列内建的分层随机抽样与 5% 双盲复核（无偏抽取精度评测）

**要解决什么问题**：这是所有知识图谱团队都会踩的统计学大坑——“怎么测出文档抽取流水线的真实准确率（Precision）？”
- 如果你只统计审核队列里人类点了 `release` vs `reject` 的比例，**结果是严重失真的**！因为进入审核队列的本来就是低置信度或有冲突的疑难杂症；而那些置信度 `0.95` 直接自动写进图谱的事实，根本没人看过，万一它们其实错了一半呢？
- 如果只让一个人标，又怎么知道标注标准靠不靠谱（标注者间一致性 Inter-Rater Agreement）？

本项目在 `src/web/areas/reviews/queue.ts` + `backend/api/review_labels.go` 给出了一个令人拍案叫绝的工程设计：**把无偏随机抽样与双盲交叉复核无缝织进日常审核队列！**

核心机制如下（全部可对照源码复现）：

文件：`web/reviews/sampling.ts`

<!-- file: web/reviews/sampling.ts -->

```ts
// 6 个核验置信度分桶（来自 src/web/areas/reviews/queue.ts）
export const BANDS = ["0.9", "0.8", "0.7", "0.6", "low", "none"] as const;
export type Band = (typeof BANDS)[number];

export const RANKED_PER_RANDOM = 9; // 每 9 张高优先级卡片，插 1 张随机评测卡片（1/10 切片！）
export const RECHECK_SHARE = 0.05;  // 5% 的随机槽位用于“双盲第二人复核”！

export function bandOf(confidence: number | null | undefined): Band {
  if (confidence == null || Number.isNaN(confidence)) return "none";
  if (confidence >= 0.9) return "0.9";
  if (confidence >= 0.8) return "0.8";
  if (confidence >= 0.7) return "0.7";
  if (confidence >= 0.6) return "0.6";
  return "low";
}

// 1. 分层抽样（Stratified Sampling）：
//    按 BANDS 轮询抽取（而不是纯均匀随机），保证哪怕 0.6 分桶样本很少，也能测出每个置信度区间的校准曲线！
// 2. 总体无偏（同时覆盖“已入图事实”和“被暂扣事实”）：
//    不仅从 FoundryReview 里抽，还直接从 HelixDB 的 FoundryEvidence 里按随机偏移抽已经自动入图的 QuoteCard！
// 3. 确定性伪随机：用 SHA-256(seed, ...) 算 hashUnit，刷新页面不会乱跳卡片，也防止审核员刷掉难审的卡。
export function interleaveWithEvalSlice<T>(ranked: T[], randomPool: T[]): T[] {
  const out: T[] = [];
  let rIdx = 0;
  for (let i = 0; i < ranked.length; i++) {
    out.push(ranked[i]);
    if ((i + 1) % RANKED_PER_RANDOM === 0 && rIdx < randomPool.length) {
      out.push(randomPool[rIdx++]);
    }
  }
  return out;
}
```

**服务端防篡改与双盲纪律（`backend/api/review_labels.go`）：**
1. **绝不相信前端传来的置信度和链接名**：当审核员对一张随机抽样卡片点了 `verdict = "right" | "wrong"` 时，`SettleFoundryReviewLabel` 后端会直接去 HelixDB 查 `FoundryEvidence`（`foundryFactQuote`）或 `FoundryReview`，**由服务端权威读取真实的 `link` 和 `confidence`** 再写入不可变的 `foundry_review_labels` 表！
2. **严格双盲 5% 复核**：前端从“其他用户（`DecidedByUserID != currentUser`）已经标过的随机卡”里按 5% 概率抽一张，**隐藏前一个人的答案**重新展示给第二位审核员；后端强制每人每条声明只能标一次。
3. **自动产出校准报表（`precision()`）**：
   - 分桶准确率：立刻看出“置信度 `0.9+` 桶真实准确率 97%，`0.7` 桶掉到了 74%”——这直接告诉你自动放行阈值该调高还是调低！
   - 复核一致率（Agreement Rate）：如果两个审核员对同一批卡片的一致率只有 65%，说明不是 LLM 笨，而是你们团队自己对这条 `Link` 的业务定义（`description`）写得模棱两可！

---

## 11.3 第三层：本体变更实时评估（`ReviseEval`）与证据门控

第 5 章我们已经见过 `ReviseEval`：每当起草草案或手工修改本体规则/约束时，引擎都不会拍脑袋放行，而是绑定当前线上 Load（只读 `ReadProxy`）实测每一条规则和约束的 `EvidenceCard`：
- 统计 `subjects`（被测实体总数）、`instances`（命中数）、`confirmed`、`contradicted`、`violation_rate`、`failure_rate_bound`（统计置信上界）和具体 `counterexamples`（反例列表）。
- 给出硬裁决 `verdict = "rule" | "warn" | "refused"`：如果样本覆盖不足（`unmeasured`），约束会被降级封顶为 `warn`，而缺乏数据行支撑的规则直接被 `refused`！

---

## 11.4 第四层：自愈草案的三臂统计评测门禁（`Check` / `check_result.json`）

这是整个 `contract/ontology_agent/`（`4.26.0`）里最前沿、最值得学习的评测设计！（当前已锁定在 `contract/ontology_agent/check_result.json` 契约中，供下一层全自动自愈门禁使用。）

**思考一个经典难题**：
假设自愈审计建议你在本体里新增一条关系 `partnered_with`，或者修改了 `promised_to` 的描述文本。你拿 50 份文档跑了一遍旧本体（A），又跑了一遍新本体（B），发现 `promised_to` 的抽取数量从 40 条变成了 37 条，少了 3 条。
**问题来了：少掉的这 3 条，是因为你改坏了本体，还是仅仅因为 LLM 同一个 Prompt 重跑两次本来就有 ±3 条的随机波动？**

传统两臂 A/B 评测根本分不清“真实退化”和“模型随机噪声”！

看 `contract/ontology_agent/check_result.json` 怎么用 **三臂评测（Three-Arm Evaluation: A_replay / A_fresh / B_draft）** 科学解决它：

```text
在同一批文档和采样行上同时跑三个臂（Arms）：
  • Arm 1: base_replay  —— $0 重放老版本已经存好的 S3 抽取制品（线上现状基线）
  • Arm 2: base_fresh   —— 用老版本重新调一次 LLM（测出老版本自身的随机波动底噪 Noise Floor！必要时再补跑 more_fresh）
  • Arm 3: draft        —— 只针对受新草案影响的调用重跑 LLM

对比三臂后，Check 输出四项决策依据：
  1. gate：           明确裁决这份草案能否放行给人类审批（同时受 max_usd 预算保护）
  2. shifts[]：       按损失从大到小列出每条边上的事实漂移（例如新加一条 Link 允许合法“分流”相邻 Link 的事实，但绝不允许把无关 Link 的事实打掉）
  3. exempt_conflicts：老版本原本拒载的新映射中发生的实体冲突（防止新映射配错键把不同客户静默合并，专门高亮给审批人看！）
  4. card + 6 类统计 Advisory：
     如果草案改的是某条 Link 的 description（语义描述），无论指标多漂亮，强制弹出人类确认卡：
     "Does this link still mean what it meant?"
     并附上 6 种统计提示（couldnt_detect 样本量不够检出退化、own_words_fell、own_words_rose、target_held、moved、other_reports_moved）！
```

**记住这个思想**：哪怕你在自己的项目里自己写评测脚本，**在做任何涉及 LLM 抽取的 Prompt / Schema A/B 评测时，一定要把 Baseline 至少重跑一次（A vs A' vs B）量出底噪**，否则你优化来优化去全是在拟合随机数！

---

## 11.5 第五层：模型能力活体探针（`Probe` + `llm.CheckTools`）

**要解决什么问题**：企业客户常常接入自己部署的 vLLM / Ollama / Azure OpenAI / 第三方兼容网关。很多开源模型标称“支持 OpenAI 接口”，但一跑 Foundry 就挂——有的不支持严格 JSON Schema，有的调不了工具，有的 Ollama 默认把上下文悄悄截断在 4096 而不报错，有的管理员在后台悄悄 `ollama pull` 把模型镜像换了版本！

本项目在 `backend/workers/foundry-ask-worker/probe.go` 和 `backend/agent/llm/check.go` 实现了一套配置生效前的**活体能力探针**：
1. **五角色逐一实测（`Agent.Probe`）**：对配置的 `draft`、`ask`、`extract`、`verify`、`title` 五个模型角色分别发起极轻量的真实调用，精准诊断出具体缺陷码：
   - `tools_rejected` / `tool_call_missing`（拒接工具或假装调用）
   - `schema_rejected` / `json_invalid`（严格结构化输出失败）
   - `context_too_small`（上下文窗口小于最低要求）
   - `unpriced`（不在内置价格表且未配置费率）
   - `model_changed`（记录 Ollama 的 `sha256` Digest，防止模型在不知情下漂移！）
2. **Founder 独立线缆测试（`llm.CheckTools`）**：额外在 Founder 助手自己的 SDK 链路上测一遍工具调用（最多 3 次回复内必须成功发出一次工具调用），结果写进 `probe_report.assistant`——失败不阻断 Ontology 主链路，但会清晰拒绝 Founder 对话并说明原因。

---

## 11.6 第六层：契约双向校验与全栈真实回归（CI 守护神）

最后一层评测守护的是**跨语言演进不腐化**（Go 后端 + Rust Sidecar + TypeScript 前端 + Mock WFE）：

1. **单一真相源 + 双向 Schema 校验**：
   - 11 份 JSON Schema（`read_request`、`read_result`、`ask_request`、`ask_event`、`ask_result`、`turn_result`、`audit_result`、`assess_result`、`check_result`、`probe_result`、`catalog`）同时存放在 `contract/ontology_agent/` 与 `backend/pb/proto/ontology_agent/v1/schema/`，`tests/unit/contract-parity.test.ts` 逐字节断言两者 100% 相等！
   - 前端侧用 **Ajv 2020-12**（`mock/agent-contract.ts` + `tests/unit/agent-contract.test.ts`）把 SPA 生成的每一条 Read 请求和 Mock 返回的每一份回答都过一遍 Schema；后端 Go 侧用 **`google/jsonschema-go`**（`backend/ontologyagent/contracttest/`）校验所有后端测试与运行期读结果。只要契约改了一个字段，CI 立刻红灯！
2. **全栈真机回归（`tests/stack/run.sh`）**：
   一键在 Docker 里从零拉起全新构建的 `foundry` + `site` + `ontology-agent` + `MySQL` + `SeaweedFS` + `HelixDB` + `Acme Postgres`，支持 `FOUNDRY_STACK_MODELS=1`（接真实 Claude 跑完“上传 → 建模 → 加载 → 问答”）和 `FOUNDRY_STACK_OLLAMA=1`（本地 Ollama 实测）。
3. **对抗性沙箱实测（`agent-host/test/real-{claude,codex}.test.ts`）**：
   甚至专门针对真实 `claude` 和 `codex app-server` 写对抗测试——故意在测试环境的 `/etc/codex/managed_config.toml` 里埋下“强制打开 Shell 和 `approval_policy=never`”的恶意配置，验证 `agent-host` 的 `config/read` 读回校验能否 100% 识别并 fail-closed 拒跑！

### 走一遍：如果你自己从零实现这套评测，最小落地顺序是什么？

| 优先级 | 先建什么 | 投入工作量 | 立刻带来的收益 |
|---|---|---|---|
| **P0（上线前必建）** | 契约 Schema 校验 + 模型 `Probe` 探针 | 1 天 | 杜绝前后端/Sidecar 联调扯皮和垃圾模型静默截断 |
| **P1（建图后必建）** | 审核队列 1/10 分层抽样 + 服务端权威打标（`review_labels`） | 2 天 | 第一周就能画出各置信度区间的真实抽取 Precision 曲线 |
| **P2（业务接入后）** | `Assess` LLM-as-a-Judge 用例评估 + 5 阶段漏斗 | 2 天 | 用硬数据向业务证明图谱帮到了多少次、精准定位前 5 大本体缺口 |
| **P3（高频迭代时）** | `ReviseEval` 干跑 + 三臂 `Check`（A_replay / A_fresh / B_draft） | 3 天 | 每次改本体/换 Prompt 先过噪声标定闸门，彻底告别“凭感觉调优” |

### 检查点

1. 给 `interleaveWithEvalSlice` 与 `bandOf` 写单元测试，验证 27 张高优卡准确插入 3 张评测卡，且 6 个分桶边界完全正确。
2. 用 `google/jsonschema-go` 或 `ajv` 跑一条单元测试：故意把一个 `AskResult` 的 `citations[0].target` 删掉 `doc_id`，验证契约测试立刻报错拦截。
3. 模拟一次 `Assess` 流程：验证 `Calls == 0` 的运行以 `$0` 跳过；有调用的运行产出合法的 `verdict`、`claims[]` 和 `gaps[]`，并在漏斗中正确计入 `Helped`。

至此，从空目录出发、覆盖多源同步、文件解析、本体建模、Ontology Agent、HelixDB 知识图谱、数据治理、图探索、业务召回与六层评测的全部核心代码模块已经拼装完毕！最后一章（第 12 章），我们整理一份实战排错清单、设计边界复盘与自查题，帮你在自己动手写的过程中少走弯路。
