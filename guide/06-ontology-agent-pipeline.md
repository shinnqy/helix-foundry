# 第 6 章：Ontology Agent 协同流水线（建模、映射、抽取与加载）

**上一章留下的问题**：我们已经设计好了 `ontology.toml` 与 `mappings.toml` 的完整语义规范，但此前 `OntologyWorker` 和 `GraphWorker` 里的都是写死的假逻辑。面对几十张真实业务表和几百份合同/会议纪要，系统怎么自动起草本体、遇到业务歧义怎么反问人类、怎么按 `mappings.toml` 把表和文档真正抽取加载进图谱？

**本章要回答**：Foundry 后端如何通过强契约 gRPC 与 Ontology Agent Sidecar 协同，安全地完成**多轮交互建模（Turn）**、**结构化三阶段加载与增量 Diff Reload（Ingest）**，以及**带 0 成本重放与预算控制的文档抽取（Extract）**？

```text
先看哪一层要改：
contract/ontology_agent/   引入    锁定 4.26.0 JSON Schema（11 份契约文件）
ai/                        新建    多模型提供商解析（Claude/OpenAI/Azure/Bedrock/Ollama/兼容接口）+ 密钥密封
ontologyagent/             新建    gRPC 客户端（14 个 RPC）、ModelKey 脱敏封装、SnapshotCache 暂存
OntologyWorker             替换    真实 Turn 多轮建模（支持 needs_input 人类问答 + 超时自动默认回答）
GraphWorker                替换    真实 Ingest（三阶段 + Diff Reload）+ Extract（文档抽取 + Artifact 重放）
```

## 本章任务卡

| | |
|---|---|
| **要解决什么** | 把假 Agent 替换成真实的 Ontology Agent Sidecar 协同引擎，贯通“自动建模 → 人类澄清 → 结构化建图 → 非结构化抽取”全流水线 |
| **要实现什么** | `ontologyagent.Client`（14 个 RPC + 版本锁定）、`ModelKey` 防泄漏类型、`SnapshotCache` 磁盘暂存、`OntologyWorker` 多轮问答状态机、`GraphWorker` 的 `Ingest` / `Diff Reload` / `Extract` / Artifact 缓存 |
| **要调用什么** | `google.golang.org/grpc`（回环无 TLS、32 MiB 消息上限、Outgoing Metadata `x-foundry-model-key`）、`Turn`/`Ingest`/`Extract`/`DeleteLoad`/`Compare` 流式 RPC |
| **为什么这样做** | 把复杂的 LLM 推理与 Datalog 编译留在 Sidecar，Go 控制面牢牢掌握密钥生命周期、磁盘预算、重试幂等、模型花费上限与增量加速 |

## 6.1 Sidecar 通信与安全边界：14 个 RPC 与 `ModelKey` 隔离

看本项目 `backend/pb/proto/ontology_agent/v1/agent.proto` 和 `backend/ontologyagent/client.go`，Foundry 与 Ontology Agent 跑在同一个 Pod（或 `docker-compose` 的同一个 `pod` 网络命名空间）里，通过 **`127.0.0.1` gRPC** 通信，消息体上限放宽到 `32 MiB`。

**先看全部 14 个 RPC 的分工全景**（初学者一眼就能理清谁调谁）：

| 阶段 | RPC 名称 | 模式 | 调用方 | 干什么 |
|---|---|---|---|---|
| 握手 | `GetInfo` | Unary | 所有 Worker | 校验 `contract_version == "4.26.0"` 与支持的模型厂商 |
| 建模 | `Turn` | Server-Stream | `OntologyWorker` | 基于采样数据多轮起草/迭代 `ontology.toml` + `mappings.toml` |
| 建模 | `Revise` | Unary | `OntologyWorker` | 干跑校验人工编辑并在当前 Load 上测算规则 `EvidenceCard` |
| 建模 | `Title` | Unary | `foundry-read` | 为生成任务取 <=60 字的一句话标题 |
| 建图 | `Ingest` | Server-Stream | `GraphWorker` | 按 `mappings.toml` 批量导入结构化表或执行增量 Diff Reload |
| 建图 | `Extract` | Server-Stream | `GraphWorker` | 按 `extractions` 抽取文档、重放制品、移除文档或应用审核决策 |
| 建图 | `DeleteLoad` | Server-Stream | `GraphWorker` | 分批（<=5000）清理过期 Load 的边、点和标记节点 |
| 富化 | `Clues` | Server-Stream | `GraphWorker` | 从映射中提取人物线索（邮箱/LinkedIn）供外部富化，不碰图库 |
| 读图 | `Read` | Unary | `foundry-read` | 执行 7 类实时 Datalog 规则读取（第 9 章） |
| 问答 | `Ask` | Server-Stream | `AskWorker` | 多步图谱召回与带引用回答（第 10 章） |
| 治理/评测 | `Audit` | Unary | `HealWorker` | 分页审计审核节点与行错误，产出修补建议（第 8 章） |
| 评测 | `Compare` | Unary | `GraphWorker` | 对比 Diff Reload 与全量重建之间的漂移（第 6、11 章） |
| 评测 | `Assess` | Unary | `AskWorker` | LLM-as-a-Judge 评估外部 Agent/工作流运行（第 11 章） |
| 评测 | `Probe` / `Check` | Unary | `AskWorker` / 契约 | 模型 5 角色能力活体探针 / 自愈草案三臂门禁（第 11 章） |

### 为什么 API Key 绝不能放进 JSON 请求体？

如果把 Anthropic/OpenAI 的 API Key 放在 `TurnRequest` JSON 里，一旦某处记录请求体日志、保存错误现场或序列化事件，密钥就会瞬间泄漏！

本项目 `backend/ontologyagent/key.go` 的做法堪称典范：
1. 定义专门类型 `type ModelKey struct { value string }`，重写 `String()`、`GoString()` 永远返回 `"[redacted]"`，重写 `MarshalJSON()` / `MarshalText()` **直接返回错误**（从编译和运行期彻底封死意外序列化！）。
2. 调用 gRPC 时，只把 `ModelKey` 放进 **gRPC Outgoing Metadata 头 `x-foundry-model-key`**，经由回环发给 Sidecar，请求体 JSON 里干干净净。

文件：`ontologyagent/key.go`

<!-- file: ontologyagent/key.go -->

```go
package ontologyagent

import (
	"context"
	"errors"

	"google.golang.org/grpc/metadata"
)

const (
	ContractVersion = "4.26.0"
	ModelKeyHeader  = "x-foundry-model-key"
)

// ModelKey 持有单次调用的模型 API Key，防止被日志或 JSON 意外打印。
type ModelKey struct{ value string }

func NewModelKey(raw string) ModelKey    { return ModelKey{value: raw} }
func (k ModelKey) String() string        { return "[redacted]" }
func (k ModelKey) GoString() string      { return "[redacted]" }
func (k ModelKey) MarshalText() ([]byte, error) {
	return nil, errors.New("ontologyagent: ModelKey must not be serialized")
}
func (k ModelKey) MarshalJSON() ([]byte, error) {
	return nil, errors.New("ontologyagent: ModelKey must not be serialized")
}

// withModelKey 仅在本次回环 gRPC 调用的 metadata 中附带密钥。
func withModelKey(ctx context.Context, key ModelKey) context.Context {
	if key.value == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, ModelKeyHeader, key.value)
}
```

### 4 种模型角色与提供商解析（`backend/ai/`）

为什么不整个系统共用一个模型配置？因为不同任务的性价比与能力要求截然不同：
- **`draft`（建模）**：最复杂，需要强推理模型（如 Claude Opus/Sonnet 或 OpenAI 推理模型），一小时才跑几次。
- **`ask`（问答与 Assess 评估）**：需要强工具调用与多跳规划能力。
- **`extract`（文档抽取与标题）**：高频批量执行，追求快、便宜、严格 JSON Schema 输出。
- **`verify`（事实核验）**：独立校验抽取出的每条声明与原文引文是否真正吻合，避免“自己批改自己作业”。

本地启动时若用户未手动配置 AI 提供商，`ai/detect` 会按固定顺序自动探测：`ANTHROPIC_API_KEY` → `OPENAI_API_KEY` → 容器内/宿主机 Ollama（要求带工具调用能力的模型，固定上下文 `num_ctx=65536` 且单并发 `MaxCallsInFlight=1`）→ LM Studio；若设为 `none` 则明确不探测，等待用户在设置里配置。

---

## 6.2 阶段一：多轮交互建模（`OntologyWorker` + `Turn`）

把第 2 章的假 `OntologyWorker` 换成真实实现，走完一次完整的本体生成需要做四件事：

### 第 1 步：把 S3 快照和样例文档暂存到共享 `/work` 卷（`SnapshotCache`）

Ontology Agent 容器挂载了只读的 `/work` 卷，它**不自己连 S3**（也不拿 S3 密钥！）。Go 侧的 `SnapshotCache` 负责把选定连接器表的最新 `.jsonl.gz` 快照下载并解压到 `/work/cache/<sha256(s3Key)>.jsonl`（受 `MaxWorkBytes` 磁盘配额限制），同时把每个文档集里最新的最多 `MaxSetDocuments = 5` 份可读文档暂存到 `/work/generations/<genID>/`（MDX 先跑 `BlankMDX`，PDF 用已提取的 `.txt`），算好 `(docID, textHash)` 指纹。

### 第 2 步：发起 `Turn` 流并处理 `needs_input` 人类问答循环

这是本项目非常惊艳的交互设计：**AI 建模遇到业务二义性时不瞎猜，而是暂停并向人提问！**

```text
用户提交 Goal ("分析续约风险与我们欠客户的承诺")
  │
  ▼
Round 1: OntologyWorker 调 Agent.Turn(Start{Goal, Sources})
  │
  ├──► 状态 = "done" ──► 校验 Rules.Evaluated == Rules.Count
  │                       ──► 落盘 ontology_versions (清空 turn_state)
  │                       ──► 若 load_when_ready=true：同事务置 current_version_id 并入队首轮 Load！
  │
  └──► 状态 = "needs_input"（至少 1 个 blocking 问题）
        │
        ├─ 校验 len(TurnState) <= 4 MiB
        ├─ 把不透明状态 turn_state（绝不透传给前端 API，因为里面可能含源数据片段！）
        │  和结构化 questions 存入 ontology_generations，状态设为 needs_input
        │
        ├─ 路径 A：用户在界面回答 POST .../generations/{id}:answer (带 question_round)
        │          → agentquestion.Check 严格校验答案 → 重新入队
        │
        ├─ 路径 B：超过 7 天无人理会 (foundry.ontology.answer_days)
        │          → answerOverdue 定时任务自动采纳每个问题的 recommended 默认值 → 重新入队
        │
        ▼
Round 2: OntologyWorker 发送 State=turn_state + Feedback{DraftRev, Answers}
         RequestID = "<genID>.<draftRev>"（幂等键！）
         （最多允许 MaxQuestionRounds = 3 轮问答，防止无限烧 Token）
```

**逐行看三个防坑细节（直接来自 `backend/ontologyagent/generator.go` 与 `backend/README.md`）：**
- **为什么 `turn_state` 绝对不能通过 API 发给前端？** 因为 Agent 的内部会话状态里可能引用了采样出来的敏感业务数据行，所以只保存在 MySQL `foundry_ontology_generations.turn_state` 里，等生成终态后立刻清空。
- **为什么 `LoadRefusal(v)` 严格要求 `Status == "done"` 且 `Rules.Evaluated == Rules.Count`？** 如果一个草案因为预算耗尽（`budget_exhausted`）提前停下，或者有规则还没评估完，仍可以保存下来给人看，但**绝对不允许直接加载进生产图谱**。
- **增量迭代生成（`BaseVersionID != ""`）**：给已有本体加了新数据源再生成 v2 时，请求里会附带 `NewSourcesBrief` 列出新增的源 ID，让 Agent 优先针对新增数据源提问和增量扩展，而不是把 v1 推倒重来！

---

## 6.3 阶段二：结构化加载与增量 Diff Reload（`GraphWorker` + `Ingest`）

有了通过校验的 `OntologyVersion`，现在 `GraphWorker` 领到一条 `foundry_load_jobs` 任务（同一本体靠 `active_key=1` 严格串行，绝不允许两个写任务同时写同一个 HelixDB）。

### 1. 固定输入快照（Pin Sources）

**第一次尝试时**，`GraphWorker` 先查出本次涉及的所有表的当前 `s3_key`、`sync_id`、`change_seq`，写进 `foundry_load_jobs.sources`（`SetFoundryGraphJobSources`）。
- **为什么要钉住？** 第一，如果加载中途崩溃重试，重试必须读和第一次**一模一样**的快照，否则前半段和后半段数据错位；第二，第 3 章的 S3 快照回收器 `ListPinnedSnapshotKeys` 会避开所有被活跃任务钉住的 `s3_key`！

### 2. 全量加载 `Ingest` 的三阶段流水线

`GraphWorker` 为本次尝试启动一个临时读写 `graphproxy.Proxy`（第 7 章详讲），把暂存到 `/work/graph-cache/` 的快照路径和 `ontology_toml` / `mappings_toml` 通过 gRPC `Ingest` 流发给 Ontology Agent。引擎内部严格分三步执行：

```text
Ingest (chunk_rows 分块写入，写入前先写 Load Marker 节点)：
  ① Create Pass（建点阶段）
     扫描所有 missing="create" 的绑定，批量写入实体节点（带 entity_key / norm_name / <prop>__nn / foundry_load / foundry_tx）
     以及对应的 FoundryEvidence（记录 source + mapping + row_key）。
  ② Resolve Pass（连边与查找阶段）
     扫描所有 links 和 missing="report" 的外键绑定，把关系边写入 HelixDB（带 fact_key / foundry_load / foundry_tx）；
     找不到目标节点时记录断链错误，绝不造幽灵节点。
  ③ Sweep Pass（全量约束扫描阶段）
     分页扫过所有已创建的实体，评估 cardinality="one"、required=true 和所有 Datalog [constraints.*]，
     把违规项写入 FoundryViolation 记录并汇总计入 report。
```

**两个极其实用的工程韧性设计（`backend/workers/foundry-graph-worker/run.go`）：**
- **分块续传**：每完成一个 `chunk` 事件更新进度 `Progress.ChunksDone`；如果任务中途中断重试，引擎会自动跳过已经提交的块（`stream_skipped`）。
- **等待图库建索引不扣重试次数**：如果 HelixDB 后台仍在为新属性建索引，Agent 会返回 `indexes_pending`——`GraphWorker` 把任务**不计次数地**重新排队（最多等 `indexWait = 2h`），而不是草率标成失败。

### 3. 性能优化：原地增量刷新 Diff Reload（`kind = "apply"`, `changes.go`）

业务库有 50 万行数据，第 3 章的 CDC 只同步了 3 行变更——难道每次都要把 50 万行重新建一遍图谱吗？

不需要！当表数据变更触发刷新时，`GraphWorker` 会走 `kind = "apply"`（`Reload = "diff"`），核心判断在 `backend/workers/foundry-graph-worker/changes.go` 的 `changeFiles()`：

文件：`workers/graph_diff.go`

<!-- file: workers/graph_diff.go -->

```go
package workers

// fitsChangeFile 决定某张表的增量刷新能不能直接喂 CDC 变更文件（最快），
// 还是退回到把完整快照交给引擎做 (row_key, row_hash) 对比。
type TableDiffCheck struct {
	HasContiguousBatches bool // 从上次加载的 change_seq 到最新是否连续、无 replace/drop 断层
	IsWindowed           bool // 窗口表不能按变更文件删行
	ChangedRows          int64
	TotalRows            int64
	RowKeyEqualsPK       bool // mapping 的 row_key 与数据库主键一致
	HasNestedOrLookup    bool // 有 parent 嵌套映射或跨表 lookup 依赖
}

func FitsChangeFile(c TableDiffCheck) bool {
	if !c.HasContiguousBatches || c.IsWindowed || !c.RowKeyEqualsPK || c.HasNestedOrLookup {
		return false
	}
	// 如果变更行数已经达到总行数的一半以上，直接用全量快照比对反而更省事。
	if c.TotalRows > 0 && c.ChangedRows*2 >= c.TotalRows {
		return false
	}
	return true
}
```

**逐行看 Diff Reload 的四层优雅降级链：**
1. **最优路径（ChangeFile）**：满足 `FitsChangeFile` 时，用 `snapshot.MergeBatches` 把这期间的几个增量批次合并成一个 JSONL 文件（只有那 3 行 `upsert`/`delete`，带上 `from_seq`、`to_seq`），秒级原地更新 HelixDB！
2. **次优路径（全快照引擎端差分）**：不满足上面条件（或遇到 `position_mismatch`）时，自动重试一次发送完整快照，由引擎端按 `(row_key, row_hash)` 算出最小变更集原地更新。
3. **兜底路径（全量重建）**：如果引擎返回 `diff_unsupported`，自动入队一次全新的 `FoundryGraphJobLoad`。
4. **周期性漂移审计（`RebuildBefore` + `Compare` RPC）**：增量跑久了怕有隐性偏差怎么办？系统会周期性触发一次全量重建，并调用 **`Agent.Compare`** 对比“增量维护出来的 Load”和“全新重建出来的 Load”在 `entity`、`fact`、`evidence`、`violation`、`held` 五个维度是否完全一致，把结果打标为 `equal` / `held` / `drifted`！

---

## 6.4 阶段三：非结构化文档抽取与 $0 制品重放（`GraphWorker` + `Extract`）

结构化表进图之后，紧接着进入 `documents` 阶段：把文档集里的 Markdown/MDX/TXT/PDF 文本抽取成图里的实体、属性、关系、引文证据和待审项。

```text
Extract 流水线（每个文档集按预算分批送入 Agent.Extract 流）：
  1. 准备文档：MDX 先经 BlankMDX，PDF 用提取好的 plain_text，暂存到 /work/jobs/<jobID>/docs/
  2. 下载已有制品（Artifact）：从 S3 拉取 ws/<ws>/documents/<doc>/extractions/*.json.gz
     → 如果文档内容、本体路由与提示词版本都没变，引擎直接重放制品，$0 LLM 费用！
  3. 计算本次预算 max_usd：
     = min(单任务剩余预算, 工作区月度剩余预算)
     • 自动刷新任务会为人工手动任务预留 ReserveMicros，绝不把月预算吃光
     • 即使剩余预算为 $0，依然以 max_usd = 0 调用 Extract——这样命中制品缓存的文档依然能 0 成本提交！
  4. 消费 ExtractEvent 流：
     • 收到 artifact 事件 → 立刻先 gzip 写入 S3，再等提交（保证崩溃后下次能免费重放！）
     • 收到 document 事件 → 更新状态：ingested / already_ingested / duplicate / out_of_scope / failed
     • 收到 document_removed 事件 → 对删除的文档撤回其章节、提及、引文、审核项，并重算/撤回失去证据支撑的事实
```

**为什么要把“制品落 S3”设计在抽取流中间？**
假设一个工作区有 200 份合同，抽到第 150 份时网络断了或者月预算用完了；或者下周你把数据库里新同步的客户重新建了一个 Load v2，但那 200 份合同本身一个字没改。因为之前每一份合同的 LLM 抽取制品都存在 S3 里，重新加载 v2 时，**200 份合同全部命中 Artifact 重放：0 次 LLM 调用、$0 费用、几秒钟完成实体重新对齐与入图！**

### 走一遍：Acme Corp 的一份会议纪要如何被抽取入图

假设有一份 `call-northwind-q3.md`：
> “2026-10-15 和 Northwind 的 Alice (alice@northwind.io) 通话，讨论了工单 TKT-1042。我们承诺在 2026-11-30 前给 Northwind 提供 5000 美元服务抵扣；合同约定解约通知期 60 天。”

`Extract` 拿到这份文本与第 5 章的 `[extractions.customer_documents]` 路由后：
1. **创建被授权新建的实体**：
   - `Conversation`（Named：`norm_name = "q3 call with northwind"`，`held_on = 2026-10-15`）
   - `Commitment`（Named：`norm_name = "5000 service credit"`，`amount_usd = 5000`, `due_on = 2026-11-30`）
2. **对齐数据库权威实体（绝不新建）**：
   - `alice@northwind.io` 命中 `Contact.identifiers.email` → 精确锚定 `Contact(sCON-019)`
   - `TKT-1042` 命中 `Ticket.identifiers.ticket_id` → 精确锚定 `Ticket(sTKT-1042)`
   - `"Northwind"` 匹配 `Account.account_name__nn` → 若唯一匹配则锚定 `Account(sACC-007)`；若同时存在 `"Northwind US"` 和 `"Northwind EU"`，则生成一个 **`FoundryReview`（reason=`ambiguous`）** 挂起等待人工决策（第 8 章）！
3. **补充白名单属性与建立关系**：
   - 为 `Account(sACC-007)` 补充 `notice_days = 60`（若另一份合同写了 `30`，则生成 `prop_conflict` 审核项！）
   - 写入 `conversation_with`、`attended_by`、`discussed`、`promised_to` 四条边，每一条都挂载指向原文精确 UTF-8 字节区间 `[start, end]` 的 `FoundryEvidence` 节点！

### 检查点

接入真实的 `ontology-agent` Sidecar（或用符合 `contract/ontology_agent/4.26.0` 的本地桩服务）：
1. 启动时 `GetInfo()` 验证通过 `contract_version == "4.26.0"`。
2. 跑通一轮完整的 `Turn`（含一次 `needs_input` 模拟提问 → 调用 `:answer` → 产出 `agent_bundle` 版本）。
3. 跑通一次 `Ingest`（全量建图）和一次 1 行变更的 `Apply`（Diff Reload），再用 `Extract` 抽取一份 Markdown 文档两次——确认第二次抽取的 LLM 花费为 `$0`（全部命中 S3 Artifact 重放）！

**新的症状出现了**：上面我们反复提到“通过 `graphproxy` 把实体、关系和来源证据写进 HelixDB”。Foundry 究竟是怎么安全接入 HelixDB 的？为什么不能让 Ontology Agent 直连 HelixDB？图数据库里面实体、关系、版本隔离、事务历史和来源证据到底长什么样？第 7 章，我们掀开 HelixDB 接入与知识图谱存储的全部底牌！
