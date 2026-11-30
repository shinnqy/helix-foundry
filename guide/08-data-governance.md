# 第 8 章：数据治理闭环（审核回写、自愈审计、自动化 DAG 与细粒度授权）

**上一章留下的问题**：知识图谱已经在 HelixDB 里建起来了，但真实的业务世界是脏的、动态的、有权限边界的：
1. **抽取歧义与冲突**：文档里的“Northwind”撞车了两家子公司；两份合同写的 `notice_days` 一份 60 天、一份 30 天；某条关键关系的置信度只有 `0.62`，系统不敢贸然直接入图。
2. **人工修完怎么立刻生效、且不重花钱？** 不能让业务同学每点一次“确认”就把 200 份文档重新调一遍 LLM！
3. **本体会落后于现实**：文档里反复出现一个新业务关系（比如“由某渠道代理”），但本体里根本没声明这条 Link。
4. **权限隔离与受控自动化**：受限成员只能看授权的数据源；业务团队希望“每晚同步完自动刷图并更新看板”，但又绝不能让自动化循环触发死循环或绕过人工审批！

**本章要回答**：Helix Foundry 是如何用**审核决策原位回写 + 跨文档别名**、**自愈审计（Heal）**、**防环自动化 DAG**和**数据源级细粒度授权（Grants/Visibility）**构成完整的数据治理闭环的？

```text
先看哪一层要改：
api/reviews*.go     新建    审核列表分页 + 5 类决策落盘（StatementHash 防篡改 + AskingQuery 跨文档广播）
GraphWorker         扩展    支持 kind="resend" 原位回写决策（max_usd=0 零费用重放！）
HealWorker          新建    分页调 Agent.Audit + 自适应页减半 + 2 倍支持/新拼写重新浮现
automation/         新建    严格 DAG 拓扑校验（Kahn 算法）、防自环、链深<=3、动作白名单
access/             新建    默认拒绝 gRPC 拦截器 + 数据源级 Grants + 部分 Load 可见性与属性扣留
```

## 本章任务卡

| | |
|---|---|
| **要解决什么** | 建立“人机协同纠错 → 自动发现模型缺口 → 受控定时编排 → 最小权限读取”的完整企业级数据治理体系 |
| **要实现什么** | 5 类 `FoundryReviewDecision` 与 `resend` 原位回写、审核队列 ROI 排序、`HealWorker` 自适应分页审计、`automation.Spec` DAG 校验、`access.Grants` 部分可见性裁剪 |
| **要调用什么** | HelixDB 直读 `FoundryReview` / `AskingQuery`、`Extract` 决策重放、`Agent.Audit`、Kahn 拓扑排序、`access.Part.Holds` 撤权复验 |
| **为什么这样做** | 审核决策与当前 Load 的 S3 制品联动，做到“点一下、$0 费用、跨文档秒级原位生效”；自愈审计把分散的抽取遗漏聚合成可执行的本体迭代建议；权限在读取层按源动态裁剪，无需按部门复制多套图库 |

## 8.1 审核队列与 5 类决策原位回写（`reviews` + `resend`）

第 7 章里，Ontology Agent 在抽取文档遇到不确定情况时，没有乱写图谱，而是写下了 **`FoundryReview`** 节点（通过 `FOUNDRY_CONCERNS` 连向相关实体，通过 `FOUNDRY_FROM_SECTION` 连向原文段落）。

### 1. 五类核心决策（`backend/store/model/foundry_review_decisions.go`）

业务人员在审核页面看到的卡片分成三类，对应落进 MySQL `foundry_review_decisions` 的 **5 种决策原语**：

| 卡片类型 | 触发 `FoundryReview.reason` | 决策 Kind | 做什么 | 是否立刻原位回写？ |
|---|---|---|---|---|
| **名称消歧卡 (`NameCard`)** | `unresolved`、`ambiguous`、`collision`、`identifier_conflict` | `resolve` | 指定目标 `EntityKey`（核验活在当前 Load），或标 `NotInData=true` | **是！** 立刻入队 `resend`；并自动推导跨文档 `alias` |
| **弱绑定复核** | `adjudicated`、`legal_form`、`part_name`、`own_name` | `resolve` | 覆盖引擎此前按弱规则绑定的结果 | 存盘，下次 Load 时生效 |
| **属性冲突卡 (`ValueCard`)** | `prop_conflict` | `prop` | 选定权威标量值（严格按 `PropType` 校验，不隐式强转；`null` 表示清空）并记录来源 `DocumentIDs` | **是！** 立刻入队 `resend`（删决策则立即撤回） |
| **暂扣声明卡 (`ClaimCard`)** | `low_confidence`、`unverified`、`conflict`（仅限 `cardinality="one"` 边） | `release` / `reject` / `withdraw` | `release` 放行写边；`reject` 本地忽略永不发给引擎；删除已放行的决策自动转为 `withdraw` 回滚边并重新挂起 | `release`/`withdraw` **是！**（4.17.0+ 直接从暂存审核节点写入，0 模型调用！） |

**三个极度老练的细节（照搬自 `backend/api/review_decisions.go` & `backend/workers/foundry-graph-worker/decisions.go`）：**

1. **用 `StatementHash` 防 TOCTOU（检查与使用间篡改）**：
   放行一条暂扣声明（`release`）时，后端把 `SHA-256(link + "\x1f" + statement)` 存进决策。万一文档被替换导致同一位置声明内容变了，重放时哈希对不上就不会误放行！
2. **一处消歧、全库跨文档生效（`AliasDecision` + `AskingQuery`）**：
   假设 15 份会议纪要里都提到了 `"Northwind"` 且都处于 `ambiguous` 待审状态。业务同学只要在**第 1 份文档**里点击确认 `"Northwind" → Account(sACC-007)`：
   - 后端立刻用第 7 章写过的 `ontologyagent.AskingQuery(loadID, "Account", "northwind")` 直查 HelixDB，一次性捞出所有正在问这个名字的 15 份 `doc_id`！
   - 把它们全部加入 `resend` 任务，由 `GraphWorker` 把 `resolve` 决策在内存中派生为 **`alias` 决策**（并用 `pkg/namewords` 按词过滤，只给文本里出现该词的文档下发对应别名），以 **`max_usd = 0`** 重放 S3 里保存好的抽取制品——**花 0 分钱，一秒把 15 份文档里的悬空关系全部自动连上！**
3. **审核队列按“每做一次决策能解锁多少条事实”排序（`src/web/areas/reviews/queue.ts`）**：
   如果 `"Northwind"` 卡住了 8 条声明（`blocked = 8`），另外还有 2 条低置信度声明待审，那么解开 `"Northwind"` 这 1 个名字就能解锁大量事实！前端的排序公式极简洁：

```ts
// NameCard：每次决策平均解锁的事实数 = (blocked + held.length) / (1 + held.length)
// ClaimCard / ValueCard：每次决策解锁 1 条事实
// 优先排高 ROI 卡片，让人类审核员把有限的精力花在杠杆最高的地方！
```

*(同时，审核队列每排 9 张高优先级卡片就会悄悄插进 1 张随机分层抽样卡片——这正是第 11 章用来无偏测量抽取准确率的神器！)*

---

## 8.2 自愈审计（Self-Healing Audit：`HealWorker`）

人工审核解决的是“单条实例的歧义”，但如果**本体本身有结构性缺失**——比如最近 10 份合同里反复抽出 `"partnered_with"` 这种关系，而 `ontology.toml` 里根本没定义这个 Link——单靠审单条记录永远修不好。

本项目在 `backend/workers/foundry-heal-worker/run.go` 实现了一套自动发现本体缺口的**自愈审计流水线**：

```text
Load 变为 current 或每晚定时触发
  │
  ▼
HealWorker 认领一个本体（租约每 lease/3 续约，最长跑 4 小时）
  │  • 若检测到该本体启动了新的 GraphJob → 立刻优雅中止（不和写任务抢资源）
  ▼
按页调 Agent.Audit(docIDs, ingestRowErrors)（初始每页 1000 份带审核项的文档）
  │  • 自适应页减半（Adaptive Page Halving）：
  │    如果单页碰到 Agent 60s 墙钟截断 (len(result.Cut) > 0)：
  │      pageSize = max(1, len(ids)/2)，原地从同一游标减半重试！
  │    顺利跑完后再逐步翻倍恢复吞吐！
  ▼
归并 5 类 Finding（按 SHA-256 Fingerprint 去重，至少出现在 2 份文档才展示，Top 20）：
  • unmatched    —— 文档反复提到的未声明关系（汇总所有不同拼写 spellings）
  • unresolved   —— 反复无法对齐的高频实体名
  • clash        —— 高频碰撞/歧义（ambiguous / identifier_conflict / collision）
  • row_errors   —— 结构化表映射编译或外键断链错误
  • source_drift —— 源表新增或删除列
```

### 巧妙的“聪明忽略（Smart Dismissal）”状态机（`backend/store/model/foundry_heal.go`）

如果用户觉得某条自愈建议目前不需要管，点了“忽略（Dismiss）”，后台怎么避免下一次夜间审计又把它弹出来烦人、同时又不会错过真正恶化的情况？

看 `FoundryHealFinding.Next` 的逻辑：忽略时记下当时的支撑文档数 `SupportAtDismissal` 和拼写集合 `Spellings`。后续审计中，只要**同时满足**以下两条就继续保持忽略：
1. 支撑文档数还没涨到 **`2 × SupportAtDismissal`**；
2. 没有出现**新的规范拼写**！

一旦支撑量翻倍或者出现了新拼写，建议就会自动重新浮现到 Suggestions 页面，并且用户点击“一键采纳”时，前端（`src/web/areas/suggestions/model.ts`）会直接把它组装成带上下文的 `Brief` 提示词送进下一轮 Ontology 生成！

---

## 8.3 受控自动化工作流（`automation` DAG）

业务团队自然希望把“数据同步 → 刷新图谱 → 让 Founder 助手分析异常 → 刷新公开看板 / 发通知”串成定时或事件驱动的自动化流程。

*(代码命名提醒：在 Go 源码里，`backend/automation/` 是面向用户的画布“Workflow”；而 `foundry_workflows` 是用于第 11 章效果评测的“Use Case”。)*

自动化最怕两件事：**一是不小心配出死循环（同步完触发刷图，刷图又触发同步，把云账单刷爆）**，**二是 AI 步骤在无人批准下偷偷改数据或发公开链接**。

本项目 `backend/automation/spec.go` 与 `backend/workers/foundry-automation-worker/task.go` 用五把硬锁彻底封死风险：

文件：`automation/dag.go`

<!-- file: automation/dag.go -->

```go
package automation

import (
	"errors"
	"fmt"
)

const (
	MaxNodes      = 50
	MaxEdges      = 100
	MaxChainDepth = 3 // 跨自动化串联最多 3 层，防止 A→B→A 间接死循环
)

type Node struct {
	ID   string
	Kind string // "trigger" | "action" | "condition" | "assistant" | "notify"
	Op   string // action 节点的操作名：仅限 "sync_connector" | "create_load" | "publish_dashboard"
	TargetID string
}

type Edge struct {
	From, To string
	Branch   string // "" | "true" | "false"（仅 condition 节点出边允许）
}

// ValidateDAG 用 Kahn 拓扑排序校验：恰有 1 个入口、无环、所有节点可达、无直接自环。
func ValidateDAG(nodes []Node, edges []Edge, triggerTargetID, triggerKind string) ([]string, error) {
	if len(nodes) == 0 || len(nodes) > MaxNodes || len(edges) > MaxEdges {
		return nil, errors.New("automation: invalid node or edge count")
	}
	byID := make(map[string]Node, len(nodes))
	inDeg := make(map[string]int, len(nodes))
	adj := make(map[string][]string, len(nodes))
	var triggerID string

	for _, n := range nodes {
		if _, dup := byID[n.ID]; dup {
			return nil, fmt.Errorf("duplicate node %q", n.ID)
		}
		byID[n.ID] = n
		if n.Kind == "trigger" {
			if triggerID != "" {
				return nil, errors.New("must have exactly one trigger node")
			}
			triggerID = n.ID
		}
		// 防直接自环：监听某连接器同步完成的自动化，禁止内部再执行该连接器的 sync_connector！
		if n.Kind == "action" {
			if triggerKind == "sync_finished" && n.Op == "sync_connector" && n.TargetID == triggerTargetID {
				return nil, errors.New("self-loop: action cannot trigger its own sync_finished")
			}
			if triggerKind == "load_ready" && n.Op == "create_load" && n.TargetID == triggerTargetID {
				return nil, errors.New("self-loop: action cannot trigger its own load_ready")
			}
		}
	}
	if triggerID == "" {
		return nil, errors.New("missing trigger node")
	}
	for _, e := range edges {
		src, ok1 := byID[e.From]
		_, ok2 := byID[e.To]
		if !ok1 || !ok2 {
			return nil, errors.New("edge references unknown node")
		}
		if e.Branch != "" && src.Kind != "condition" {
			return nil, errors.New("branch edge only allowed from condition node")
		}
		adj[e.From] = append(adj[e.From], e.To)
		inDeg[e.To]++
	}
	if inDeg[triggerID] != 0 {
		return nil, errors.New("trigger node cannot have incoming edges")
	}
	// Kahn 拓扑排序：从唯一 trigger 出发，顺便同时校验“无环”与“全部可达”！
	queue := []string{triggerID}
	var order []string
	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		order = append(order, u)
		for _, v := range adj[u] {
			inDeg[v]--
			if inDeg[v] == 0 {
				queue = append(queue, v)
			}
		}
	}
	if len(order) != len(nodes) {
		return nil, errors.New("graph contains a cycle or unreachable nodes")
	}
	return order, nil
}
```

除了上面的静态 DAG 校验，运行期还有四道保险：
1. **必须由真实登录人在界面点 `:approve`**：MCP 工具可以帮用户起草自动化，但永远不能审批；一旦修改了任何步骤，必须重新点击批准。
2. **闭集动作白名单**：自动运行只允许 `sync_connector`、`create_load`、`publish_dashboard`（且 `publish_dashboard` 只能重刷已经公开发布的同一个版本，绝不把未发布的新草稿自动公之于众！）。
3. **跨自动化链深追踪（`started_by_automation_run_id` + `automation_chain_depth`）**：每次动作触发的同步/加载都会记录“是哪条自动化链引发的”，超过 3 层或绕回自身时直接记录 `skipped`。
4. **先标 `executing` 再执行动作（防崩溃双跑）**：动作步骤先落库标记 `executing`，再调外部动作；如果中途崩溃重启，该步骤直接判失败而不重跑，避免重复触发重型加载。

---

## 8.4 数据源级细粒度授权与部分可见性（`access`）

最后看一个非常漂亮的企业治理设计：**如果同一个 Acme 本体融合了 `support_tickets`（工单）、`invoices`（财务账单）和 `customer_documents`（高管合同），如何让客服团队（受限成员 / Agent 服务密钥）只查得到工单，完全看不到账单和合同，且不用建两套图谱？**

本项目在 `backend/access/` 做了三层严丝合缝的控制：

1. **默认拒绝（Deny-by-Default）gRPC 拦截器（`backend/api/access.go` + `access/rules.go`）**：
   每个 gRPC 方法都必须在闭集映射 `rules[FullMethodName]` 中显式声明权限规则（`Deny` | `Workspace` | `Ontology` | `Workflows`），**单元测试会直接拦截任何忘了配规则的新增接口**！受限成员（Grantee）对所有写操作、审核、自愈建议、自动化、连接器、设置一律 `Deny`。
2. **精确计算部分可见性 `Grants.Part(Holdings)`（`backend/access/grants.go`）**：
   授权粒度精确到 4 种源：`TargetConnector`、`TargetTable`、`TargetDocumentSet`、`TargetEnrichment`。
   当受限成员读取或提问某个 Load 时，后端不直接把整个 Load 暴露给他，而是算出一个 `Visibility` 传给 Ontology Agent：
   - 允许读哪些表、哪些文档集；
   - **属性级扣留（`Withheld []PropRef`）**：极其细腻的细节！如果 `Account.notice_days` 的值是管理员通过 `prop_conflict` 决策从某份**未授权给该成员的合同文档**选出来的（还记得 8.1 节我们在 `FoundryReviewDecision` 里存了 `DocumentIDs` 吗？就是为这里准备的！），`Withheld` 就会把 `Account.notice_days` 精确遮蔽掉！
3. **运行期中途撤权安全（`Part.Holds(before)`）**：
   如果一个受限成员在 `10:00:00` 发起了一个耗时 15 秒的多步 `Ask` 提问，而管理员在 `10:00:05` 撤销了他对某张表的权限：Worker 在问题跑完落盘前会再次检查 `still.within(held)`——发现权限缩小了，**直接丢弃答案并报错**，绝不发生权限撤销后的延迟泄漏！

### 走一遍：一个受限客服成员提问 Acme 本体

1. 客服小王只有 `support_tickets` 和 `contacts` 的读取授权（没有 `invoices` 和 `customer_documents`）。
2. 小王打开本体页面，`Read` 附带 `Visibility` 发出 `{"view":{}}` 请求，引擎动态裁剪 `ontology.toml`：小王根本看不到 `Invoice` 和 `Commitment` 类型，也看不到 `Account.notice_days`！
3. 小王提问“哪些客户最近工单最多？”——`Ask` 在裁剪后的视图下正常返回答案与工单行引用；如果他问“Northwind 欠了多少账单？”，引擎返回诚实的 `cannot_answer`（不会泄露任何财务数字）。

### 检查点

1. 给 `ValidateDAG` 写三个单测：合法线性/分支 DAG 通过、带环图报错、监听 `sync_finished(connA)` 且动作含 `sync_connector(connA)` 报 `self-loop`。
2. 模拟一条 `FoundryReviewDecision(kind="resolve")`：确认写入后能通过 `AskingQuery` 查出同 Load 下询问该名字的其他文档并触发 `max_usd=0` 的 `resend` 任务。
3. 模拟一条被忽略的 `FoundryHealFinding(SupportAtDismissal=3)`：下次审计 `support=5` 时保持隐藏；`support=6`（达到 2 倍）或新增未见拼写时自动重新激活。

**新的症状出现了**：图谱已经建好、也在持续治理中，但现在 HelixDB 里躺着几万个节点和几十万条边——还有 `FoundryEvidence`、`FoundryReview`、`account_name__nn` 一堆内部元数据。业务人员怎么在浏览器里流畅地探索图谱、查实时 Datalog 规则证明、按表格分页筛选、点击引文精准高亮到 PDF/Markdown 原文，同时绝不因为点到一个有 6 万条边的超级节点（比如 `"Enterprise Plan"`）把浏览器和 HelixDB 一起打挂？第 9 章，我们攻克**图探索、有界表格与文档溯源高亮**！
