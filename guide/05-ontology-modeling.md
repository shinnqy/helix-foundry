# 第 5 章：Ontology 建模全解（实体、属性、关系、规则与来源映射）

**上一章留下的问题**：现在数据库表已经变成 S3 里的 `.jsonl.gz` 快照，合同和电话纪要也变成了干净的文本文件。但它们仍是“物理孤岛”：
- `accounts` 表里客户叫 `name`，主键叫 `account_id`；`product_usage` 表里外键也叫 `account_id`，但业务主键是 `(account_id, month)` 组合；
- `subscriptions` 表里 `plan` 只是个字符串 `"Enterprise"`，但合同里也会提到它，它其实是一个被多个订阅共享的实体 `Plan`；
- 电话纪要里会提到“我们向 Northwind 承诺了 5,000 美元抵扣”，数据库里根本没有 `Commitment`（承诺）和 `Conversation`（对话）这两张表！
- 什么叫“即将续约（`renewal_due`）”？什么算“非法脏数据（工单关闭时间早于创建时间）”？这些业务口径如果只写在 Prompt 里，LLM 每次回答都会漂移。

**本章要回答**：Helix Foundry 到底是怎么用结构化语言精确定义**业务实体、属性、关系、Datalog 规则与约束、结构化表映射和非结构化文档抽取路由**的？版本怎么管理、修改怎么验证？

```text
先看哪一层要改：
ontology/           新建    手写定义校验 + agent_bundle 解析、Key/NormName 规范化、TOML 结构拆解
store/              扩展    ontology_versions (不可变版本 + document_set_ids 范围) + CAS 发布/回滚
OntologyWorker      扩展    支持两种任务：从零/迭代生成（第 6 章）与人工编辑 Revise（本章）
```

## 本章任务卡

| | |
|---|---|
| **要解决什么** | 把“物理表列 + 自由文档”与“业务概念世界”解耦，建立可校验、可版本化、可自动编译为图谱写入与推理逻辑的 Ontology 规范 |
| **要实现什么** | 完整 `ontology.toml` 与 `mappings.toml` 规范、`TableSourceID` 稳定源标识、`FoundryNormName` 与 `entity_key` 编码、不可变版本与乐观锁发布、`Revise` 增量编辑协议 |
| **要调用什么** | `ontology.toml`（`[types]`/`[links]`/`[relations]`/`[rules]`/`[constraints]`）、`mappings.toml`（`[mappings]`/`[extractions]`/`[enrichments]`）、Datalog 规则与 `EvidenceCard` |
| **为什么这样做** | 把“语义定义（是什么）”放在 `ontology.toml`，把“数据绑定（从哪来）”放在 `mappings.toml`。换了底表或加了文档集，不用动业务定义；改了规则，能在不改图库的前提下直接干跑（Dry-Run）测出影响面 |

## 5.1 为什么把一份本体拆成 `ontology.toml` 和 `mappings.toml`？

在 Helix Foundry 的核心源码里，一个可加载到 HelixDB 的本体版本（`format = "agent_bundle"`，定义见 `backend/ontologyagent/generator.go`）由三个核心载荷组成：

```go
type Definition struct {
	Format          string          `json:"format"`            // 固定 "agent_bundle"
	ParentVersionID string          `json:"parent_version_id,omitempty"`
	Status          string          `json:"status"`            // "done" 或 "budget_exhausted"
	OntologyTOML    string          `json:"ontology_toml"`     // ① 业务世界长什么样（实体/属性/关系/规则/约束）
	MappingsTOML    string          `json:"mappings_toml"`     // ② 物理数据怎么灌进来（表映射 + 文档抽取 + 富化）
	Draft           json.RawMessage `json:"draft"`             // ③ 每个条目的理由(rationale)、证据(evidence_ids)、能力问题(CQ)、遗留项(left_out)
	Questions       json.RawMessage `json:"questions"`         // 非阻塞确认问题
	Summary         *string         `json:"summary"`
	Rules           *RuleCounts     `json:"rules"`             // {Count, Evaluated}：所有规则必须已评估才能加载！
}
```

*(注：仓库里的 `backend/ontology/ontology.go` 还保留着早期的手写 JSON 格式 `foundry_v1`，只用于手动编辑校验，永远不能直接加载到 HelixDB；真正驱动知识图谱构建、规则推理与问答的是上面的 `agent_bundle`。)*

**把 `ontology.toml` 与 `mappings.toml` 拆开，带来三个立竿见影的工程收益：**
1. **业务视角极度干净**：前端“本体概览”、LLM 回答问题（`Ask`）、Datalog 规则求值（`Read`）只需要看 `ontology.toml`，不会被源表主键转换或 S3 路径干扰。
2. **多源融合自然成立**：同一个实体 `Account` 的大部分属性来自 PostgreSQL `accounts` 表（写在 `[mappings.accounts]`），但它的 `notice_days`（解约通知期）和 `service_credit_terms`（服务抵扣条款）来自非结构化 PDF 合同（写在 `[extractions.customer_documents.types.Account]`）！
3. **数据源级权限裁剪（第 8 章）**：给受限成员授予“只看某几个数据源”时，引擎结合 `mappings.toml` 就能精确推算出哪些类型、哪些关系、哪些属性对这个人不可见！

---

## 5.2 精讲 `ontology.toml`：业务世界的五种构件

直接对照本项目真实的 **Acme Corp** 示例（`backend/sample/acme.json`），把五种构件掰开揉碎讲透。

### 构件 1：业务实体（`[types.<TypeName>]`）—— Keyed vs Named

这是 Ontology 设计最容易写错、但本项目处理得极其优雅的地方：**所有实体严格分成两大类——有主键实体（Keyed）和按名称识别的实体（Named）。**

```toml
# ① 有主键实体（Keyed）：有稳定的业务键，甚至可以是复合主键
[types.Account]
description = "A customer organisation that buys Acme Corp's software, identified by its account id."
props = { account_id = "string", account_name = "string", country = "string", customer_since = "date", industry = "string", notice_days = "integer", segment = "string", service_credit_terms = "string" }
key = ["account_id"]
names = ["account_name"]

[types.Contact]
description = "A person at a customer account whom Acme Corp deals with, identified by their contact id."
props = { contact_id = "string", email = "string", full_name = "string", role = "string", title = "string" }
key = ["contact_id"]
names = ["full_name"]
identifiers = { email = "email" }

[types.MonthlyUsage]
description = "One account's product usage in one calendar month, identified by the account and the month."
props = { account_ref = "string", active_users = "integer", jobs_scheduled = "integer", month = "date" }
key = ["account_ref", "month"]   # 复合主键！

# ② 按名称识别的实体（Named）：没有 `key` 字段！
[types.Plan]
description = "A product tier Acme Corp sells, identified by its name."

[types.Commitment]
description = "Something Acme Corp has promised or owes a customer account, such as a feature, a deliverable, a price term or a credit, identified by what it promises."
props = { amount_usd = "float", due_on = "date" }
```

**逐行看为什么每个字段都必不可少：**

1. **强类型属性系统 `props`（6 种原子类型）**：
   见 `backend/store/model/foundry_review_decisions.go` 的 `FoundryPropType`：仅允许 `"string" | "integer" | "float" | "boolean" | "date" | "datetime"`。
   - **为什么不允许随便写 `"any"` 或嵌套 JSON？** 因为 Datalog 规则要写 `s.current_term_end <= today + 90d`（日期加减）、`t.closed_at < t.opened_at`（时间戳比较），看板要做 `sum(amount_usd)` 聚合；强类型保证了写入校验、图索引与规则比较全链路无歧义。
2. **`key` 与规范化 `entity_key` 编码**：
   Keyed 实体的主键列只能是 `string | integer | date | datetime`（浮点不能做主键，避免精度漂移）。在写入 HelixDB 时，复合主键会被编码成一个全局唯一且可逆的字符串 `entity_key`（见 `backend/store/model/foundry_review_decisions.go` 的 `decodeFoundryKey`）：
   - 前缀标明类型：`s`（字符串，转义 `\\`、`\|`、`\u{hex}`）、`i`（64 位整数）、`d`（ISO 日期）、`t`（RFC3339 UTC 时间），多列之间用 `|` 拼接！
   - 例如：`Account("ACC-007")` → `entity_key = "sACC-007"`；`MonthlyUsage("ACC-007", 2026-10-01)` → `entity_key = "sACC-007|d2026-10-01"`。
3. **`names` 与 `<prop>__nn` 归一化索引**：
   `Account` 的 `key` 是冰冷的 `ACC-007`，但文档里和人类嘴里说的是 `"Northwind Traders"`！声明 `names = ["account_name"]` 后：
   - 图探索 UI 自动优先把 `account_name` 显示为节点名字（第 9 章 `naming.ts`）；
   - 引擎自动为它维护一个规范化索引字段 `account_name__nn = "northwind traders"`，文档抽取器看到 `"Northwind Traders"` 就能高速匹配到 `ACC-007`！
4. **`identifiers`（外部硬标识符）**：
   `Contact` 声明 `identifiers = { email = "email" }`，`Ticket` 声明 `identifiers = { ticket_id = "code" }`。当会议纪要提到 `alice@northwind.io` 或 `TKT-1042` 时，文档抽取器可以**直接按硬标识符精确锚定**，完全绕过人名重名的歧义！
5. **Named 实体与 `norm_name` 归一化函数**：
   像 `Plan`（`"Enterprise"`）、`Commitment`（`"Q3 SLA credit"`）天然没有数据库自增 ID，也没有 `key` 字段。它们在图谱里靠 **`norm_name`** 作为唯一身份！
   为了保证 Go 后端、Rust Agent 和 TypeScript 前端算出的 `norm_name` **逐字符完全一致**，三端实现了同一套归一化算法（`FoundryNormName`）：
   - ① Unicode **NFKC** 规范化（全角变半角、兼容字符合一）；
   - ② 转小写，特别处理土耳其语带点大写 `İ → i`（去掉多余的组合点）和希腊语词尾 `ς → σ`；
   - ③ **NFC** 规范化；
   - ④ 只保留字母、数字、组合变音符、`+#&@$`，以及词间/前导点号（保留 `.NET`、`Node.js`，但去掉句末句号），其余标点和连续空白全部折叠成单个空格并去掉首尾空格！

文件：`ontology/norm.go`

<!-- file: ontology/norm.go -->

```go
package ontology

import (
	"strings"
	"unicode"

	"golang.org/x/text/unicode/norm"
)

// NormName 与 Rust 引擎 extraction::text::norm_name、前端 explore/naming.ts 保持逐字一致。
func NormName(s string) string {
	s = norm.NFKC.String(s)
	var lowered strings.Builder
	for _, r := range s {
		switch r {
		case 'İ': // U+0130：标准 ToLower 会变成 'i' + U+0307，这里直接归一成 'i'
			lowered.WriteRune('i')
		case 'ς': // 希腊语词尾 sigma，归一为普通 sigma
			lowered.WriteRune('σ')
		default:
			lowered.WriteRune(unicode.ToLower(r))
		}
	}
	runes := []rune(norm.NFC.String(lowered.String()))
	var out strings.Builder
	spacePending := false
	for i, r := range runes {
		keep := unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.Is(unicode.Mn, r) ||
			r == '+' || r == '#' || r == '&' || r == '@' || r == '$'
		if !keep && r == '.' {
			// 保留 ".NET" 或 "Node.js" 里的点，忽略普通英文句尾的句号。
			nextIsWord := i+1 < len(runes) && (unicode.IsLetter(runes[i+1]) || unicode.IsDigit(runes[i+1]))
			keep = nextIsWord
		}
		if keep {
			if spacePending && out.Len() > 0 {
				out.WriteByte(' ')
			}
			spacePending = false
			out.WriteRune(r)
		} else {
			spacePending = true
		}
	}
	return out.String()
}
```

### 构件 2：关系与抽象关系（`[links.<name>]` & `[relations.<name>]`）

```toml
[links.contact_at]
from = "Contact"
to = "Account"
description = "The contact works at the account."
cardinality = "one"    # 每个 Contact 最多属于 1 个 Account（默认 "many"）
required = true        # 每个 Contact 必须有 1 条 contact_at 边，缺失会产生违规记录！

[links.subscription_of]
from = "Subscription"
to = "Account"
description = "The subscription is held by the account."
cardinality = "one"
required = true

[links.promised_to]
from = "Commitment"
to = "Account"
description = "The commitment is owed to the account."
# 文档抽取出的多对多关系，不设 cardinality="one" 和 required
```

除了基本的 `from`、`to`、`props`（边属性）、`cardinality`、`required` 外，Link 还支持丰富的逻辑声明（见 `turn_request.json` 的 `ItemId`）：
- `inverse_of`（互逆关系，例如 `owns` 是 `owned_by` 的逆）
- `symmetric = true`（对称关系，例如 `partner_of`）
- `transitive = true`（传递关系，例如 `subsidiary_of`）
- `chain = ["a", "b"]`（属性链推导，例如 `invoice_for` + `subscription_of` 推出 `billed_to`）
- `implies` 与 `[relations.<name>]`（超关系/抽象关系，例如把 `contact_at` 和 `requested_by` 归入同一个抽象关系下统一查询）

**为什么 `cardinality = "one"` 如此重要？**
在后面第 8 章的数据治理中，如果两份文档对同一条 `cardinality = "one"` 的边抽出了冲突目标，或者人工决定放行（`release`）一条新边，引擎会按“引文日期 → 文档日期 → 决策时间戳”排序，**自动取代冲突的旧边并记录历史**；而在多值边上，多条事实可以和平共存。

### 构件 3：Datalog 派生规则（`[rules.<name>]`）

业务定义（如“高风险客户”、“即将续约订阅”、“超期未付账单”）不要硬编码在 SQL 里，而是写成声明式 Datalog 规则：

```toml
[rules.renewal_due]
description = "A subscription is due for renewal when it is not canceled and its current term ends within ninety days."
datalog = 'renewal_due(s) :- Subscription(s), s.status != "canceled", s.current_term_end != null, s.current_term_end <= today + 90d.'
```

**关键设计原则（见 `src/shared/foundry-read.ts`）：派生规则永远在读取时按 `as_of` 日期实时求值，绝不写死落盘！**
想想为什么：今天（`2026-10-28`）距离到期还有 95 天的订阅，6 天后自动变成 `renewal_due`；如果不落盘、而在读图时传入 `as_of = "2026-11-03"` 实时求值，数据永远不会过期，还能自由穿越回历史某一天查“当时哪些订阅即将到期”，更能一键输出完整的**逻辑证明树（`explain`）**！

### 构件 4：Datalog 数据质量约束（`[constraints.<name>]`）

```toml
[constraints.ended_after_started]
description = "A subscription ends no earlier than it starts."
severity = "block"   # "block" 或 "warn"
datalog = "violation(s) :- Subscription(s), s.ended_on < s.started_on."

[constraints.ticket_closed_after_opened]
description = "A ticket closes no earlier than it opens."
severity = "block"
datalog = "violation(t) :- Ticket(t), t.closed_at < t.opened_at."
```

- `Ingest` 的第三阶段（Sweep）会自动跑完所有约束，把违规实体落成图里的 `FoundryViolation` 记录，供业务团队追踪数据质量。
- 更厉害的是：**每一条规则和约束在草案阶段都必须经过证据门控（`EvidenceCard`）**！引擎会在采样数据上实测它的 `subjects`（被测主体数）、`violation_rate`（违规率）、`failure_rate_bound`（统计失败率上界）、`counterexamples`（反例），给出裁决 `verdict = "rule" | "warn" | "refused"`。只有 `Rules.Evaluated == Rules.Count` 的版本，后端的 `LoadRefusal()` 才放行加载！

### 构件 5：能力问题（Competency Questions, CQ）与 `left_out`

本体不是“把数据库所有列原样搬进图谱”！Acme 的 `accounts` 表里有 `account_manager`（员工个人邮箱，属于 PII）和 `city`（业务问题根本不问城市），它们会被显式记进 `draft.left_out` 并写明原因。而所有保留下来的实体、属性和关系，都要在 `draft.items` 里声明 `serves = ["cq.CQ2", ...]`——**每一个建模决策都要追溯到具体的业务问题（CQ）和采样证据（`evidence_ids`）！**

---

## 5.3 精讲 `mappings.toml`：结构化表映射 + 文档抽取路由 + 人物富化

有了完美的业务本体 `ontology.toml`，现在看 `mappings.toml` 怎么把第 3、4 章同步进来的物理数据精准接上去。

### 1. 稳定的逻辑源标识 `TableSourceID`

不要直接把 `"public.accounts"` 当成映射里的源名字——如果工作区接了两个 PostgreSQL，两个库里都有 `accounts` 表就会冲突！
本项目（`backend/ontologyagent/routes.go`）用**确定性哈希**给每张连接器表分配唯一源 ID：

```go
// TableSourceID = "src_" + hex(sha256(connectorID + "\x00" + tableName)[:8])
func TableSourceID(connectorID, table string) string {
	h := sha256.Sum256([]byte(connectorID + "\x00" + table))
	return "src_" + hex.EncodeToString(h[:8])
}
```
如果是用户上传的 CSV/Parquet 表格文件，直接用它的 `document.ID` 作为 `source`。

### 2. 结构化表映射（`[mappings.<name>]`）

看 Acme Corp 的 `contacts` 和 `subscriptions` 两段真实映射（摘自 `backend/sample/acme.json:858`）：

```toml
# 示例 A：把 contacts 表映射为 Contact 实体，并连向已存在的 Account
[mappings.contacts]
source = "src_9f2a1b4c8e7d6012"
row_key = ["contact_id"]
links = [
  { link = "contact_at", from = "contact", to = "account" },
]

[mappings.contacts.bind.contact]
type = "Contact"
key = { contact_id = { field = "contact_id", transform = ["upper"] } }
props = { email = { field = "email", transform = ["lower"] }, full_name = { field = "full_name", transform = ["collapse_ws"] }, role = "role", title = "title" }
missing = "create"     # 主实体：不存在就创建！

[mappings.contacts.bind.account]
type = "Account"
key = { account_id = { field = "account_id", transform = ["upper"] } }
missing = "report"     # 外键引用实体：绝不悄悄造假客户，找不到就报错记录！

# 示例 B：同时创建 Named 实体 Plan 并建立两条边
[mappings.subscriptions]
source = "src_3c8e01f2b4a9d711"
row_key = ["subscription_id"]
links = [
  { link = "subscription_of", from = "subscription", to = "account" },
  { link = "on_plan", from = "subscription", to = "plan" },
]

[mappings.subscriptions.bind.plan]
type = "Plan"
name = { field = "plan", transform = ["collapse_ws"] }   # Named 类型用 name 而非 key！
missing = "create"
```

**逐行看表映射的四个关键设计：**
- **`row_key`**：标识源表里的一行（用于增量 Diff Reload 比对、以及写进 `FoundryEvidence` 证明“这个属性来自这张表的哪一行”）。
- **`bind.<alias>` + `transform`**：先做轻量确定性清洗（`upper` 统一大写编号、`lower` 统一邮箱、`collapse_ws` 折叠多余空格），确保 `acc-007` 和 `ACC-007` 永远合并成同一个节点！
- **`missing = "create"` vs `missing = "report"`**：这是图谱质量的护城河！`accounts` 表的映射用 `missing = "create"` 创建客户；`contacts` 表的 `bind.account` 用 `missing = "report"`——如果某个联系人指向了不存在的 `ACC-999`，系统不会静默制造一个没有任何属性的幽灵客户，而是生成可审计的断链报告！
- **`parent = "<parent_mapping>"`**：如果同步表（比如 Stripe/GitHub JSON）里嵌套了数组字段（如订单明细 `line_items[]`），子映射只需指定 `parent` 即可展开嵌套数组，不需要先做 ETL 拆表。

### 3. 非结构化文档抽取路由（`[extractions.<name>]`）

非结构化文档绝对不能“把整张大本体丢给 LLM 自由发挥”——否则 LLM 会乱造实体、乱改数据库里的权威字段！看本项目怎么精准划定抽取边界：

```toml
[extractions.customer_documents]
documents = "all"   # 或指定文档集 ID 数组 ["set_01J..."]；未命中任何路由的文档直接判 out_of_scope（$0 消耗）
links = ["conversation_with", "attended_by", "discussed", "promised_to"]

# 数据库权威实体：不设 create=true（只允许对齐解析，不允许文档凭空造假客户！）
# 但明确白名单授权文档可补充合同里的两个字段：
[extractions.customer_documents.types.Account]
props = ["notice_days", "service_credit_terms"]

# 只存在于会议纪要里的实体：明确授权 create = true
[extractions.customer_documents.types.Commitment]
create = true
props = ["due_on", "amount_usd"]

[extractions.customer_documents.types.Conversation]
create = true
props = ["held_on", "summary", "risks"]

# Contact 和 Ticket：只参与对齐连边（attended_by / discussed），既不新建也不改属性
[extractions.customer_documents.types.Contact]
[extractions.customer_documents.types.Ticket]
```

**一眼看懂这套设计的威力**：数据库权威主数据（`Account`、`Contact`、`Ticket`）与文档增量知识（`Commitment`、`Conversation`、合同条款 `notice_days`）的写权限边界清清楚楚！

### 4. 外部人物富化映射（`[enrichments.<name>]`）

如果开启了 People Enrichment（`backend/enrichment/`），`mappings.toml` 还允许至多一段 `[enrichments.<name>]`：声明从哪个实体（如 `Contact`）提取线索（`email`、`linkedin_url`），查到外部公开履历后再映射回哪些属性与 `work_history` 关系，写入时自动标低可信度 `trust = 0.7`（低于业务库，绝不覆盖主库权威值）。

---

## 5.4 不可变版本、乐观锁发布与 `Revise` 差异编辑

本体一旦投入生产，绝对不能原地 `UPDATE ontology_versions SET ontology_toml = ...`！否则已经加载进 HelixDB 的图谱就会和本体定义对不上号。

本项目坚持三项铁律（见 `backend/store/ontology_versions.go`、`backend/api/ontology.go`、`backend/workers/foundry-ontology-worker/revise.go`）：

1. **版本永远不可变且单调递增**：每次生成或修改都插入一条新 `ontology_versions`（在 `foundry_ontologies` 行锁下 `MAX(version)+1`），记录 `parent_version_id` 和该版本绑定的 `document_set_ids` 范围。
2. **乐观锁发布与一键回滚（`SetCurrentOntologyVersion`）**：
   前端切换当前版本时必须带上 `expected_current_version_id`，SQL 用 MySQL 空安全等号 `WHERE id = ? AND current_version_id <=> ?` 做 CAS，防止两个人同时发布互相覆盖；回滚只需把 `current_version_id` 切回老版本 ID，同时在同一个事务里调用 `pruneFoundryReviewDecisions` 清理掉与目标版本不兼容的审核决策。
3. **无 LLM 成本的 `Revise` 增量编辑与干跑（Dry-Run）**：
   人想手工改一条规则（比如把 `renewal_due` 从 `90d` 改成 `60d`）或删一个不需要的属性时，提交 1～100 条 `OntologyEdit`（`{"put":{"item_id":"rule.renewal_due","toml":"..."}}` 或 `{"remove":{"item_id":"..."}}`）：
   - `OntologyWorker` 调用 Agent 的 `Revise` RPC（**不调用 LLM，零 Token 费用**），把当前线上 Load 通过只读代理挂给它；
   - Agent 校验语法、引用完整性、Lint 检查，并在**真实线上图谱上干跑新规则**，返回每个修改条目的最新 `EvidenceCard` 与 `Findings`；
   - `dry_run = true` 时只存报告不发版；人确认无误后 `dry_run = false` 才落盘为新的不可变 `OntologyVersion`！

### 走一遍：Acme Corp 一次 `Revise` 干跑修改规则

1. 业务同学想把 `renewal_due` 窗口从 90 天收紧到 60 天，提交：
   `{"put": {"item_id": "rule.renewal_due", "toml": "[rules.renewal_due]\n...\ndatalog = '... <= today + 60d.'"}}`，设 `dry_run = true`。
2. `OntologyWorker` 领到修订任务，检查当前 Load 是否可用，开启只读 `graphproxy`（第 7 章）连向当前 Load。
3. Agent 校验 Datalog 语法通过，在真实图谱的 45 条订阅上重算，返回 `ReviseCard`：`instances` 从 12 条变为 7 条，`verdict = "rule"`，0 条 Lint 警告。
4. 同学看完数据满意，发 `dry_run = false`，MySQL 生成 `version = 2`（`parent_version_id = v1`）。

### 检查点

在 `my-foundry/ontology/` 中实现 `NormName`、`TableSourceID`、以及 `ontology_versions` 的 CAS 切换 `SetCurrentVersion(ctx, ontID, expectedID, nextID)`：
1. 对 `NormName` 跑单元测试：验证 `"Northwind Traders, Inc."`、`".NET Core"`、`"İstanbul"`、`"ΟΔΥΣΣΕΥΣ"` 都与规则完全一致。
2. 模拟两个并发请求同时切换 `current_version_id`，验证只有一个成功，另一个返回 `ErrConflict`。

**新的症状出现了**：现在我们彻底搞懂了 `ontology.toml` 和 `mappings.toml` 的结构，但现实中一个业务库可能有 40 张表、300 个字段和上百份文档，全靠人手写 TOML 会累死；而且写完之后，怎么把几十万行表数据和几十份非结构化文档真正抽取并灌进图谱？第 6 章，我们正式接上 **Ontology Agent 协同流水线**！
