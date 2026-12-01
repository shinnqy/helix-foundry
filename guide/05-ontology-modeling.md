# 第 5 章：Ontology 建模全解（实体、属性、关系、规则、映射与不可变版本）

**上一章留下的问题**：现在数据库表已经变成 S3 里的 `.jsonl.gz` 快照，CSV/PDF/MDX 文档也完成了安全解析。但它们依然是“物理孤岛”：
- `accounts` 表里客户叫 `name`、主键叫 `account_id`；`product_usage` 表的主键是 `(account_id, month)` 复合键；
- `subscriptions` 表里 `plan` 只是个字符串 `"Enterprise"`，但合同里也会提到它，业务上它是一个共享实体 `Plan`；
- 电话纪要里写着数据库里根本没有的 `Commitment`（客户承诺）与 `Conversation`（沟通记录）；
- 什么叫“即将续约（`renewal_due`）”？什么算“工单关闭早于打开”的脏数据？怎么确保业务定义与物理表解耦，且版本切换时不互相覆盖？

**本章的做法**：先彻底讲清本项目 `agent_bundle` 中 `ontology.toml` 与 `mappings.toml` 的完整语义规范（结合真实 Acme Corp 示例 `backend/sample/acme.json`），再亲手实现后端关于**本体解析校验、名称归一化、源标识哈希、文档抽取路由解析与乐观锁版本发布**的 **6 个核心生产函数**。

```text
先看哪一层要改（第 5 章 6 个手写单元）：
backend/ontology/ontology.go                     → Parse / Validate                严格解析（禁用未知字段）与全图引用校验
backend/store/model/foundry_review_decisions.go  → FoundryNormName                 三端逐字符一致的实体名归一化算法
backend/ontologyagent/ask.go                     → TableSourceID                   跨连接器防碰撞的稳定源标识 src_<16hex>
backend/ontologyagent/routes.go                  → ParseDocumentRoutes             解析 mappings.toml 中 [extractions.*] 文档集范围
backend/store/ontology_versions.go               → SetCurrentOntologyVersion       空安全等号 <=> CAS 发布/回滚 + 裁剪不兼容决策
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 把“业务概念世界（实体/属性/关系/Datalog 规则与约束）”与“物理数据绑定（表映射/文档抽取路由）”彻底分层，并实现可校验、不可变、可回滚的版本管理 |
| **要实现什么** | `ontology-Parse`、`ontology-Validate`、`model-FoundryNormName`、`ontologyagent-TableSourceID`、`ontologyagent-ParseDocumentRoutes`、`store-SetCurrentOntologyVersion`（6 个生产函数） |
| **要调用什么** | `json.Decoder.DisallowUnknownFields`、`golang.org/x/text/unicode/norm`（NFKC/NFC）、`BurntSushi/toml`、MySQL `<=>` CAS |
| **为什么这样做** | 把“是什么”留在 `ontology.toml`、把“从哪来”留在 `mappings.toml`，才能同时支持多源融合、实时 Datalog 求值、文档白名单写权隔离与受限成员按源权限裁剪 |

## 5.1 准备本章工作区

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 05 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 05 | grep "^edit"
```

## 5.2 先吃透语义设计：`ontology.toml` 与 `mappings.toml` 全解

Foundry 支持两种本体版本格式：早期手写 JSON 格式 `foundry_v1`（见 5.3 节，仅用于手工校验、不可加载到图库）和真正驱动知识图谱构建、规则推理与问答的 **`agent_bundle`**（包含 `ontology_toml`、`mappings_toml`、`draft` 理由与证据卡片、`questions` 和 `rules` 评估计数）。

### 1. `ontology.toml`：业务世界的五种构件（Acme Corp 真实片段）

```toml
# ① 有主键实体（Keyed）：有稳定业务主键，在 HelixDB 中编码为 entity_key（如 "sACC-007"、"sACC-007|d2026-10-01"）
[types.Account]
description = "A customer organisation that buys Acme Corp's software, identified by its account id."
props = { account_id = "string", account_name = "string", country = "string", customer_since = "date", industry = "string", notice_days = "integer", segment = "string", service_credit_terms = "string" }
key = ["account_id"]          # 主键列仅限 string | integer | date | datetime（禁止 float）
names = ["account_name"]      # 展示名与匹配名，引擎自动建立 <prop>__nn 归一化索引

[types.Contact]
description = "A person at a customer account whom Acme Corp deals with, identified by their contact id."
props = { contact_id = "string", email = "string", full_name = "string", role = "string", title = "string" }
key = ["contact_id"]
names = ["full_name"]
identifiers = { email = "email" }   # 外部硬标识符：文档中出现邮箱即可直接精确锚定！

[types.MonthlyUsage]
props = { account_ref = "string", active_users = "integer", jobs_scheduled = "integer", month = "date" }
key = ["account_ref", "month"]      # 复合主键

# ② 按名称识别的实体（Named）：无 key 字段，在 HelixDB 中靠 norm_name 锚定身份！
[types.Plan]
description = "A product tier Acme Corp sells, identified by its name."

[types.Commitment]
description = "Something Acme Corp has promised or owes a customer account."
props = { amount_usd = "float", due_on = "date" }

# ③ 关系（Links）与抽象超关系（Relations）
[links.contact_at]
from = "Contact"
to = "Account"
description = "The contact works at the account."
cardinality = "one"    # 单值边（默认 "many"）；冲突或放行时按时间序取代旧边
required = true        # 缺失会在 Ingest Sweep 阶段产出 FoundryViolation

# 还支持 inverse_of / symmetric / transitive / chain / implies 等逻辑声明

# ④ 读时求值的 Datalog 派生规则（绝不物化落盘，按 as_of 实时算并可展开证明树）
[rules.renewal_due]
description = "A subscription is due for renewal when it is not canceled and its current term ends within ninety days."
datalog = 'renewal_due(s) :- Subscription(s), s.status != "canceled", s.current_term_end != null, s.current_term_end <= today + 90d.'

# ⑤ Datalog 数据质量约束（severity = "block" | "warn"，经 EvidenceCard 统计门控后生效）
[constraints.ended_after_started]
description = "A subscription ends no earlier than it starts."
severity = "block"
datalog = "violation(s) :- Subscription(s), s.ended_on < s.started_on."
```

> 强类型属性 `props` 仅允许 6 种原子类型：`string | integer | float | boolean | date | datetime`，确保日期加减（`today + 90d`）、时间比较与聚合统计全链路无歧义。

### 2. `mappings.toml`：结构化表映射 + 文档抽取路由 + 富化映射

```toml
# ① 结构化表映射：row_key 用于 Diff Reload 与来源行证据，transform 做确定性清洗
[mappings.contacts]
source = "src_9f2a1b4c8e7d6012"
row_key = ["contact_id"]
links = [{ link = "contact_at", from = "contact", to = "account" }]

[mappings.contacts.bind.contact]
type = "Contact"
key = { contact_id = { field = "contact_id", transform = ["upper"] } }
props = { email = { field = "email", transform = ["lower"] }, full_name = { field = "full_name", transform = ["collapse_ws"] } }
missing = "create"   # 主实体：不存在即创建

[mappings.contacts.bind.account]
type = "Account"
key = { account_id = { field = "account_id", transform = ["upper"] } }
missing = "report"   # 外键引用：绝不造幽灵客户，缺失记为断链报告！

# ② 非结构化文档抽取路由：严格划定“哪些实体只对齐、哪些可新建、哪些字段允许文档补充”
[extractions.customer_documents]
documents = "all"   # 或指定文档集 ID 列表；未命中的文档直接 out_of_scope（$0 消耗）
links = ["conversation_with", "attended_by", "discussed", "promised_to"]

[extractions.customer_documents.types.Account]
props = ["notice_days", "service_credit_terms"]   # 不设 create=true：绝不允许文档凭空造客户！

[extractions.customer_documents.types.Commitment]
create = true
props = ["due_on", "amount_usd"]
```

---

## 5.3 手写单元 1–2：严格解析与全图引用校验（`ontology/ontology.go`）

在 `backend/ontology/ontology.go` 中实现 `Parse` 和 `Validate`——它展示了如何把一份本体 JSON 的全部结构、表列引用、关系端点、规则实体和约束参数一次性检查到位，且把错误信息收集齐（最多 20 条）一次性反馈给用户，而不是改一个错再报下一个错：

<!-- implement: ontology-Parse -->

```go
func Parse(raw []byte) (Definition, error) {
	var d Definition
	if len(raw) > MaxBytes {
		return d, &InvalidError{Problems: []string{fmt.Sprintf("the definition is larger than %d bytes", MaxBytes)}}
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return d, &InvalidError{Problems: []string{"the definition is not valid: " + err.Error()}}
	}
	return d, nil
}
```

<!-- implement: ontology-Validate -->

```go
func Validate(d Definition, tables []Table) error {
	v := &validator{}
	columns := map[Source][]string{}
	for _, t := range tables {
		columns[Source{ConnectorID: t.ConnectorID, Table: t.Name}] = t.Columns
	}
	if len(d.Entities) == 0 {
		v.add("define at least one entity")
	}
	entities := map[string]Entity{}
	for i, e := range d.Entities {
		where := fmt.Sprintf("entity %d", i+1)
		if e.Name != "" {
			where = fmt.Sprintf("entity %q", e.Name)
		}
		switch {
		case strings.TrimSpace(e.Name) == "":
			v.add("%s has no name", where)
		case entities[e.Name].Name != "":
			v.add("entity %q is defined twice", e.Name)
		default:
			entities[e.Name] = e
		}
		cols, synced := columns[e.Source]
		if !synced {
			v.add("%s reads %s, which is not a synced table of this workspace", where, describe(e.Source))
			continue
		}
		hasColumn := func(name string) bool { return len(cols) == 0 || slices.Contains(cols, name) }
		if e.PrimaryKey == "" || !hasColumn(e.PrimaryKey) {
			v.add("%s primary key %q is not a column of %s", where, e.PrimaryKey, e.Source.Table)
		}
		seen := map[string]bool{}
		for _, p := range e.Properties {
			switch {
			case seen[p.Name]:
				v.add("%s lists property %q twice", where, p.Name)
			case !hasColumn(p.Name):
				v.add("%s property %q is not a column of %s", where, p.Name, e.Source.Table)
			}
			seen[p.Name] = true
		}
	}
	for i, r := range d.Relationships {
		where := fmt.Sprintf("relationship %d", i+1)
		if r.Name != "" {
			where = fmt.Sprintf("relationship %q", r.Name)
		}
		if r.Name == "" {
			v.add("%s has no name", where)
		}
		v.field(entities, where, "from", r.From, r.FromProperty)
		v.field(entities, where, "to", r.To, r.ToProperty)
		if !slices.Contains(Cardinalities, r.Cardinality) {
			v.add("%s cardinality %q is not one of %s", where, r.Cardinality, strings.Join(Cardinalities, ", "))
		}
	}
	for i, r := range d.Rules {
		where := fmt.Sprintf("rule %d", i+1)
		if r.Name != "" {
			where = fmt.Sprintf("rule %q", r.Name)
		}
		if r.Name == "" || strings.TrimSpace(r.Expression) == "" {
			v.add("%s needs a name and an expression", where)
		}
		if r.Entity != "" && entities[r.Entity].Name == "" {
			v.add("%s applies to entity %q, which is not defined", where, r.Entity)
		}
	}
	for i, c := range d.Constraints {
		where := fmt.Sprintf("constraint %d", i+1)
		if c.Name != "" {
			where = fmt.Sprintf("constraint %q", c.Name)
		}
		if c.Name == "" {
			v.add("%s has no name", where)
		}
		if !slices.Contains(ConstraintKinds, c.Kind) {
			v.add("%s kind %q is not one of %s", where, c.Kind, strings.Join(ConstraintKinds, ", "))
		}
		if c.Kind == "check" && strings.TrimSpace(c.Expression) == "" {
			v.add("%s is a check and needs an expression", where)
		}
		if c.Kind != "check" && len(c.Properties) == 0 {
			v.add("%s needs at least one property", where)
		}
		for _, p := range c.Properties {
			v.field(entities, where, "entity", c.Entity, p)
		}
		if len(c.Properties) == 0 && entities[c.Entity].Name == "" {
			v.add("%s applies to entity %q, which is not defined", where, c.Entity)
		}
	}
	return v.err()
}
```

**逐行看 `Parse` & `Validate`：**
- **`dec.DisallowUnknownFields()`**：手写或模型输出拼错字段名（如把 `primary_key` 写成 `primaryKey`）直接拒绝，不静默忽略。
- **`len(cols) == 0 || slices.Contains(cols, name)`**：一张刚同步的空表还没有推断出列名，此时允许引用任意列名，避免空表阻断本体保存。
- **`v.field(...)` 同时接受 `e.PrimaryKey` 或 `e.Properties`**：关系端点常常直接指向主键列，作者无需把主键在 `properties` 里再抄一遍。

## 5.4 手写单元 3：三端逐字符一致的实体名归一化（`FoundryNormName`）

Named 实体（`Plan`、`Commitment`）和 `<prop>__nn` 名称索引在 Rust Agent、Go 后端（审核消歧/验证）与 TypeScript 前端（搜索/探索）三处都要算出**完全一致的规范名**。

在 `backend/store/model/foundry_review_decisions.go` 中实现 `FoundryNormName`：

<!-- implement: model-FoundryNormName -->

```go
func FoundryNormName(name string) string {
	folded := []rune(norm.NFC.String(strings.Map(func(r rune) rune {
		if r == '\u0130' {
			r = 'I'
		}
		if r = unicode.ToLower(r); r == 'ς' {
			r = 'σ'
		}
		return r
	}, norm.NFKC.String(name))))
	alphanumeric := func(r rune) bool {
		return unicode.IsLetter(r) || unicode.IsNumber(r) || unicode.Is(unicode.Other_Alphabetic, r)
	}
	var out []rune
	for i, c := range folded {
		joinsDot := func() bool {
			wordStart := len(out) == 0 || out[len(out)-1] == ' '
			run := 0
			for j := len(out) - 1; j >= 0 && alphanumeric(out[j]); j-- {
				run++
			}
			return i+1 < len(folded) && alphanumeric(folded[i+1]) && (wordStart || run >= 2)
		}
		switch {
		case alphanumeric(c) || unicode.Is(unicode.M, c) || strings.ContainsRune("+#&@$", c) || c == '.' && joinsDot():
			out = append(out, c)
		case len(out) > 0 && out[len(out)-1] != ' ':
			out = append(out, ' ')
		}
	}
	return strings.TrimSuffix(string(out), " ")
}
```

**逐行看 `FoundryNormName` 的精妙之处：**
- **`NFKC` → 小写（特殊处理 `\u0130` 土耳其带点大写 `İ` 与希腊词尾 `ς → σ`）→ `NFC`**：Go 对 `İ` 做 `ToLower` 不会自动展开成两个码点，先转成 `'I'` 再 `ToLower` 就能和 Rust 的 `to_lowercase()` + 去掉组合点保持 100% 一致！
- **`joinsDot()` 判断点号保留规则**：
  - `wordStart` 为真且后跟字母数字 → 保留 **`.NET`** 前导点；
  - `run >= 2` 且后跟字母数字 → 保留 **`Node.js`**、**`example.com`** 词间点；
  - 单字母缩写（如 `U.S.` 或 `J.R.` 的 `run == 1`）和英文句末句号 → 折叠为空格！

## 5.5 手写单元 4–5：稳定源标识与文档抽取路由解析

在 `backend/ontologyagent/ask.go` 实现 `TableSourceID`，在 `backend/ontologyagent/routes.go` 实现 `ParseDocumentRoutes`：

<!-- implement: ontologyagent-TableSourceID -->

```go
func TableSourceID(connectorID, table string) string {
	sum := sha256.Sum256([]byte(connectorID + "\x00" + table))
	return "src_" + hex.EncodeToString(sum[:8])
}
```

<!-- implement: ontologyagent-ParseDocumentRoutes -->

```go
func ParseDocumentRoutes(mappingsTOML string) (DocumentRoutes, error) {
	var mappings map[string]any
	if _, err := toml.Decode(mappingsTOML, &mappings); err != nil {
		return DocumentRoutes{}, fmt.Errorf("read mappings: %w", err)
	}
	routes := DocumentRoutes{sets: map[string]bool{}}
	extractions, ok := mappings["extractions"].(map[string]any)
	if !ok && mappings["extractions"] != nil {
		return DocumentRoutes{}, fmt.Errorf("extractions must be a table of routes")
	}
	for name, value := range extractions {
		route, ok := value.(map[string]any)
		if !ok {
			return DocumentRoutes{}, fmt.Errorf("extractions.%s must be a table", name)
		}
		switch documents := route["documents"].(type) {
		case string:
			if documents != AllDocuments {
				return DocumentRoutes{}, fmt.Errorf("extractions.%s.documents is %q, not %q or a list of set ids", name, documents, AllDocuments)
			}
			routes.all = true
		case []any:
			for _, set := range documents {
				id, ok := set.(string)
				if !ok {
					return DocumentRoutes{}, fmt.Errorf("extractions.%s.documents lists %v, not a set id", name, set)
				}
				routes.sets[id] = true
			}
		default:
			return DocumentRoutes{}, fmt.Errorf("extractions.%s.documents must be %q or a list of set ids", name, AllDocuments)
		}
	}
	return routes, nil
}
```

**逐行看：**
- **`connectorID + "\x00" + table`**：用 `\x00`（NUL 字节）分隔防止拼接歧义（`"ab"+"c"` 与 `"a"+"bc"` 绝不碰撞），取前 8 字节哈希拼出 `src_<16位十六进制>`，多个 Postgres 同名表永远不冲突。
- **`ParseDocumentRoutes`**：严格区分 `documents = "all"` 和 `documents = ["set_1", ...]`，任何其他字符串或非字符串元素立刻报错，后端据此判断一个文档集里的文件是否属于该版本的抽取范围。

## 5.6 手写单元 6：乐观锁 CAS 版本发布与回滚（`store/ontology_versions.go`）

本体版本永远不可变（每次新建递增 `version`）。切换当前版本或回滚到老版本时，必须防并发覆盖，并在**同一事务内**清理与新版本不再兼容的旧审核决策！

在 `backend/store/ontology_versions.go` 实现 `SetCurrentOntologyVersion`：

<!-- implement: store-SetCurrentOntologyVersion -->

```go
func (s *mysqlDB) SetCurrentOntologyVersion(ctx context.Context, ontologyID, versionID string, expected *string) error {
	return s.WithTx(ctx, func(txDB Store) error {
		tx := txDB.(*mysqlDB)
		err := execOrNotFound(ctx, tx.db, `UPDATE foundry_ontologies SET current_version_id=?
WHERE id=? AND deleted_at IS NULL AND current_version_id <=> ?`, versionID, ontologyID, expected)
		if err == ErrNotFound {
			return ErrConflict
		}
		if err != nil {
			return err
		}
		if err := tx.pruneFoundryReviewDecisions(ctx, ontologyID, versionID); err != nil {
			return fmt.Errorf("prune review decisions: %w", err)
		}
		return nil
	})
}
```

**逐行看 `SetCurrentOntologyVersion`：**
- **`current_version_id <=> ?`**：MySQL 空安全等号！第一次发布时 `current_version_id` 是 `NULL`，普通 `= NULL` 永远为假，`<=>` 让“从无到 v1”和“从 v1 切到 v2”统一走一条 CAS SQL；配合第 2 章开的 `ClientFoundRows = true`，未命中即返回 `ErrConflict`（乐观锁冲突）。
- **同事务调用 `pruneFoundryReviewDecisions`**：如果 v2 删掉了某个属性或实体类型，残留在表里的对应审核决策如果留到加载阶段会导致冲突；发布瞬间原子裁剪，保持全局一致。

## 5.7 本章验收

```bash
cd "$LEARN/backend"
go build ./...
go test ./ontology/... ./store/model -run 'TestFoundryNormName|TestFoundryReviewDecision'
go test ./ontologyagent -run 'TestTableSourceID|TestParseDocumentRoutes'
python3 "$UPSTREAM/guide/tools/steps.py" check 05 "$LEARN"
```

所有单测通过且 `steps.py check 05 "$LEARN"` 匹配！

**新的症状出现了**：现在我们彻底掌握了 `ontology.toml` 与 `mappings.toml` 的结构、校验、归一化和版本发布，但真实企业有几十张表和上百份文档，怎么让 **Ontology Agent** 自动起草多轮草案、自动执行三阶段 `Ingest` / 增量 `Diff Reload` / `$0` 制品重放 `Extract`，同时绝不把模型密钥写进日志、绝不让失去租约的旧 Worker 继续往图库写？第 6 章，我们进入 **Ontology Agent 协同流水线**！
