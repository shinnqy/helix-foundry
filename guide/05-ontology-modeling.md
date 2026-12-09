# 第 5 章：持久化状态机、增量同步决策与 Ontology 建模全解

**上一章留下的问题**：数据连接器、快照差分和文档解析都已经就绪，但它们还缺两块关键拼图：
1. **持久化状态与异步调度**：多台 Worker 并发认领同步/文档/建图任务时，不引入 Kafka/RabbitMQ 怎么做到不重跑、不死锁、不丢任务？同步编排器每次到底怎么决定走增量（`changes`）还是退回全量（`full`）？
2. **统一语义建模（Ontology）**：原始表和文档依然是“物理孤岛”——`accounts` 靠 `account_id`、`product_usage` 靠 `(account_id, month)`、`Plan` 和 `Commitment` 没有主键只靠名称识别；什么叫“即将续约（`renewal_due`）”？怎么确保业务定义与物理表解耦，且版本切换与回滚不互相覆盖？

**本章的做法**：随着 `document` 包在第 4 章就位，本章正式引入 **`store`（含 MySQL 迁移）、`syncer` 和 `ontology`** 包，先补齐**泛型 MySQL 租约队列 `claimLease`** 与**增量/全量决策 `syncer.readMode`**，再彻底拆解 `ontology.toml` / `mappings.toml` 的完整语义规范，并亲手实现**本体解析校验、名称归一化与乐观锁版本发布**（共 **6 个核心生产函数**）。

```text
先看哪一层要改（第 5 章 6 个手写单元）：
backend/store/store.go                           → claimLease[T]                   MySQL FOR UPDATE SKIP LOCKED 泛型租约认领引擎
backend/syncer/syncer.go                         → (*Syncer).readMode              增量/全量 6 条件自动决策 + 定期对账 + 主键漂移退全量
backend/ontology/ontology.go                     → Parse / Validate                严格解析（禁用未知字段）与全图引用校验
backend/store/model/foundry_review_decisions.go  → FoundryNormName                 三端逐字符一致的实体名归一化算法
backend/store/ontology_versions.go               → SetCurrentOntologyVersion       空安全等号 <=> CAS 发布/回滚 + 裁剪不兼容决策
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 落地 MySQL 租约队列底座与增量同步模式决策，并把“业务概念世界（实体/属性/关系/Datalog 规则与约束）”与“物理数据绑定”彻底分层、实现不可变可回滚版本管理 |
| **要实现什么** | `store-claimLease`、`syncer-readMode`、`ontology-Parse`、`ontology-Validate`、`model-FoundryNormName`、`store-SetCurrentOntologyVersion`（6 个生产函数） |
| **要调用什么** | MySQL `FOR UPDATE SKIP LOCKED`、`<=>` CAS、`json.Decoder.DisallowUnknownFields`、`golang.org/x/text/unicode/norm`（NFKC/NFC） |
| **为什么这样做** | 用 MySQL 8 的 `active_key` + `FOR UPDATE SKIP LOCKED` 统一驱动全站异步任务；把“是什么”留在 `ontology.toml`、把“从哪来”留在 `mappings.toml`，才能同时支持多源融合、实时 Datalog 求值与受限成员按源权限裁剪 |

## 5.1 准备本章工作区

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 05 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 05 | grep "^edit"
```

## 5.2 手写单元 1–2：MySQL 租约队列底座与同步模式决策

### 1. 全项目共享的泛型租约认领引擎：`claimLease[T]`（`store/store.go`）

无论是连接器同步（`connector_syncs`）、文档读取（`foundry_document_reads`）、本体生成（`foundry_ontology_generations`）、图谱加载（`foundry_load_jobs`）还是问答（`foundry_questions`），全都复用 `backend/store/store.go` 里这一个 39 行的泛型函数 **`claimLease[T]`**！

同时记住配合它的表设计绝招：队列里有一个可空列 **`active_key TINYINT`**（活跃时 `1`，终态置 `NULL`），配合 `UNIQUE (resource_id, active_key)`——因为 SQL 里 `NULL != NULL`，MySQL 在数据库原子层面保证**同一资源同一时刻至多 1 条活跃任务**，而历史已完成任务可以有无限条！

在 `backend/store/store.go` 中实现 `claimLease`：

<!-- implement: store-claimLease -->

```go
func claimLease[T any](ctx context.Context, root *sql.DB, what, table, workerID string, lease time.Duration,
	pick func(*sql.Tx) (T, string, error), claimed func(tx *sql.Tx, row T, now, leaseUntil time.Time) error) (_ T, err error) {
	var none T
	if root == nil {
		return none, fmt.Errorf("%s claim requires a root database connection", what)
	}
	tx, err := root.BeginTx(ctx, nil)
	if err != nil {
		return none, fmt.Errorf("begin %s claim: %w", what, err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	row, id, err := pick(tx)
	if err == ErrNotFound {
		_ = tx.Rollback()
		return none, nil
	}
	if err != nil {
		return none, fmt.Errorf("select %s claim: %w", what, err)
	}
	now := time.Now().UTC()
	leaseUntil := now.Add(lease)
	if _, err = tx.ExecContext(ctx, `
UPDATE `+table+`
SET status='running', attempts=attempts+1, lease_owner=?, lease_until=?, started_at=COALESCE(started_at, NOW(6))
WHERE id=?`, workerID, leaseUntil, id); err != nil {
		return none, fmt.Errorf("claim %s: %w", what, err)
	}
	if err = claimed(tx, row, now, leaseUntil); err != nil {
		return none, err
	}
	if err = tx.Commit(); err != nil {
		return none, fmt.Errorf("commit %s claim: %w", what, err)
	}
	return row, nil
}
```

**逐行看 `claimLease`：**
- **`pick(tx)` 使用 `FOR UPDATE SKIP LOCKED`**：多台机器上的 Worker 并发抢任务时，已被别的事务锁住的候选行直接跳过，零等待、绝不双跑；队列为空时返回 `ErrNotFound`，`claimLease` 安静回滚并返回 `(zero, nil)`。
- **`attempts = attempts + 1` 写在认领时而不是失败时**：防“有毒任务崩溃循环（Crash Loop）”！如果某份损坏文件每次跑到一半都把 Worker OOM 杀掉，根本来不及写失败日志；认领时递增 `attempts`，下次认领看到 `attempts > MaxAttempts` 就能直接识别出连续崩溃并永久标失败！
- **`COALESCE(started_at, NOW(6))`**：只在首次开始时记下时间，重试后保留最早开始时刻，方便精准统计 Wall Time。
- **`claimed` 回调在同一个事务内执行**：允许调用方在释放行锁前顺手补充读关联数据，并把内存里的 `row.LeaseOwner`/`row.LeaseUntil` 与刚写入的值同步。

### 2. 同步编排大脑：增量还是全量？（`syncer/syncer.go`）

接着在 `backend/syncer/syncer.go` 实现 `readMode`——它在每次同步开头把 6 个条件全部核验一遍，只要有一条不满足就安全退回全量读取：

<!-- implement: syncer-readMode -->

```go
func (s *Syncer) readMode(sync *model.ConnectorSync, c *model.Connector, plan *foundryplan.Plan, tables []connector.Table,
	previous map[string]*model.ConnectorTable, followed map[string]bool, pushed bool) model.ConnectorSyncMode {
	if sync.Mode == model.ConnectorSyncFull || c.ChangeCursor == nil || plan.Sync.ReconcileEvery <= 0 && !pushed {
		return model.ConnectorSyncFull
	}
	anyFollowed := false
	for _, t := range tables {
		p := previous[t.Name]
		if p == nil || p.ContentDigest == nil {
			return model.ConnectorSyncFull
		}
		if followed[t.Name] {
			anyFollowed = true
			if !pushed && (p.ReconciledAt == nil || !s.now().Before(p.ReconciledAt.Add(plan.Sync.ReconcileEvery))) {
				return model.ConnectorSyncFull
			}
			if len(t.PrimaryKey) > 0 && !slices.Equal(t.PrimaryKey, prevKey(p)) {
				return model.ConnectorSyncFull
			}
		}
	}
	if !anyFollowed {
		return model.ConnectorSyncFull
	}
	return model.ConnectorSyncChanges
}
```

**逐行看 `readMode()` 的 6 道保险：**
1. 手动强制全量、首次无 `ChangeCursor`、或非推送源未配定期对账周期 → 走 `full`。
2. 任意一张选中的表还没同步过或没有 `ContentDigest` → 走 `full`。
3. 超过定期全量对账间隔 `ReconcileEvery`（推送事件源 `pushed` 除外）→ 走 `full`，定期兜底捕获上游游标漏掉的硬删除或静默修改！
4. **`!slices.Equal(t.PrimaryKey, prevKey(p))`**：一旦上游 DDL 改了表的主键列（Schema Drift），立刻自动降级 `full`，防止拿错主键把增量合并乱！
5. 没有任何表被跟踪（`!anyFollowed`）→ 走 `full`。

## 5.3 先吃透语义设计：`ontology.toml` 与 `mappings.toml` 全解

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

## 5.4 手写单元 3–4：严格解析与全图引用校验（`ontology/ontology.go`）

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

## 5.5 手写单元 5：三端逐字符一致的实体名归一化（`FoundryNormName`）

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
- **`current_version_id <=> ?`**：MySQL 空安全等号！第一次发布时 `current_version_id` 是 `NULL`，普通 `= NULL` 永远为假，`<=>` 让“从无到 v1”和“从 v1 切到 v2”统一走一条 CAS SQL；配合第 11 章 `openDB` 打开的 `ClientFoundRows = true`，未命中即返回 `ErrConflict`（乐观锁冲突）。
- **同事务调用 `pruneFoundryReviewDecisions`**：如果 v2 删掉了某个属性或实体类型，残留在表里的对应审核决策如果留到加载阶段会导致冲突；发布瞬间原子裁剪，保持全局一致。

## 5.7 接入第 2 章骨架：把真实 MySQL 租约队列与本体校验/CAS 接进 `cmd/foundry`

还记得第 2 章 `cmd/foundry/main.go` 里的 `onTick` 只是个空转心跳吗？现在我们把它**升级成真正的分布式租约 Worker**！给 `cmd/foundry` 加上 `-db-dsn` 和 `-worker-id` 参数：
- **不传 `-db-dsn` 时**：`POST /v1/ontologies/validate` 照常可用（直接验证 `ontology.Parse`、`ontology.Validate` 和三端一致的 `model.FoundryNormName`）；
- **传入 MySQL `-db-dsn` 时**：自动建出本章 3 张核心表（`connector_syncs`、`foundry_ontologies`、`foundry_ontology_versions`），构造真实 `store.NewMySQL`，把第 2 章的 `onTick` 升级为周期调用 **`st.ClaimConnectorSync(ctx, workerID, 30*time.Second)`**，同时新增：
  - `POST /v1/syncs`：调用 `st.EnqueueConnectorSync`（同一 `connector_id` 重复入队返回 `409 Conflict`，实证 `UNIQUE(connector_id, active_key)`）；
  - `POST /v1/ontologies/{id}/current`：调用 `st.SetCurrentOntologyVersion`（实证 `current_version_id <=> ?` 与 `ClientFoundRows` 乐观锁 CAS）。

### 1. 追加 import、命令行参数与路由注册

在 `backend/cmd/foundry/main.go` 的 `// +guide:imports` 前追加包依赖：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:imports -->

```go
	"database/sql"

	gomysql "github.com/go-sql-driver/mysql"
	"github.com/helixdb/helix-foundry/backend/ontology"
	"github.com/helixdb/helix-foundry/backend/pkg/id"
	"github.com/helixdb/helix-foundry/backend/store"
	"github.com/helixdb/helix-foundry/backend/store/model"
```

在 `// +guide:flags` 前追加 `-db-dsn` 与 `-worker-id`：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:flags -->

```go
	dbDSN := flags.String("db-dsn", "", "MySQL DSN for lease queue and ontology CAS (optional)")
	workerID := flags.String("worker-id", "", "worker identity for ClaimConnectorSync (defaults to random)")
```

在 `// +guide:routes` 前挂载本章路由并升级 `onTick`：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:routes -->

```go
	if *workerID == "" {
		*workerID = id.NewWorkerID()
	}
	registerCh05StoreAndOntology(ctx, apiMux, *dbDSN, *workerID, &onTick)
```

### 2. 追加处理器实现

在 `// +guide:handlers` 前追加 `labWorkspaces` 与 `registerCh05StoreAndOntology`：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:handlers -->

```go
type labWorkspaces struct{}

func (labWorkspaces) Table() string                                     { return "workspaces" }
func (labWorkspaces) Lock(context.Context, store.Executor, string) error { return nil }
func (labWorkspaces) Deleting(context.Context, store.Executor, string) (bool, error) {
	return false, nil
}

func registerCh05StoreAndOntology(ctx context.Context, mux *http.ServeMux, dsn, workerID string, onTick *func(context.Context)) {
	mux.HandleFunc("POST /v1/ontologies/validate", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Definition json.RawMessage `json:"definition"`
			Tables     []struct {
				ConnectorID string   `json:"connector_id"`
				Name        string   `json:"name"`
				Columns     []string `json:"columns"`
			} `json:"tables"`
			NormSamples []string `json:"norm_samples"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		norms := make(map[string]string, len(req.NormSamples))
		for _, s := range req.NormSamples {
			norms[s] = model.FoundryNormName(s)
		}
		if len(req.Definition) == 0 {
			writeJSON(w, http.StatusOK, map[string]any{"valid": true, "normalized": norms})
			return
		}
		def, err := ontology.Parse(req.Definition)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"valid": false, "stage": "parse", "error": err.Error(), "normalized": norms})
			return
		}
		tables := make([]ontology.Table, 0, len(req.Tables))
		for _, t := range req.Tables {
			tables = append(tables, ontology.Table{ConnectorID: t.ConnectorID, Name: t.Name, Columns: t.Columns})
		}
		if err := ontology.Validate(def, tables); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"valid": false, "stage": "validate", "error": err.Error(), "normalized": norms})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"valid":      true,
			"entities":   len(def.Entities),
			"normalized": norms,
		})
	})

	var st store.Store
	var db *sql.DB
	if dsn != "" {
		cfg, err := gomysql.ParseDSN(dsn)
		if err != nil {
			fmt.Fprintln(os.Stderr, "parse db-dsn:", err)
			os.Exit(1)
		}
		cfg.ParseTime = true
		cfg.InterpolateParams = true
		cfg.ClientFoundRows = true
		cfg.MultiStatements = true
		db, err = sql.Open("mysql", cfg.FormatDSN())
		if err != nil {
			fmt.Fprintln(os.Stderr, "open mysql:", err)
			os.Exit(1)
		}
		if err := db.PingContext(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "ping mysql:", err)
			os.Exit(1)
		}
		const ddl = `
CREATE TABLE IF NOT EXISTS connector_syncs (
  id CHAR(26) NOT NULL PRIMARY KEY,
  connector_id CHAR(26) NOT NULL,
  workspace_id CHAR(26) NOT NULL,
  status VARCHAR(16) NOT NULL,
  active_key TINYINT NULL,
  lease_owner VARCHAR(64) NULL,
  lease_until DATETIME(6) NULL,
  attempts INT NOT NULL DEFAULT 0,
  next_attempt_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  error TEXT NULL,
  rows_synced BIGINT NULL,
  requested_by_user_id CHAR(26) NULL,
  created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  started_at DATETIME(6) NULL,
  finished_at DATETIME(6) NULL,
  origin VARCHAR(16) NOT NULL DEFAULT 'manual',
  mode VARCHAR(16) NOT NULL DEFAULT 'changes',
  UNIQUE KEY connector_syncs_active_uq (connector_id, active_key)
);
CREATE TABLE IF NOT EXISTS foundry_ontologies (
  id CHAR(26) NOT NULL PRIMARY KEY,
  workspace_id CHAR(26) NOT NULL,
  name VARCHAR(120) NOT NULL,
  current_version_id CHAR(26) NULL,
  deleted_at DATETIME(6) NULL
);
CREATE TABLE IF NOT EXISTS foundry_ontology_versions (
  id CHAR(26) NOT NULL PRIMARY KEY,
  workspace_id CHAR(26) NOT NULL,
  ontology_id CHAR(26) NOT NULL,
  version INT UNSIGNED NOT NULL,
  format VARCHAR(16) NOT NULL,
  definition JSON NOT NULL
);`
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			fmt.Fprintln(os.Stderr, "init ch05 schema:", err)
			os.Exit(1)
		}
		st = store.NewMySQL(db, labWorkspaces{})
		prevTick := *onTick
		*onTick = func(tctx context.Context) {
			prevTick(tctx)
			claimed, err := st.ClaimConnectorSync(tctx, workerID, 30*time.Second)
			if err != nil {
				log.From(tctx).Error("claim connector sync failed", "err", err)
				return
			}
			if claimed != nil {
				log.From(tctx).Info("claimed connector sync",
					"worker_id", workerID, "sync_id", claimed.ID,
					"connector_id", claimed.ConnectorID, "attempts", claimed.Attempts)
			}
		}
	}

	mux.HandleFunc("POST /v1/syncs", func(w http.ResponseWriter, r *http.Request) {
		if st == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "pass -db-dsn to enable MySQL lease queue"})
			return
		}
		var req struct {
			WorkspaceID string `json:"workspace_id"`
			ConnectorID string `json:"connector_id"`
			Origin      string `json:"origin"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		if req.WorkspaceID == "" {
			req.WorkspaceID = "ws_demo"
		}
		sync := &model.ConnectorSync{
			ID:          id.New(),
			WorkspaceID: req.WorkspaceID,
			ConnectorID: req.ConnectorID,
			Origin:      model.ConnectorSyncOrigin(req.Origin),
		}
		err := st.EnqueueConnectorSync(r.Context(), sync)
		if errors.Is(err, store.ErrConflict) {
			writeJSON(w, http.StatusConflict, map[string]any{"error": "connector already has an active sync", "conflict": true})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"id": sync.ID, "status": "queued"})
	})

	mux.HandleFunc("POST /v1/ontologies/{id}/current", func(w http.ResponseWriter, r *http.Request) {
		if st == nil || db == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "pass -db-dsn to enable MySQL ontology CAS"})
			return
		}
		ontID := r.PathValue("id")
		var req struct {
			VersionID string  `json:"version_id"`
			Expected  *string `json:"expected"`
			Seed      bool    `json:"seed"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		if req.Seed {
			_, _ = db.ExecContext(r.Context(), `INSERT IGNORE INTO foundry_ontologies (id, workspace_id, name) VALUES (?, 'ws_demo', 'demo')`, ontID)
			_, _ = db.ExecContext(r.Context(), `INSERT IGNORE INTO foundry_ontology_versions (id, workspace_id, ontology_id, version, format, definition) VALUES (?, 'ws_demo', ?, 1, 'foundry_v1', '{}')`, req.VersionID, ontID)
		}
		err := st.SetCurrentOntologyVersion(r.Context(), ontID, req.VersionID, req.Expected)
		if errors.Is(err, store.ErrConflict) {
			writeJSON(w, http.StatusConflict, map[string]any{"error": "version CAS mismatch", "conflict": true})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ontology_id": ontID, "current_version_id": req.VersionID})
	})
}
```

## 5.8 本章验收（完全脱离原项目，在你的 `$LEARN` 中实跑验证）

### 第一步：起一个本地 MySQL 8.0 容器

```bash
docker run -d --rm --name foundry-ch05-mysql \
  -e MYSQL_ROOT_PASSWORD=pass \
  -e MYSQL_DATABASE=foundry \
  -p 13306:3306 mysql:8.0
# 等 MySQL 就绪
until docker exec foundry-ch05-mysql mysqladmin ping -ppass --silent 2>/dev/null; do sleep 1; done
```

### 第二步：启动两个你自己的 `cmd/foundry` Worker，实测分布式租约与防并发

```bash
cd "$LEARN/backend"
# 终端 A（Worker 1，对外提供 HTTP API）
go run ./cmd/foundry \
  -listen 127.0.0.1:18081 -health-listen 127.0.0.1:18083 \
  -worker-id worker-A -tick 1s \
  -db-dsn 'root:pass@tcp(127.0.0.1:13306)/foundry'

# 终端 B（Worker 2，共享同一 MySQL，竞争认领租约）
go run ./cmd/foundry \
  -listen 127.0.0.1:18082 -health-listen 127.0.0.1:18084 \
  -worker-id worker-B -tick 1s \
  -db-dsn 'root:pass@tcp(127.0.0.1:13306)/foundry'
```

### 第三步：另开终端，逐项验证本章 4 个核心工程问题

1. **验证 `ontology.Parse` / `Validate` 严格校验与 `FoundryNormName` 三端一致归一化**

```bash
# 拼错字段 primaryKey（应被 DisallowUnknownFields 拒绝）+ 检验特殊 Unicode/缩写归一化
curl -s -X POST http://127.0.0.1:18081/v1/ontologies/validate \
  -H 'Content-Type: application/json' \
  -d '{
    "definition": {"entities": [{"name": "Customer", "primaryKey": "id"}]},
    "norm_samples": ["İstanbul", "Node.js", ".NET", "U.S. Corp.", "ΟΔΥΣΣΕΥΣ"]
  }'
echo
```

预期输出：`"valid":false,"stage":"parse"`（准确拦截未知字段 `primaryKey`），同时 `normalized` 中：
- `"İstanbul"` → `"istanbul"`（土耳其带点大写 `İ` 正确折叠）
- `"Node.js"` → `"node.js"`、`.NET` → `".net"`（点号保留）
- `"U.S. Corp."` → `"u s corp"`（单字母缩写与句末句号折叠为空格）
- `"ΟΔΥΣΣΕΥΣ"` → `"οδυσσευσ"`（希腊词尾 `ς → σ` 统一）

再发一份合法本体，确认校验通过（`"valid":true,"entities":1`）：

```bash
curl -sf -X POST http://127.0.0.1:18081/v1/ontologies/validate \
  -H 'Content-Type: application/json' \
  -d '{
    "definition": {
      "entities": [{
        "name": "Customer",
        "source": {"connector_id": "conn_1", "table": "customers"},
        "primary_key": "id",
        "properties": [{"name": "name", "type": "string"}]
      }]
    },
    "tables": [{"connector_id": "conn_1", "name": "customers", "columns": ["id", "name"]}]
  }'
echo
```

2. **验证 `active_key` 唯一键（同连接器重复入队被拦）+ 双 Worker `FOR UPDATE SKIP LOCKED` 认领**

```bash
# 第一次入队 conn_pg_1：应返回 HTTP 201
curl -s -w '\nHTTP %{http_code}\n' -X POST http://127.0.0.1:18081/v1/syncs \
  -H 'Content-Type: application/json' \
  -d '{"workspace_id":"ws_1","connector_id":"conn_pg_1"}'

# 紧接着再入队 conn_pg_1：应返回 HTTP 409 Conflict（UNIQUE(connector_id, active_key) 生效！）
curl -s -w '\nHTTP %{http_code}\n' -X POST http://127.0.0.1:18081/v1/syncs \
  -H 'Content-Type: application/json' \
  -d '{"workspace_id":"ws_1","connector_id":"conn_pg_1"}'

# 再入队另一个连接器 conn_pg_2（同 workspace），观察是否最多只有一个非 events 同步在运行
curl -s -w '\nHTTP %{http_code}\n' -X POST http://127.0.0.1:18081/v1/syncs \
  -H 'Content-Type: application/json' \
  -d '{"workspace_id":"ws_1","connector_id":"conn_pg_2"}'

# 等 2 秒后直接查 MySQL 验证租约归属！
sleep 2
docker exec foundry-ch05-mysql mysql -uroot -ppass foundry -e \
  "SELECT id, connector_id, status, lease_owner, attempts FROM connector_syncs;"
```

预期结果：
- 终端 A 和终端 B 中**恰好只有一个**打印了 `claimed connector sync`；
- `SELECT` 显示 `conn_pg_1` 为 `running`、`attempts=1`、`lease_owner` 为 `worker-A` 或 `worker-B` 之一；而同工作区的 `conn_pg_2` 保持 `queued`（每工作区每类最多 1 个活跃同步防饥饿规则生效！）。

3. **验证 `<=>` 乐观锁 CAS（`NULL → v1` 首次发布 + 并发过时 CAS 被拒）**

```bash
# 1) 从 NULL 首次发布 v1（expected: null）：应返回 HTTP 200
curl -s -w '\nHTTP %{http_code}\n' -X POST http://127.0.0.1:18081/v1/ontologies/ont_1/current \
  -H 'Content-Type: application/json' \
  -d '{"version_id":"ver_1","expected":null,"seed":true}'

# 2) 模拟另一个并发请求仍以为当前是 NULL 试图覆盖为 ver_2：应返回 HTTP 409 Conflict！
curl -s -w '\nHTTP %{http_code}\n' -X POST http://127.0.0.1:18081/v1/ontologies/ont_1/current \
  -H 'Content-Type: application/json' \
  -d '{"version_id":"ver_2","expected":null,"seed":true}'

# 3) 带着正确的 expected="ver_1" 升级到 ver_2：应返回 HTTP 200！
curl -s -w '\nHTTP %{http_code}\n' -X POST http://127.0.0.1:18081/v1/ontologies/ont_1/current \
  -H 'Content-Type: application/json' \
  -d '{"version_id":"ver_2","expected":"ver_1","seed":true}'
```

### 第四步：收尾、运行包内单元测试 +（可选）与原仓库对齐检查

停掉两个 `cmd/foundry` 和临时 MySQL 容器（`docker stop foundry-ch05-mysql`）后执行：

```bash
cd "$LEARN/backend"
go build ./...
go test -v ./ontology/...
go test -v ./store/model -run 'TestFoundryNormName|TestFoundryReviewDecision'
go test -v ./syncer -run 'TestSyncerChanges|TestSyncerPushed'
# 可选：核对与上游代码一致
python3 "$UPSTREAM/guide/tools/steps.py" check 05 "$LEARN"
```

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| 重复调用 `POST /v1/ontologies/ont_1/current` 传相同 `version_id` 也报 `409` | MySQL 驱动漏配 `ClientFoundRows=true`，导致值未变时 `RowsAffected() == 0` | 确认 `cfg.ClientFoundRows = true` 已开启 |
| `expected: null` 首次发布直接 `409` | SQL 写成了 `current_version_id = ?` 而非空安全等号 `<=>` | 检查 `SetCurrentOntologyVersion` 是否使用 `current_version_id <=> ?` |
| `FoundryNormName("İstanbul")` 多出组合点字符 | 未在 `ToLower` 之前将 `\u0130` 规范为 `'I'` | 检查 `FoundryNormName` 的 `strings.Map` 分支 |

**新的症状出现了**：现在我们彻底掌握了 MySQL 租约队列、同步模式决策与 `ontology.toml` / `mappings.toml` 的结构、校验、归一化和版本发布，但真实企业有几十张表和上百份文档，怎么让 **Ontology Agent** 自动起草多轮草案、生成稳定源标识与文档抽取路由，同时绝不把模型密钥写进日志？第 6 章，我们引入 `ontologyagent`、`ontologygen`、`ai` 与契约目录 `contract/`，进入 **Ontology Agent 建模与映射流水线**！
