# 第 9 章：图探索、有界表格与文档溯源高亮

**上一章留下的问题**：图谱数据与来源证据已经静静躺在 HelixDB 里，但面向业务人员和工程师的探索体验面临四个非常棘手的工程难题：
1. **怎么实时跑 Datalog 规则并解释“为什么成立”？**（比如点开 `Subscription(SUB-042)`，不仅要看到它命中了 `renewal_due` 标记，还要能展开完整的逻辑证明树 `Explain` 和原始行/文档证据 `Evidence`！）
2. **超级节点（Supernode）炸弹**：如果一个 `Plan("Enterprise")` 连着 67,000 条 `Subscription` 边，用户在图画布上双击展开它，直接 `MATCH (n)-[e]-(m)` 会瞬间拉回几十 MB 数据把图库和浏览器一起卡死！
3. **内部账本污染界面**：图里混着 `FoundryEvidence`、`FoundryReview` 等 11 种系统节点、7 种 `FOUNDRY_*` 边，每个业务节点上还有 `foundry_load`、`account_name__nn`、`entity_key`——怎么干净隐藏它们，并给每个节点算出人类可读的标题？
4. **文档原文高亮错位**：Rust 引擎返回的引文区间 `(start, end)` 是 **UTF-8 字节偏移**，而浏览器 JavaScript 字符串用的是 **UTF-16 码元下标**！只要文档里出现中文、破折号 `—` 或 Emoji，直接 `text.slice(start, end)` 就会全篇错位；而且 Markdown 渲染成 HTML AST 后，一条跨越加粗 `**bold**` 的引文如果硬插 `<mark>` 标签会直接破坏 DOM 结构！

**本章要回答**：Helix Foundry 是如何通过 **`foundry-read` 7 类实时规则读取**、**超级节点保护与 Hub 种子采样**、**有界表格 Records** 以及 **UTF-8→UTF-16 偏移映射 + `rehypeMarks` AST 安全高亮** 优雅解决这四个难题的？

```text
先看哪一层要改：
services/foundry-read/     新建    封装 Agent.Read（单工作区最多 4 并发、单响应 <=3 MiB、统一预算）
web/shared/foundry-read.ts 新建    7 类 Read 契约类型与零信任防御性解析（含证明树防环校验！）
web/explore/               新建    naming.ts（可读名与 Stamp 过滤）、seeding.ts（Hub 采样）、queries.ts（超级节点探针与三层搜索）
web/records/               新建    有界分页表格（最大偏移 10,000、计数封顶 1,000+、折叠列检索）
web/documents/             新建    UTF-8 字节偏移对齐、MDX 原文还原、PDF 页码定位、rehypeMarks AST 高亮
```

## 本章任务卡

| | |
|---|---|
| **要解决什么** | 提供安全、快速、有界、可解释的图探索、表格浏览与文档原文高亮溯源体验 |
| **要实现什么** | `foundry-read` 服务端限流与 7 类 Read、`parseExplainResult` 证明树防环、超级节点度探针与 Hub 两跳采样、`readable`/`isFoundryStamp`、`Records` 有界查询、`utf16At` + `rehypeMarks` |
| **要调用什么** | `POST .../loads/{loadId}:read`、HelixDB `count(limit(out(node), 1001))`、`text_search_nodes`、`range(offset, offset+51)`、`TextEncoder`、Rehype HAST 树遍历 |
| **为什么这样做** | 一切图读操作必须“有界（Bounded）”且“防超级节点”；所有引擎输出按不可信数据严格校验；文档高亮在 HTML AST 的文本叶子节点级切分，兼顾格式完整与精确溯源 |

## 9.1 实时规则推理与证明服务（`services/foundry-read/` + `foundry-read.ts`）

浏览器或 MCP 客户端发 `POST /v1/.../loads/{loadId}:read`，传入最多 `MAX_READS = 20` 条读取项（`ReadItem`）。后端 `foundry-read` 服务（`backend/services/foundry-read/read.go`）做四件事：
1. **并发闸门**：每个工作区在同一副本上最多同时跑 `MaxReadsPerWorkspace = 4` 个读请求，防止大查询把 Sidecar 占满。
2. **填补上下文与默认预算**：自动填入 `database`、`load`、`ontology_toml`、`ontology_version`、`as_of`（当天日期）、受限成员的 `visibility`，以及硬预算 `DefaultReadBudget`（`Rounds: 64`, `Facts: 200,000`, `PerList: 10,000`, `Instances: 2,000,000`, `ScanEntities: 20,000`, `WallMS: 5000`）。
3. **走 `ReadProxy` 调 `Agent.Read`**，返回体积硬顶 `3 MiB`，并运行 `CheckReadResult` 契约校验。

**7 种 `ReadItem` 一网打尽所有业务读需求（`src/shared/foundry-read.ts`）：**

| Read 类型 | 用途 | 典型场景 |
|---|---|---|
| `{ entity: { type, id } }` | 查某个实体的全部派生事实、一元标记（`Flag`，如 `renewal_due`）与实时违规 | 点开侧边栏实体详情页 |
| `{ pattern: { pred, args } }` | 按谓词模式查事实（如 `derived:renewal_due` 全部命中者） | 列出所有“即将续约”的订阅 |
| `{ explain: { pred, args } }` | 返回某条派生事实的完整 **Datalog 证明树（DAG）** | 点击 `renewal_due` 旁的“为什么？” |
| `{ violations: { constraint?, entity?, after?, limit? } }` | 游标分页查存储好的约束违规记录 | 数据质量面板 |
| `{ evidence: { fact \| entity+prop, limit? } }` | 查某条关系或属性的全部来源证据（数据库表行 `row` 或文档引文 `quote`） | 点击边或属性看“谁说的？” |
| `{ query: OntologyQuery }` | 执行强类型多跳路径查询（支持过滤、`rows`/`count`/`group_count`/`aggregate`/`grouped_aggregate` 与 `days_between`/`diff`/`ratio` 表达式） | Dashboard 看板组件、业务分析 |
| `{ view: {} }` | 返回当前读者权限裁剪后的 `ontology_toml` 与 `mappings_toml` | 受限成员前端渲染自身可见 Schema |

### 防御性解析：为什么证明树解析器还要查环（`parseExplainResult`）？

前端 `src/shared/foundry-read.ts` 有一条核心原则：**“Nothing in a result is trusted”**。例如解析 `explain` 返回的证明步骤数组 `steps[]` 时，每一步引用前提下标 `premises: number[]`——前端解析器不仅校验每个下标在 `[0, steps.length)` 内，还专门跑一遍 DFS 检查**证明 DAG 中绝不存在环**，一旦发现环直接丢弃，防止递归渲染证明树时把浏览器栈爆掉！

---

## 9.2 图探索器核心算法：命名过滤、Hub 采样与超级节点保护

直接看本项目 `src/web/areas/explore/` 最精彩的三块前端图算法：

### 1. 隐藏内部账本 & 可读名称优先级（`foundry-labels.ts` & `explore/naming.ts`）

- **系统标签隔离**：任何以 `"Foundry"` 开头的点标签（11 种：`FoundryDocument`/`FoundrySection`/`FoundryMention`/`FoundryEvidence`/`FoundryChunk`/`FoundryReview`/`FoundrySwept`/`FoundryViolation`/`FoundryTx`/`FoundryVersion`/`FoundryLoad`）和以 `"FOUNDRY_"` 开头的边标签（7 种），在普通业务探索模式里通过 `excludeEdgePrefix: "FOUNDRY_"` 一律屏蔽。
- **内部属性过滤 (`isFoundryStamp` & `isInternal`)**：所有节点上的 `foundry_load`，业务节点上的所有 `foundry_*`、`entity_key`、`norm_name`、`fact_key`、`ontology_version`、`<prop>__nn`、`<prop>__id` 都不在属性面板显示，也不参与普通全文模糊搜索。
- **可读名计算 (`readable`)**：严格按 4 级优先级计算节点标题：
  1. 该类型在 `ontology.toml` 中声明的 `names` 属性列表中第一个非空值（如 `Account.account_name` → `"Northwind Traders"`）；
  2. 否则把 `key` 属性值用 `" · "` 拼起来（如 `MonthlyUsage` → `"ACC-007 · 2026-10-01"`）；
  3. 否则取节点存储的 `name` 属性；
  4. 兜底返回 `#<dbId>`。

### 2. 超级节点保护：为什么用 `count(limit(out(node), 1001))` 而不是 `count(in_e(node))`？

这是本项目实测 HelixDB 后沉淀出的黄金性能规则（见 `src/web/areas/explore/explorer/lib/queries.ts`）：

- 在 HelixDB 上，对一个拥有 **67,000 条边**的超级节点执行 `in_e(node)` 需要逐条读取边记录，耗时约 **1 秒**；
- 而执行 **`count(limit(out(node), 1001))`** 和 **`count(limit(in(node), 1001))`** 只解码邻接表并在第 1001 个邻居处**立即提前终止**，耗时仅约 **20 毫秒**（快 50 倍）！

因此探索器定下铁律：
- 批量探针（`probeBatch = 20`）发现某节点度数超过 `degreeThreshold = 1000`，立刻给它打上“超级节点”标记——**绝不自动连线、绝不自动展开**，除非用户显式确认；如果任何一次探针耗时超过 `PROBE_SLOW_MS = 1500ms`，立刻停止后台自动探测，保护图库。
- 单节点展开（`buildNeighborhoodRequest`）每方向硬限 `neighborLimit = 50`（多查 1 条做“还有更多”哨兵），用 `$id > $after` 做游标翻页！

### 3. 本体驱动的 Hub 种子初始化（`seeding.ts`）与三层搜索

刚打开一张有 5 万个节点的图时，画布上该先画什么？全量拉取必死，纯随机采样画出来全是互不相连的孤点！

`seeding.ts` 的做法非常聪明：
1. 看当前本体 `ontology.toml`，挑出**关联边数最多的前 `hubTypes = 3` 个核心业务类型**（在 Acme Corp 里正好是 `Account`、`Subscription`、`Ticket`）；
2. 每类只取 `candidates = 48` 个节点，先跑轻量的度探针，避开超级节点，选出 `seeds = 20` 个连通性好的非超大节点；
3. 向外做有界两跳扩张：第 1 圈每个节点最多扩 `perNode = 8` 个邻居，第 2 圈最多 `outerPerNode = 3`，总预算封顶 `budget = 320` 个节点；
4. 最后补齐这 320 个可见节点之间的边（上限 `connectEdgeBudget = 5000`）——一打开图谱，呈现出来的就是一张结构饱满、关系清晰、加载时间不到 1 秒的业务核心网络！

而图搜索（`buildSearchRequest`）故意拆成**两个独立请求**：
- **快通道**：按 ID 精准点查 + BM25 全文索引 `text_search_nodes`（因为 BM25 跨 Load，所以按 `overFetch` 放大取回再按 `foundry_load` 过滤）；
- **慢通道**：单独发一条 `explorer_search_contains` 模糊匹配，这样慢扫描绝对不会拖垮或连带失败快通道的即时结果！

---

## 9.3 有界表格视图：`Records`（`src/web/areas/records/`）

图画布适合看关系拓扑，但业务同学做对账时经常想看“给我把所有 `Invoice` 按表格列出来，筛选 `status = overdue`”。

`Records` 视图本质上是把 HelixDB 节点映射成高性能分页表格，所有边界全部锁死（`RECORDS_LIMITS`）：
- **类型计数零扫描**：左边栏每种实体类型的数量完全来自 HelixDB 位图索引计数（批量提交 `typeCountsRequests`）。
- **单页有界查询**：`range(offset, offset + 51)`（每页 50 行，多取 1 行判断是否有下一页），`maxOffset = 10_000`（最多翻 200 页）；筛选与搜索计数硬顶 `countCap = 1000`（超过直接展示 `"1,000+"`）。
- **排序与搜索走 `<prop>__nn` 折叠索引**：对姓名/公司名列排序和模糊搜索时自动命中归一化后的 `<prop>__nn` 列，做到大小写与重音符号不敏感！

---

## 9.4 文档溯源与 AST 安全高亮（`src/web/areas/documents/`）

最后看一个极其细腻的前端算法：**点击问答引用 `[c1]` 或图谱里的 `FoundryEvidence`，跳到文档阅读器并把原文里精确对应的那句话高亮出来。**

### 步骤 1：UTF-8 字节偏移 → JavaScript UTF-16 码元下标（`documents/model.ts`）

Rust 引擎存进 HelixDB 的 `(start, end)` 是 `str` 的 **UTF-8 字节下标**。但在 JavaScript 里，一个汉字占 3 个 UTF-8 字节、却只占 1 个 UTF-16 码元；一个 Emoji（如 `🚀`）占 4 个 UTF-8 字节、占 2 个 UTF-16 码元（代理对）！

所以必须建立一张线性映射表 `utf16At(text)`：

文件：`web/documents/offsets.ts`

<!-- file: web/documents/offsets.ts -->

```ts
// utf16At 返回一个数组 map：map[utf8ByteOffset] = 对应的 JS 字符串 UTF-16 下标。
export function utf16At(text: string): Int32Array {
  const enc = new TextEncoder();
  const totalBytes = enc.encode(text).length;
  const map = new Int32Array(totalBytes + 1);
  let bytePos = 0;
  let u16Pos = 0;

  // for..of 按 Unicode 码点遍历（自动把 Emoji 代理对视为一个完整码点！）
  for (const ch of text) {
    const cp = ch.codePointAt(0)!;
    // 根据 UTF-8 编码规则算出该码点占几字节：
    const bytes = cp <= 0x7f ? 1 : cp <= 0x7ff ? 2 : cp <= 0xffff ? 3 : 4;
    const u16Len = cp > 0xffff ? 2 : 1;
    for (let b = 0; b < bytes; b++) {
      map[bytePos + b] = u16Pos;
    }
    bytePos += bytes;
    u16Pos += u16Len;
  }
  map[totalBytes] = u16Pos;
  return map;
}

// spanOf 把引擎给的 UTF-8 字节区间 [start, end) 转为安全可用的 JS 切片区间。
// 并核对切片结果是否等于 quote，若偶发漂移则回退到 indexOf(quote)！
export function spanOf(text: string, map: Int32Array, start: number, end: number, quote?: string): [number, number] | null {
  if (start >= 0 && end <= map.length - 1 && start < end) {
    const from = map[start];
    const to = map[end];
    if (!quote || text.slice(from, to) === quote) {
      return [from, to];
    }
  }
  if (quote) {
    const idx = text.indexOf(quote);
    if (idx >= 0) return [idx, idx + quote.length];
  }
  return null;
}
```

### 步骤 2：重叠加权区间切分 + `rehypeMarks` AST 安全包裹（`documents/marks.ts`）

同一份会议纪要的同一句话里，可能**同时叠加着 3 个高亮**：
- 整句 `[60, 120)` 是一条 `promised_to` 关系的证据引文；
- 里面的 `[78, 87)` 是实体提及 `Northwind`；
- URL 锚点 `#s0-60-120` 正在聚焦它！

本项目分两步处理得滴水不漏：
1. **`segments()` 扫描线切分**：把所有重叠区间按端点切成互不重叠的 `MarkRun` 切片，每个切片携带它所覆盖的全部标签集合。
2. **`rehypeMarks` 插件在 HAST（HTML 抽象语法树）上做文本节点级包裹**：
   - 利用 Markdown 解析器给每个 HAST 文本节点保留的源码偏移 `node.position`，用二分查找 `runAt` 定位落在该文本节点内的 `MarkRun`；
   - **只在纯文本叶子节点内部**把文字拆成 `[普通文本, <mark>高亮文本</mark>, 普通文本]`！
   - 哪怕一条引文横跨了 `**Northwind** 承诺了 \`$5000\`` 里的 `<strong>` 和 `<code>` 标签，`<mark>` 会乖乖分别包在 `<strong>` 里面的文本和 `<code>` 里面的文本上，**绝不会产出 `<strong><mark>foo</strong></mark>` 这种非法 HTML**；而且如果父节点在 `<a>` 链接内，会打上 `dataInLink` 避免套嵌交互冲突！
3. **MDX 原文还原与 PDF 页码**：
   - 第 4 章用 `BlankMDX` 把代码抹成了等长空格；渲染时 `originalSections()` 用原始 MDX 文件对应字节把空格填回原文，**因为长度完全相等，所有高亮偏移 1 字节都不偏！**
   - PDF 文本里的 `\f` 换页符位置由 `sectionPages()` 扫一遍建表，鼠标移到任何引文上立刻就能显示“第 4 页”。

### 走一遍：一段含中文和加粗的引文高亮

原文（UTF-8）：`**Northwind** 承诺提供 **5000美元** 服务抵扣。`
- 引擎返回证据区间 UTF-8 字节 `[0, 48)`。
- `utf16At` 算出 10 个汉字（30 字节）对应 10 个 UTF-16 码元，准确映射到 JS 切片 `[0, 28)`。
- `rehypeMarks` 遍历 HAST，分别把 `<strong>` 里的 `"Northwind"`、中间文本 `" 承诺提供 "`、`<strong>` 里的 `"5000美元"` 和末尾 `" 服务抵扣。"` 包上 `<mark data-kind="evidence">`，Markdown 加粗排版纹丝不动，点击高亮立刻弹出侧边栏展示 `Commitment —[promised_to]→ Account`！

### 检查点

1. 给 `utf16At` + `spanOf` 写单测：输入同时包含 ASCII、中文、`—` 和 `🚀` 的字符串，验证任意 UTF-8 字节切片都能 100% 还原原句。
2. 对着含 2000 个子节点的模拟 `Plan` 节点执行 `count(limit(out(node), 1001))`，验证返回 `1001` 并正确触发前端超级节点保护，不再自动展开全部 2000 条边。

**新的症状出现了**：现在人类已经在 Web 界面里把图谱看得清清楚楚了。但企业落地知识图谱，最终还要让**业务系统、外部 AI Agent（如 Claude Code / Cursor / 自研客服 Bot）和团队 BI 看板**能自动化地、可靠地召回图谱里的知识——而且绝不能出现幻觉胡说、绝不能因为外部 Agent 读了恶意文档就偷偷删库、绝不能在公开看板里泄露内部 ID 和过滤条件！第 10 章，我们彻底打通**业务层召回与外部集成**！
