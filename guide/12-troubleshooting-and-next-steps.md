# 第 12 章：收尾——高频排错清单、已知边界与自查练习

如果你从第 1 章一步步写到这里，现在手里已经有了一套与 Helix Foundry 核心架构同构的企业级本体与知识图谱平台。这一章帮你把最容易踩的坑、系统刻意保留的架构边界，以及检验自己是否真正吃透的自查题整理成速查手册。

---

## 12.1 实战高频排错清单

| 症状 | 最可能的原因 | 排查与修复（对应章节） |
|---|---|---|
| **Worker 续约动不动报 `lease lost` 误杀正常任务** | MySQL DSN 没开 `ClientFoundRows=true`，导致同毫秒 `UPDATE` 返回 `RowsAffected() == 0` | 检查 `openDB` 里 `mc.ClientFoundRows = true`（第 2 章） |
| **高并发时 MySQL 频繁报 `Error 1213: Deadlock`** | 不同事务锁表顺序不一致 | 严格遵守本项目的全局加锁顺序：`foundry_ontologies (ORDER BY created_at, id)` → `connectors` → `foundry_document_sets (ORDER BY id)` → `foundry_documents / connector_tables`（第 3 章） |
| **PostgreSQL 同步报错找不到主键或外键** | 用只读账号查了 `information_schema`，PG 对非表 owner 隐藏约束 | 改查 `pg_catalog.pg_constraint`（第 3 章） |
| **删除 PG 连接器几周后客户数据库磁盘满了** | 没删除 PostgreSQL 逻辑复制槽 `helix_foundry_<id>`，WAL 无法回收 | 实现 `Releaser.Release` 并接入后台 `ListStrandedConnectorCursors` 定期清槽（第 3 章） |
| **两次全量同步数据没变却反复上传 S3 并刷图** | 直接对 `.jsonl.gz` 文件算 SHA-256，受数据库扫描行序影响 | 改用先按 `Key` 排序的顺序无关 `snapshot.Digest`（第 3 章） |
| **S3 加载图谱中途报 `404 NoSuchKey`** | 后台快照回收任务删掉了正在运行中的加载任务所依赖的老快照 | 首次尝试时把快照钉进 `foundry_load_jobs.sources`，清理时过滤 `ListPinnedSnapshotKeys`（第 3、6 章） |
| **浏览器直传 Presigned PUT 报签名或校验和错** | 本地 SeaweedFS 与 AWS SDK 默认校验和模式不兼容，或签名地址与浏览器访问地址不同 | 配置 `RequestChecksumCalculationWhenRequired`，并让 `BaseEndpoint` 使用浏览器实际可达的 `http://localhost:8333`（第 4 章） |
| **本体草案生成成功却被拒绝加载进图谱** | 草案状态为 `budget_exhausted`，或 `Rules.Evaluated < Rules.Count` | 检查 `LoadRefusal()` 条件：只有 `done` 且所有规则完成评估的 `agent_bundle` 才允许加载（第 5、6 章） |
| **图加载卡在“建索引”或一直重跑** | HelixDB 后台仍在建属性索引，返回了 `indexes_pending` | 识别 `indexes_pending` 走不扣重试次数的退避重入队（最多等 2 小时），不要直接判失败（第 6 章） |
| **图探索器展开某个节点耗时 >10 秒甚至浏览器崩溃** | 撞上了几万条边的超级节点，或直接查了 `in_e(node)` | 改用 `count(limit(out(node), 1001))` 探针，超过 1000 边停止自动展开；分页用字面量 `limit`（第 7、9 章） |
| **中文或 MDX 文档引文高亮全部错位** | 直接拿 Rust 的 UTF-8 字节偏移去调 JS 的 `string.slice()`，或删除而非等长替换了 MDX 代码 | 引入 `utf16At` 做 UTF-8→UTF-16 映射，并用 `BlankMDX` 做等长空格脱敏（第 4、9 章） |
| **本地 Ollama 跑长 Prompt 回答莫名截断或胡言乱语** | 走了 Ollama 的 `/v1` 兼容端点无法设置 `num_ctx`，被静默截断在 4096 | 改走 Ollama 原生 `/api/chat` 并显式传 `num_ctx: 65536`，同时限制 `MaxCallsInFlight = 1`（第 6 章） |

---

## 12.2 这套架构的已知边界（知道它不能做什么，同样重要）

好工程师不仅知道系统能做什么，更清楚它的设计权衡与边界（均来自真实源码现状）：

1. **单机 HelixDB 无物理多租户隔离**：单机版所有本体的 Load 共享一个无鉴权 HelixDB 实例，靠 `foundry_load` 属性做逻辑隔离；生产多租户部署必须配合带 `ProvisionerKey` 与 `X-Helix-Tenant-ID` 的网关和租户隔离。
2. **审核/自愈审计不做跨轮次断点续传**：`foundry-heal-worker` 每次完整审计按每页 1,000 份文档遍历，上限 4 小时；如果某个高频连接器每几分钟就触发一次图谱刷新，审计会因礼让写任务而不断中断难以完成——后续可扩展为可跨轮次续传的审计游标。
3. **无内置离线黄金评测集**：本仓库聚焦在线生产评测（`Assess`、分层随机抽样、`ReviseEval`、`Check`、`Probe`），如果你要微调或自研底层抽取模型，需要在外部额外维护一份固定域的 Golden Set 配合三臂 `Check` 运行。
4. **文档原生解析覆盖面**：目前覆盖 Markdown/MDX/TXT、CSV/TSV/JSON/JSONL/Parquet 与有文本层的 PDF；扫描版纯图片 PDF（需外部 OCR）与 `.docx` 未内建解析器。
5. **图探索不提供无界最短路径搜索**：为了保证任意规模图谱下的响应时间硬可控，探索器刻意不做全图无界最短路径，而是采用 Hub 种子两跳采样 + 游标分页展开 + 业务层强类型路径查询 `OntologyQuery`。

---

## 12.3 自查题：不看指南，试着向别人讲清楚这 8 个问题

如果你能不翻前文、流利答出这 8 个问题，说明你已经彻底吃透了 Helix Foundry 的核心架构：

1. **MySQL 队列**：为什么 `active_key` 是可空的 `TINYINT`（活跃时为 `1`、结束时置 `NULL`），而不是 `BOOLEAN`？为什么 `attempts` 必须在认领时 `+1` 而不是在失败时 `+1`？
2. **数据接入**：为什么 `secretbox.Seal` 要把 `keyID` 和 `"connector:" + connectorID` 放进 AES-GCM 的 AAD？为什么 PostgreSQL CDC 消费 WAL 后还要按主键回查数据库，而不是直接用 WAL 里的列值？
3. **本体设计**：`ontology.toml` 里的 Keyed 实体和 Named 实体在 HelixDB 里分别靠什么字段锚定身份？为什么 Datalog 派生规则（`[rules.*]`）要“读时求值”而不是“写时物化”？
4. **Agent 协同**：为什么文档抽取的 LLM 制品（Artifact）要在流式回调中间就先落 S3？当工作区本月抽取预算只剩 `$0` 时，为什么依然要以 `max_usd = 0` 调用一次 `Extract`？
5. **HelixDB 安全**：`graphproxy.ReadProxy` 为什么把请求体 JSON `Unmarshal` 校验完 `request_type == "read"` 之后，还要重新 `json.Marshal` 一遍再转发？`GraphWorker` 的租约硬围栏时间为什么要设成 `Lease - HelixTimeoutSecs`？
6. **数据治理**：为什么审核一条文档里的 `"Northwind"` 消歧决策，能花 `$0` 瞬间让另外 14 份文档里的悬空关系全部连上？
7. **图探索与高亮**：在 HelixDB 上探测超级节点度数，为什么用 `count(limit(out(node), 1001))` 而不用 `count(in_e(node))`？为什么 `BlankMDX` 要用等长空格替换代码而不是直接删掉？
8. **评测体系**：审核队列为什么要每 9 张高优卡插 1 张跨 6 个置信度桶的随机卡，且由后端亲自去 HelixDB 查置信度？为什么 `Check` 自愈门禁要跑**三臂**（`base_replay` / `base_fresh` / `draft`）而不是两臂？

---

## 12.4 进阶动手练习

完成基础版 `my-foundry` 后，可以挑 1～2 个方向继续挑战：

1. **自己写一个迷你版 Ontology Agent（Python 或 Go）**：实现 `GetInfo`、`Ingest`（读 `mappings.toml` 往 HelixDB 发 `/v2/query` 写入节点/边/证据）和 `Ask`（用 Claude/OpenAI Tool Calling 查 HelixDB 并输出符合 `contract/ontology_agent/ask_result.json` 的带引用回答），并用 `ajv` 跑通契约校验！
2. **实现一个新连接器**：按第 3 章的 `Kind` + `ChangeReader` 接口，为飞书多维表格或 Jira 写一个带 `429` 退避和时间戳回拨（`ChangeOverlap = 2m`）的连接器并挂进 `Catalog`。
3. **跑一次真实三臂评测**：选 20 份自己的 Markdown 文档，改写某条 Link 的描述，分别跑 `base_replay`、`base_fresh` 和 `draft`，亲手算出底噪与 `Shift`，体会统计门禁的威力。
