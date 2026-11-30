# 附录 B：功能覆盖与源码入口

覆盖基准为提交 `8bd8f2a7`（Ontology Agent 契约版本 `4.26.0`）。以该版本的单机入口（[cmd/foundry/run.go](../backend/cmd/foundry/run.go)）、[10 个后台 Worker](../backend/workers/)、[2 个独立服务](../backend/services/)、[15 种连接器目录](../backend/connector/connector.go)、[14 个 Ontology Agent RPC](../backend/pb/proto/ontology_agent/v1/agent.proto) 和 [12 个前端业务区域](../src/web/areas/) 为入口查源码。

| 覆盖等级 | 读者在教程里做什么 |
| --- | --- |
| **逐章实现** | 用正文给出的核心结构体、函数或分支亲手接起该功能的主流程，再运行对应检查点 |
| **部分展开** | 正文写过关键算法或其中一段核心代码，其余外围分支、生产细节或完整驱动适配对照原项目源码追读 |
| **架构拆解（配套源码）** | 正文完整讲清设计意图、状态机、协议契约与调用链，未单独手写代码，完整实现见本仓库对应源码 |
| **明确跳过** | 认证登录、计费订阅、邮件提醒、营销着陆页与托管多租户胶水等非核心外围逻辑，不在本指南范围内 |

本仓库包含 **374 个非测试 Go 源文件（`backend/`）**、**406 个 TS/TSX 文件（`src/`）**、**`agent-host/` 本地代理** 与 **`contract/ontology_agent/`（11 份 JSON Schema）**。本指南采取**教学提炼版从零实现**路线：**正文实际给出 26 个完整/增量文件代码块（合计 2,043 行手写代码）**，聚焦把整条核心链路与关键工程防线（租约队列、凭证密封、快照差分、防炸弹预算、字节保长脱敏、名称归一化、只读代理防走私、DAG 防环、UTF-8 偏移高亮、分层抽样）写透；其余完整驱动、15 种连接器全量实现、gRPC 生成件、UI 页面组件和托管扩展仍以原项目源码作为最终对照树。下表如实按教学深度逐项列出边界，避免误以为“2,043 行代码等于原项目全部源码”。

---

## 一、入口、控制面与异步任务底座

| 原项目功能 | 教程覆盖 | 实际写过什么，还有哪段需对照原项目源码 | 章节与源码 |
| --- | --- | --- | --- |
| 单机入口、数据库打开与逆序停机 | **逐章实现** | 手写 `main.go`、`run.go`、`openDB`（`ClientFoundRows=true`）、`component` 接口与 `slices.Backward` 逆序优雅停机；`koanf` 分层配置、`init-secrets` 原子密钥生成、`dig` DI 装配与 `/readyz` 探针按原项目源码追读 | [第 2 章](02-walking-skeleton.md)、[run.go](../backend/cmd/foundry/run.go)、[config.go](../backend/cmd/foundry/config.go)、[secrets.go](../backend/cmd/foundry/secrets.go) |
| MySQL 队列、`active_key` 与泛型租约 `claimLease` | **逐章实现** | 手写 6 张核心队列/元数据表 DDL、`claimLease[T]`（`FOR UPDATE SKIP LOCKED` + 认领即递增 `attempts`）、`RenewLease`、`Finish*` 释放 `active_key=NULL` 与 `RequeueSync`；完整迁移表、工作区公平并发子查询、InnoDB 全局加锁顺序按原项目源码追读 | [第 2 章](02-walking-skeleton.md)、[store.go](../backend/store/store.go)、[connector_syncs.go](../backend/store/connector_syncs.go) |
| 通用 Worker 心跳与优雅退回 | **逐章实现** | 手写 `loopWorker`（`lease/3` 续约心跳、失租即 `cancel()`、`context.WithoutCancel` 落终态）与 4 个骨架 Worker；Prometheus 指标包装、启动清临时文件 `sweepTemp`、多并发信号量池与 6 个伴生定时循环（调度/清槽/回收快照）按原项目源码追读 | [第 2 章](02-walking-skeleton.md)、[worker.go](../backend/server/tasks/worker.go)、[sync-worker](../backend/workers/foundry-sync-worker/) |
| gRPC + `grpc-gateway` (`bufconn`) 统一前端 | **架构拆解（配套源码）** | 第 2 章用标准库 `http.ServeMux` 保持一致的 REST 路径形态跑通主线；真实 `bufconn` 内联网关、panic 恢复/日志中间件与 `.proto` 生成件对照原项目源码 | [第 2 章](02-walking-skeleton.md)、[endpoint.go](../backend/server/endpoint/endpoint.go)、[pb/proto](../backend/pb/proto/) |

---

## 二、多源数据接入、连接器、文件源与文档解析

| 原项目功能 | 教程覆盖 | 实际写过什么，还有哪段需对照原项目源码 | 章节与源码 |
| --- | --- | --- | --- |
| 凭证轮换密封 `secretbox` | **逐章实现** | 手写完整 `Keyring`（AES-256-GCM、`NewKeyring`、`Seal`、`Open`、绑定 `keyID` + `context` 的 `associatedData`、`ErrOpen` 不透明报错） | [第 3 章](03-connectors-and-sync.md)、[secretbox.go](../backend/pkg/secretbox/secretbox.go) |
| 连接器接口族与注册目录（15 种源） | **部分展开** | 手写核心接口 `Kind`、`Targeted`、`SnapshotKind`、`ChangeReader`、`Releaser`、`DocumentKind` 与 `Source`/`Table`/`Discovery`；15 种连接器具体实现（PG/MySQL/S3/Stripe/GitHub/Linear/Slack/Notion/Google/Granola/PostHog/WorkOS/Cal.com/Databuddy/Events）及 `Catalog` 对照原项目源码 | [第 3 章](03-connectors-and-sync.md)、[connector.go](../backend/connector/connector.go)、[changes.go](../backend/connector/changes.go) |
| SSRF 与 DNS Rebinding 防护 `Guard` | **架构拆解（配套源码）** | 正文讲清先解析 DNS、拒绝任一内网/回环/CGNAT/NAT64 IP、直拨已检验 IP 并禁用代理与重定向的机制；完整 IP 判定器与 `DialContext` 实现对照原项目源码 | [第 3 章](03-connectors-and-sync.md)、[guard.go](../backend/connector/guard.go) |
| PostgreSQL 统一快照与 `pgoutput` CDC | **架构拆解（配套源码）** | 正文详述 `pg_catalog.pg_constraint`、`row_to_json`、`RepeatableRead` 单事务快照、`EXPORT_SNAPSHOT`、按主键回查防 TOAST 缺失及 DDL 签名检测；MySQL Binlog/GTID 与 PG 复制槽协议代码对照原项目源码 | [第 3 章](03-connectors-and-sync.md)、[postgres.go](../backend/connector/postgres.go)、[postgres_cdc.go](../backend/connector/postgres_cdc.go)、[mysql_cdc.go](../backend/connector/mysql_cdc.go) |
| 不可变快照、`Digest` 与差分 `Compare`/`Merge` | **逐章实现与部分展开** | 手写 `Writer`（行/字节双限）、`HashLine`、顺序无关 `Digest`（last-writer-wins）与 `Compare`（生成 `upsert`/`delete` 批次）；磁盘 `ChangeSet`、`Merge` 原样字节拷贝、版本列防旧重放与 `MergeBatches` 对照原项目源码 | [第 3 章](03-connectors-and-sync.md)、[snapshot.go](../backend/snapshot/snapshot.go)、[changes.go](../backend/snapshot/changes.go) |
| 同步编排器 `Syncer` | **架构拆解（配套源码）** | 正文完整走通 `readMode()` 6 条件增量判定、定期对账、租约保护发布 `withConnectorSyncLease`、快照墓碑回收与刷新触发；OAuth Token 刷新重试、文档流预算暂停与并发发布实现对照原项目源码 | [第 3 章](03-connectors-and-sync.md)、[syncer.go](../backend/syncer/syncer.go)、[documents.go](../backend/syncer/documents.go) |
| API 推送事件源（`foundry-events`） | **架构拆解（配套源码）** | 正文讲清推送批次 `seq` 分配、`Dense` 列补齐、防御链与文本渲染；完整 `events/` 校验/窗口渲染与公开入口服务对照原项目源码 | [第 3 章](03-connectors-and-sync.md)、[第 8 章](08-data-governance.md)、[events/](../backend/events/)、[foundry-events](../backend/services/foundry-events/handler.go) |
| S3 Presigned PUT 直传与防泄漏预约 | **架构拆解（配套源码）** | 正文讲清 4 类 S3 路径布局、3 步直传校验状态机与 `foundry_document_purges` 预约清理；完整 API 与 S3 存储封装对照原项目源码 | [第 4 章](04-files-and-documents.md)、[api/documents.go](../backend/api/documents.go)、[document.go](../backend/document/document.go) |
| 文件源分组与两遍流式推断（`filesource`） | **部分展开** | 手写 `budgetReader`（防 Zip-Bomb 共享预算 + 探 1 字节精确 EOF），讲清 `Layout` 湖表过滤/Hive 分区提取与类型格合并；完整 CSV/JSON/Parquet 解析器与 `ParquetFooter` 范围读对照原项目源码 | [第 4 章](04-files-and-documents.md)、[budget.go](../backend/filesource/budget.go)、[layout.go](../backend/filesource/layout.go)、[table.go](../backend/filesource/table.go) |
| 文档异步读取、WASM PDFium 与 `BlankMDX` | **逐章实现与部分展开** | 手写 `PDFExtractor`（`\f` 换页拼接、扫描版识别、页/字节双限）与完整 `BlankMDX`（跳过 frontmatter/代码块/行内代码、等长空格覆盖保偏移）；`wazero` PDFium 实例池绑定、表格转写与 `foundry-document-worker` 崩溃循环熔断对照原项目源码 | [第 4 章](04-files-and-documents.md)、[pdf.go](../backend/document/read/pdf.go)、[mdx.go](../backend/document/mdx.go)、[document-worker](../backend/workers/foundry-document-worker/) |

---

## 三、Ontology 建模、Ontology Agent 与 HelixDB 知识图谱

| 原项目功能 | 教程覆盖 | 实际写过什么，还有哪段需对照原项目源码 | 章节与源码 |
| --- | --- | --- | --- |
| Ontology 语义规范（`ontology.toml` + `mappings.toml`） | **逐章实现与部分展开** | 结合真实 Acme Corp 样例完整拆解 5 类本体构件（Keyed/Named、6 原子类型、`entity_key`/`names`/`identifiers`、Links/Relations、读时 Datalog 规则与约束、`EvidenceCard`）与 3 类映射（表映射/文档抽取路由/富化），手写三端一致的 `NormName`；`foundry_v1` 手写校验与 `decodeFoundryKey` 完整编解码对照原项目源码 | [第 5 章](05-ontology-modeling.md)、[acme.json](../backend/sample/acme.json)、[ontology.go](../backend/ontology/ontology.go)、[foundry_review_decisions.go](../backend/store/model/foundry_review_decisions.go) |
| 不可变版本、CAS 发布/回滚与 `Revise` | **部分展开** | 第 2 章手写 `FOR UPDATE` 递增版本落盘，第 5 章拆解 `<=>` 乐观锁切换、决策裁剪与无 LLM `Revise` 干跑；完整 Store 与 `revise.go` 对照原项目源码 | [第 2 章](02-walking-skeleton.md)、[第 5 章](05-ontology-modeling.md)、[ontology_versions.go](../backend/store/ontology_versions.go)、[revise.go](../backend/workers/foundry-ontology-worker/revise.go) |
| Ontology Agent gRPC 客户端与 `ModelKey` 隔离 | **部分展开** | 完整梳理全部 14 个 RPC 分工，手写 `ModelKey`（`[redacted]` + 禁止 JSON/Text 序列化）与 `x-foundry-model-key` Metadata 透传；完整流式客户端与契约校验封装对照原项目源码 | [第 6 章](06-ontology-agent-pipeline.md)、[key.go](../backend/ontologyagent/key.go)、[client.go](../backend/ontologyagent/client.go) |
| 多模型提供商解析与本地探测（`ai/`） | **架构拆解（配套源码）** | 正文讲清 4 种模型角色（`draft`/`ask`/`extract`/`verify`）、6 类厂商与本地探测顺序；完整 `ai/` 密钥密封、计价表与探测实现对照原项目源码 | [第 6 章](06-ontology-agent-pipeline.md)、[ai/settings.go](../backend/ai/settings.go)、[ai/detect/](../backend/ai/detect/detect.go) |
| 多轮交互建模（`Turn` + `needs_input`） | **架构拆解（配套源码）** | 正文完整拆解 `SnapshotCache` `/work` 暂存、`turn_state` 隔离、多轮提问上限、7 天自动采纳默认答案与 `LoadRefusal` 准入条件；完整生成编排与问题校验对照原项目源码 | [第 6 章](06-ontology-agent-pipeline.md)、[generator.go](../backend/ontologyagent/generator.go)、[agentquestion.go](../backend/agentquestion/agentquestion.go) |
| 结构化 `Ingest`、Diff Reload 与文档 `Extract` | **部分展开** | 手写 `FitsChangeFile` 判定逻辑，完整拆解 Pin Sources、Create/Resolve/Sweep 三阶段、`indexes_pending` 退避、4 层降级、`Compare` 漂移检测与 S3 Artifact `$0` 重放；完整流式消费与预算拆分对照原项目源码 | [第 6 章](06-ontology-agent-pipeline.md)、[graph-worker/run.go](../backend/workers/foundry-graph-worker/run.go)、[graph-worker/changes.go](../backend/workers/foundry-graph-worker/changes.go) |
| People Enrichment（人物富化流水线） | **架构拆解（配套源码）** | 正文说明 `[enrichments]` 映射、`Clues` 流、低信任度 `0.7` 与撤回清理机制；完整 5 级过滤、context.dev 批量查询、信用预留与 `Gate` 匹配对照原项目源码 | [第 5 章](05-ontology-modeling.md)、[enrichment/](../backend/enrichment/)、[enrichment-worker](../backend/workers/foundry-enrichment-worker/) |
| HelixDB 控制面客户端与 `graphproxy` 代理围栏 | **逐章实现** | 手写完整 `helixgateway.Client`、`graphproxy.Proxy`（独立令牌、常量时间比较、头白名单、`BaseContext` 随任务取消）、`sanitizeReadOnlyBody`（防 `requestType` 别名与 JSON 重复键走私）与 `AskingQuery` `/v2/query` AST；每 30 秒绑定重检、429/503 退避重试与 `Lease - HelixTimeoutSecs` 定时围栏细节对照原项目源码 | [第 7 章](07-helixdb-and-knowledge-graph.md)、[helixgateway.go](../backend/pkg/helixgateway/helixgateway.go)、[graphproxy.go](../backend/graphproxy/graphproxy.go)、[readonly.go](../backend/graphproxy/readonly.go)、[asking.go](../backend/ontologyagent/asking.go) |
| 知识图谱实体/关系/来源证据模型与 Load 回收 | **架构拆解（配套源码）** | 正文完整绘出 `foundry_load`、`foundry_tx`、`entity_key`/`norm_name`/`<prop>__nn`、`FoundryEvidence`/`FOUNDRY_FROM_SECTION`、`FoundryReview`/`FOUNDRY_CONCERNS` 与 `DeleteLoad` 分批清理；实际写图由外部 Rust `ontology-agent` 引擎经 `graphproxy` 执行 | [第 7 章](07-helixdb-and-knowledge-graph.md)、[foundry-labels.ts](../src/shared/foundry-labels.ts)、[api/reviews.go](../backend/api/reviews.go) |

---

## 四、数据治理、图探索与文档溯源

| 原项目功能 | 教程覆盖 | 实际写过什么，还有哪段需对照原项目源码 | 章节与源码 |
| --- | --- | --- | --- |
| 审核队列、5 类决策与跨文档 `Alias` 原位回写 | **架构拆解（配套源码）** | 正文完整拆解 5 类决策语义、`StatementHash` 防 TOCTOU、`AskingQuery` 广播与 `$0` `resend` 重放、以及前端 `perDecision` ROI 排序公式；完整结算 API、批次折半拆分与 `namewords` 过滤对照原项目源码 | [第 8 章](08-data-governance.md)、[review_decisions.go](../backend/api/review_decisions.go)、[decisions.go](../backend/workers/foundry-graph-worker/decisions.go)、[queue.ts](../src/web/areas/reviews/queue.ts) |
| 自愈审计（`HealWorker` + Suggestions） | **架构拆解（配套源码）** | 正文讲清自适应页减半（60s 截断折半）、5 类 Finding 去重、`2x` 支持或新拼写重新浮现的聪明忽略状态机；完整 Worker 与 API 对照原项目源码 | [第 8 章](08-data-governance.md)、[heal-worker/run.go](../backend/workers/foundry-heal-worker/run.go)、[foundry_heal.go](../backend/store/model/foundry_heal.go) |
| 自动化工作流（`automation` DAG） | **部分展开** | 手写 Kahn 拓扑排序与直接自环阻断 `ValidateDAG`；触发器游标结算延迟、跨链深<=3 追踪、动作先标 `executing` 与人工 `:approve` 门控对照原项目源码 | [第 8 章](08-data-governance.md)、[automation/spec.go](../backend/automation/spec.go)、[automation-worker](../backend/workers/foundry-automation-worker/task.go) |
| 数据源级细粒度授权与部分可见性（`access`） | **架构拆解（配套源码）** | 正文讲清默认拒绝拦截器、`Grants.Part` 计算 `Visibility` 与属性扣留 `Withheld`、以及运行期撤权复验 `Part.Holds`；完整规则表与拦截器对照原项目源码 | [第 8 章](08-data-governance.md)、[access/grants.go](../backend/access/grants.go)、[access/rules.go](../backend/access/rules.go)、[api/access.go](../backend/api/access.go) |
| 实时规则读取服务（`foundry-read`）与证明树 | **架构拆解（配套源码）** | 正文完整梳理 7 类 `ReadItem`、并发限流与预算、`parseExplainResult` 证明树防环校验；完整服务端与前端解析器对照原项目源码 | [第 9 章](09-graph-exploration.md)、[foundry-read/read.go](../backend/services/foundry-read/read.go)、[foundry-read.ts](../src/shared/foundry-read.ts) |
| 图探索器（命名过滤、Hub 采样、超级节点、搜索） | **架构拆解（配套源码）** | 正文讲清 4 级可读名、Stamp 过滤、Hub 两跳预算采样、`count(limit(out(node), 1001))` 超级节点探针与快慢双通道搜索；完整前端查询构造与画布状态管理对照原项目源码 | [第 9 章](09-graph-exploration.md)、[naming.ts](../src/web/areas/explore/naming.ts)、[queries.ts](../src/web/areas/explore/explorer/lib/queries.ts)、[seeding.ts](../src/web/areas/explore/explorer/lib/seeding.ts) |
| 有界表格视图 `Records` | **架构拆解（配套源码）** | 正文讲清位图计数、`range(offset, offset+51)` 分页上限与 `<prop>__nn` 折叠检索；完整查询构造对照原项目源码 | [第 9 章](09-graph-exploration.md)、[records/model.ts](../src/web/areas/records/model.ts)、[records/queries.ts](../src/web/areas/records/queries.ts) |
| 文档偏移对齐与 `rehypeMarks` AST 高亮 | **部分展开** | 手写完整 `utf16At`（UTF-8 字节→UTF-16 码元）与 `spanOf` 容错切片，讲清扫描线 `segments`、`rehypeMarks` 文本叶子节点安全包裹与 MDX 还原；完整 Rehype 插件与 PDF 页码计算对照原项目源码 | [第 9 章](09-graph-exploration.md)、[documents/model.ts](../src/web/areas/documents/model.ts)、[documents/marks.ts](../src/web/areas/documents/marks.ts) |

---

## 五、业务层召回、外部集成与六层评测体系

| 原项目功能 | 教程覆盖 | 实际写过什么，还有哪段需对照原项目源码 | 章节与源码 |
| --- | --- | --- | --- |
| 多步 `Ask` 流式召回与 8 类可验证引用 | **架构拆解（配套源码）** | 正文完整拆解队列配额、限流 `boost`、500ms 批量刷事件、撤权复验、4 种终态与 8 种 `Citation.target`；完整 Worker 与前端零信任引用解析对照原项目源码 | [第 10 章](10-business-recall.md)、[ask-worker/run.go](../backend/workers/foundry-ask-worker/run.go)、[boost.go](../backend/boost/boost.go)、[ask_result.json](../contract/ontology_agent/ask_result.json) |
| HTTP Ask 幂等长轮询与业务消费示例 | **部分展开** | 手写 `scopedIdempotencyKey` 与 25 秒阶梯退避 `waitForTerminal`，拆解 `examples/ask_tool.py` 同源校验与断网恢复；完整 HTTP 路由与 OpenAPI 契约对照原项目源码 | [第 10 章](10-business-recall.md)、[integration/http.go](../backend/integration/http.go)、[ask_tool.py](../examples/ask_tool.py) |
| MCP 38 工具、两阶段确认与本地防 DNS Rebinding | **架构拆解（配套源码）** | 正文讲清 `untrustedContentNotice`、`prepare_operation`→`execute_operation` 5 分钟载荷哈希确认、Host 白名单与 3 令牌域隔离；完整 38 工具实现对照原项目源码 | [第 10 章](10-business-recall.md)、[integration/foundry.go](../backend/integration/foundry.go)、[local/integration.go](../backend/local/integration.go) |
| 内嵌助手 Founder 与本地订阅沙箱 `agent-host` | **架构拆解（配套源码）** | 正文讲清 `Tools`/`GranteeTools` 收口、`autoRun` 例外、以及 Claude Code / Codex（`config/read` fail-closed 读回校验）防 Prompt 注入沙箱；完整多厂商 LLM 客户端与代理进程对照原项目源码 | [第 10 章](10-business-recall.md)、[agent/loop.go](../backend/agent/loop.go)、[agent-host/src/run.ts](../agent-host/src/run.ts) |
| Dashboards 实时看板与脱敏公开快照 | **架构拆解（配套源码）** | 正文讲清 20 Tile 对齐 `MAX_READS`、`PublicQuery()`/`Public()` 脱敏裁剪与联级失效；完整 Spec 与快照生成对照原项目源码 | [第 10 章](10-business-recall.md)、[dashboard/spec.go](../backend/dashboard/spec.go)、[dashboard/snapshot.go](../backend/dashboard/snapshot.go) |
| 评测①：`Assess` LLM-as-a-Judge 与 5 阶段漏斗 | **架构拆解（配套源码）** | 正文讲清 0 调用短路、逐句 `claims[]`+`seq` 核验、`gaps[]` 分类、5 级 `verdict` 与 5 阶段漏斗洞察；完整 Worker 与洞察聚合对照原项目源码 | [第 11 章](11-evaluation-and-quality.md)、[ask-worker/assess.go](../backend/workers/foundry-ask-worker/assess.go)、[workflow_insights.go](../backend/api/workflow_insights.go)、[assess_result.json](../contract/ontology_agent/assess_result.json) |
| 评测②：分层随机抽样与 5% 双盲交叉复核 | **部分展开** | 手写 6 分桶 `BANDS`、`bandOf` 与 1/10 插入函数 `interleaveWithEvalSlice`，讲清服务端权威读 HelixDB 防篡改与 5% 双盲复核计算；完整前端确定性哈希调度与后端打标 API 对照原项目源码 | [第 11 章](11-evaluation-and-quality.md)、[reviews/queue.ts](../src/web/areas/reviews/queue.ts)、[api/review_labels.go](../backend/api/review_labels.go) |
| 评测③④：本体 `ReviseEval` 与三臂统计门禁 `Check` | **架构拆解（配套源码）** | 正文讲清 `EvidenceCard` 门控与三臂（`base_replay` / `base_fresh` 测底噪 / `draft`）+ `Shift` + 6 类 `Advisory` 原理；契约与调用对照原项目源码 | [第 11 章](11-evaluation-and-quality.md)、[check_result.json](../contract/ontology_agent/check_result.json)、[ontologyagent/revise.go](../backend/ontologyagent/revise.go) |
| 评测⑤⑥：活体探针 `Probe`、双向契约与全栈回归 | **架构拆解（配套源码）** | 正文梳理 5 角色探针错误码、Ollama Digest 漂移检测、Ajv + `jsonschema-go` 双向校验、Docker 全栈与真实 CLI 对抗测试；测试套件对照原项目源码 | [第 11 章](11-evaluation-and-quality.md)、[ask-worker/probe.go](../backend/workers/foundry-ask-worker/probe.go)、[agent-contract.test.ts](../tests/unit/agent-contract.test.ts)、[tests/stack/run.sh](../tests/stack/run.sh) |

---

## 六、明确跳过的非核心外围模块

为了聚焦核心数据与图谱引擎，以下存在于原项目但属于周边产品/托管运营的模块在本指南中**刻意跳过**（需要时可直接查阅原源码）：

| 跳过模块 | 作用 | 原项目源码位置 |
| --- | --- | --- |
| 认证、会话、WorkOS 登录与 CSRF BFF | 托管站点登录、Cookie 刷新与 `/papi` 代理白名单 | [src/server/](../src/server/)、[src/app/auth/](../src/app/auth/) |
| 订阅计费与同步频率套餐（`plan`） | Free/Pro 套餐与连接器/CDC 权限配额 | [backend/plan/plan.go](../backend/plan/plan.go) |
| 邮件通知与手机端提醒（`notify` / `reminder`） | SES 邮件发送与落地页提醒调度 | [foundry-notify-worker](../backend/workers/foundry-notify-worker/)、[backend/reminder/](../backend/reminder/) |
| 营销着陆页与文档媒体录制 | 官网首页、SEO 路由与文档截图录屏脚本 | [src/landing/](../src/landing/)、[tests/docs/](../tests/docs/) |
| 托管多租户适配（WorkOS Pipes 等） | 托管侧提供的 `ports.*` 宿主实现 | [backend/ports/](../backend/ports/) |

---

## 成品范围与运行验证

- **教学版 `my-foundry` 范围**：包含第 1～11 章逐步写出的核心控制面、安全原语、同步/解析/本体/代理/治理/高亮/评测关键模块，以及本地 `docker-compose.yaml`（MySQL 8 + SeaweedFS + HelixDB + Acme Postgres）。
- **外部运行时依赖**：Rust 编写的 `ontology-agent` Sidecar 引擎（其源码不在本仓库内，通过镜像 `ghcr.io/helixdb/ontology-agent:0.1.3` 或符合 `contract/ontology_agent/4.26.0` 的本地桩联调）、HelixDB（`ghcr.io/helixdb/helixdb:v0.0.16`）、SeaweedFS、MySQL、PostgreSQL 以及外部 LLM API / 本地 Ollama。
- **验证边界**：本指南属于源码级从零教学文档，未附带自动化回放脚本；各章末尾的检查点（MySQL 租约防重入、S3 快照摘要与 Delta、WASM PDF / `BlankMDX`、`NormName` / CAS 发布、`ReadProxy` 防重复键走私、DAG 防环、`utf16At` 偏移、HTTP Ask 202 幂等、分层抽样与 Schema 校验）由读者按章节顺序边写边跑，也可运行原仓库的 `go test ./...`、`pnpm test`、`pnpm e2e` 与 `pnpm e2e:stack` 对照验证。

---

## 调用链速查

```text
[1] 多源接入与文档准备（第 3、4 章）
POST /v1/connectors → secretbox.Seal(AAD="connector:<id>") → Guard 验 IP → QueueSync (active_key=1)
└─ foundry-sync-worker: claimLease (SKIP LOCKED)
   └─ syncer.Run → Discover → readMode(changes vs full)
      ├─ full:    Start(导出 PG 快照/CDC 槽) → SourceSnapshot → snapshot.Writer → Digest 未变则跳过 / 变化则 Compare → 上传 S3
      └─ changes: Changes(WAL 回查主键) → ChangeSet.Merge → 新快照 + Delta 批次 → 标记下游 OweFoundryRefreshes
POST CreateDocument → Presigned PUT 直传 S3 → CompleteUpload (Verify SHA-256) → foundry-document-worker
   └─ CSV/Parquet → filesource 两遍 Scan → rows.jsonl.gz  |  PDF → wazero WASM PDFium → \f 分页 .txt

[2] Ontology 交互建模与发布（第 5、6 章）
POST /v1/ontologies/{id}/generations → QueueGeneration (active_key=1)
└─ foundry-ontology-worker: SnapshotCache 暂存表与样本文件到 /work
   └─ Agent.Turn (gRPC 127.0.0.1 + x-foundry-model-key)
      ├─ needs_input → 存 turn_state & questions → 人回答 :answer（或 7 天自动采纳推荐项）→ 下一轮 Turn
      └─ done (Rules.Evaluated == Rules.Count) → 写入不可变 ontology_versions (ontology.toml + mappings.toml)
POST :revise → Agent.Revise (挂只读 ReadProxy 在当前 Load 干跑 Datalog → 输出 EvidenceCard)

[3] 构建 HelixDB 知识图谱（第 6、7 章）
POST /v1/ontologies/{id}/loads → foundry_load_jobs (active_key=1, LoadID == JobID)
└─ foundry-graph-worker: Pin Sources → 起临时 graphproxy.Proxy (租约硬围栏 Lease - HelixTimeoutSecs)
   ├─ Ingest (Create Pass → Resolve Pass → Sweep Pass) 或 Apply (FitsChangeFile → Diff Reload)
   │  └─ Proxy 校验令牌与头白名单 → helixgateway.Client POST /v2/query → HelixDB
   │     写入：业务点/边(带 foundry_load, entity_key/norm_name, <prop>__nn) + FoundryEvidence + FoundryViolation
   └─ Extract (下载 S3 制品 $0 重放 / 预算内抽新文档，artifact 先落 S3)
      └─ 写入：新实体/属性/边 + FoundryEvidence(FOUNDRY_FROM_SECTION) + FoundryReview(FOUNDRY_CONCERNS)

[4] 数据治理、图探索、业务召回与持续评测（第 8、9、10、11 章）
├─ 治理：审核队列 (1/10 分层抽样 + 5% 双盲) → 5 类决策 + AskingQuery 跨文档广播 → GraphWorker resend ($0 原位回写)
│       夜间 HealWorker → Agent.Audit (自适应页减半) → Suggestions (2x 支持/新拼写重新浮现) → 驱动下一版建模
├─ 探索：POST :read → foundry-read → ReadProxy (防重复键走私) → Agent.Read (7 类读取 + 证明树)
│       Explorer (Hub 采样 + count(limit(out,1001)) 防超级节点) / Records (range 分页) / Documents (utf16At + rehypeMarks)
├─ 召回：POST /v1/ontologies/{id}/ask (Idempotency-Key + 25s 长轮询 200/202) 或 /mcp (38 工具 + 两阶段确认)
│       └─ foundry-ask-worker: boost + ReadProxy → Agent.Ask → 500ms 刷事件 → 撤权复验 → 输出 8 类可验证 Citation
└─ 评测：用例运行结束 → AskWorker.assessor → Agent.Assess → 逐句 claims + gaps + verdict → 5 阶段漏斗洞察
```

---

## 手写单元与原项目源码位置

下表列出正文中每一段实际手写的实现单元，以及它在当前基准提交 `8bd8f2a7` 里的精确源码位置（供边写边对照）：

| 章 | 正文手写文件 / 实现单元 | 原项目对应源码位置 |
| --- | --- | --- |
| 1 | `docker-compose.yaml`（本地四件套编排） | [local/compose.yaml:1](../local/compose.yaml#L1) |
| 2 | `cmd/foundry/main.go`（进程入口） | [backend/cmd/foundry/main.go:27](../backend/cmd/foundry/main.go#L27) |
| 2 | `cmd/foundry/run.go`（`component`、`run`、`openDB`、`serve`） | [backend/cmd/foundry/run.go:59](../backend/cmd/foundry/run.go#L59)、[:102](../backend/cmd/foundry/run.go#L102)、[:182](../backend/cmd/foundry/run.go#L182)、[:390](../backend/cmd/foundry/run.go#L390) |
| 2 | `store/store.go`（`claimLease[T]` 泛型租约认领） | [backend/store/store.go:617](../backend/store/store.go#L617) |
| 2 | `store/schema.go` & `store/jobs.go`（队列 DDL、入队/续约/终态/重入队） | [backend/store/connector_syncs.go](../backend/store/connector_syncs.go)、[backend/store/foundry_graph_jobs.go](../backend/store/foundry_graph_jobs.go) |
| 2 | `workers/base.go` & `workers/stubs.go`（心跳续约循环与骨架 Worker） | [backend/server/tasks/worker.go](../backend/server/tasks/worker.go)、[backend/workers/foundry-graph-worker/task.go:357](../backend/workers/foundry-graph-worker/task.go#L357) |
| 2 | `cmd/foundry/front.go`（最小 REST 触发入口） | [backend/cmd/foundry/run.go:220](../backend/cmd/foundry/run.go#L220)、[backend/server/endpoint/endpoint.go](../backend/server/endpoint/endpoint.go) |
| 3 | `pkg/secretbox/secretbox.go`（`Keyring`、`NewKeyring`、`Seal`、`Open`、`associatedData`） | [backend/pkg/secretbox/secretbox.go:25](../backend/pkg/secretbox/secretbox.go#L25)、[:59](../backend/pkg/secretbox/secretbox.go#L59)、[:69](../backend/pkg/secretbox/secretbox.go#L69)、[:83](../backend/pkg/secretbox/secretbox.go#L83) |
| 3 | `connector/connector.go`（`Kind`/`Targeted`/`SnapshotKind`/`ChangeReader`/`Releaser`） | [backend/connector/connector.go:19](../backend/connector/connector.go#L19)、[:46](../backend/connector/connector.go#L46)、[backend/connector/changes.go:124](../backend/connector/changes.go#L124) |
| 3 | `snapshot/snapshot.go`（`Writer`、`Pair`、`Digest`、`Compare`） | [backend/snapshot/snapshot.go:167](../backend/snapshot/snapshot.go#L167)、[backend/snapshot/changes.go:21](../backend/snapshot/changes.go#L21)、[:129](../backend/snapshot/changes.go#L129)、[:299](../backend/snapshot/changes.go#L299) |
| 4 | `filesource/budget.go`（`budgetReader` 防压缩炸弹预算） | [backend/filesource/budget.go:31](../backend/filesource/budget.go#L31) |
| 4 | `document/read/pdf.go`（`PDFExtractor` 分页与扫描版识别） | [backend/document/read/pdf.go:106](../backend/document/read/pdf.go#L106)、[:155](../backend/document/read/pdf.go#L155) |
| 4 | `document/mdx.go`（`BlankMDX` 字节保长脱敏） | [backend/document/mdx.go:30](../backend/document/mdx.go#L30) |
| 5 | `ontology/norm.go`（`NormName` 与 `TableSourceID`） | [backend/store/model/foundry_review_decisions.go:539](../backend/store/model/foundry_review_decisions.go#L539)、[backend/ontologyagent/ask.go:154](../backend/ontologyagent/ask.go#L154) |
| 6 | `ontologyagent/key.go`（`ModelKey` 脱敏防序列化） | [backend/ontologyagent/key.go:22](../backend/ontologyagent/key.go#L22) |
| 6 | `workers/graph_diff.go`（`FitsChangeFile` 增量文件准入判定） | [backend/workers/foundry-graph-worker/changes.go:47](../backend/workers/foundry-graph-worker/changes.go#L47) |
| 7 | `pkg/helixgateway/helixgateway.go`（`NewHTTPClient`、`Client.Query`） | [backend/pkg/helixgateway/helixgateway.go:18](../backend/pkg/helixgateway/helixgateway.go#L18)、[:70](../backend/pkg/helixgateway/helixgateway.go#L70) |
| 7 | `graphproxy/proxy.go`（`Proxy`、`Serve`、`ServeHTTP`、`readQuery`） | [backend/graphproxy/graphproxy.go:147](../backend/graphproxy/graphproxy.go#L147)、[:168](../backend/graphproxy/graphproxy.go#L168)、[:197](../backend/graphproxy/graphproxy.go#L197)、[:247](../backend/graphproxy/graphproxy.go#L247) |
| 7 | `graphproxy/readonly.go`（`sanitizeReadOnlyBody` 防重复键走私） | [backend/graphproxy/readonly.go:118](../backend/graphproxy/readonly.go#L118) |
| 7 | `ontologyagent/asking.go`（`AskingQuery` HelixDB v3 AST） | [backend/ontologyagent/asking.go:51](../backend/ontologyagent/asking.go#L51) |
| 8 | `automation/dag.go`（`ValidateDAG` Kahn 拓扑排序与防自环） | [backend/automation/spec.go:319](../backend/automation/spec.go#L319)、[:440](../backend/automation/spec.go#L440) |
| 9 | `web/documents/offsets.ts`（`utf16At`、`spanOf` UTF-8 字节映射） | [src/web/areas/documents/model.ts:1103](../src/web/areas/documents/model.ts#L1103)、[:1125](../src/web/areas/documents/model.ts#L1125) |
| 10 | `integration/http.go`（`scopedIdempotencyKey`、`waitForTerminal`） | [backend/integration/http.go:115](../backend/integration/http.go#L115)、[backend/integration/foundry.go:1568](../backend/integration/foundry.go#L1568) |
| 11 | `web/reviews/sampling.ts`（`BANDS`、`bandOf`、`interleaveWithEvalSlice`） | [src/web/areas/reviews/queue.ts:65](../src/web/areas/reviews/queue.ts#L65)、[:108](../src/web/areas/reviews/queue.ts#L108)、[:135](../src/web/areas/reviews/queue.ts#L135)、[:675](../src/web/areas/reviews/queue.ts#L675) |
