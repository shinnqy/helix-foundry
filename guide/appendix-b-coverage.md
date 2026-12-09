# 附录 B：功能覆盖与源码入口

覆盖基准为固定提交 `9ffd68f0de6a686930e7ea85485f28dc1ad9cab8`（Ontology Agent 契约版本 `4.26.0`）。以该版本的单机入口（[cmd/foundry/run.go](../backend/cmd/foundry/run.go)）、[10 个后台 Worker](../backend/workers/)、[2 个独立服务](../backend/services/)、[15 种连接器目录](../backend/connector/connector.go)、[14 个 Ontology Agent RPC](../backend/pb/proto/ontology_agent/v1/agent.proto) 为后端查码入口；前端站点（[src/](../src/)）与本地订阅代理（[agent-host/](../agent-host/)）在第 12 章作为完整配套直接复用。

| 覆盖等级 | 读者在教程里做什么 |
| --- | --- |
| **逐章实现** | 用正文 `<!-- implement: ... -->` 给出的原项目真实生产函数接起主流程，并运行本章 Go 编译/单测验收 |
| **部分展开** | 亲手写过该模块最核心的算法/状态机/安全防线函数，同包内雷同连接器或辅助 helper 由 `steps.py support` 提供并对照追读 |
| **配套复用** | 正文讲清协同原理与接口契约，代码由 `steps.py support` 直接从固定提交复制（包括 11 个雷同 SaaS 连接器、前端 SPA、本地代理 `agent-host`、生成件与 SQL 迁移） |
| **明确跳过（仅作编译配套）** | 认证登录、计费订阅、邮件提醒、营销着陆页与托管多租户胶水不安排手写练习 |

最终参考树包含固定提交下完整可运行的后端、契约、本地 Compose 与前端站点。**正文实际手写 60 个原项目后端生产函数（横跨 34 个核心 Go 文件、2,447 行真实源码）**。`python3 guide/tools/steps.py audit 12` 逐字节验证全部 60 个手写片段与固定提交完全一致，`steps.py check 12 "$LEARN"` 验证最终学习目录与固定提交逐文件一致。这两个工具校验保证源码拼接与零漂移，各章业务行为以章节末尾的 `go test` 与第 12 章全栈构建为准。

---

## 一、入口、控制面与异步任务底座

| 原项目功能 | 教程覆盖 | 实际写过什么，还有哪段使用配套 | 章节与源码 |
| --- | --- | --- | --- |
| 通用 Worker 节拍与最小可运行骨架 | **逐章实现与部分展开** | 第 2 章在仅有 11 个文件的极简工作区里手写 `tasks.Tick` 与最小 `cmd/foundry/main.go`（探针 + 优雅停机）；Prometheus 指标包装 `Guarded`、`grpc-gateway` (`bufconn`) 端点与日志中间件配套 | [第 2 章](02-walking-skeleton.md)、[worker.go](../backend/server/tasks/worker.go)、[endpoint.go](../backend/server/endpoint/endpoint.go) |
| MySQL 队列、`active_key` 与泛型租约 | **逐章实现** | 手写泛型 `claimLease[T]`（`FOR UPDATE SKIP LOCKED` + 认领递增 `attempts`）；各业务队列 SQL 与嵌入式 `migrations/` 由配套提供 | [第 5 章](05-ontology-modeling.md)、[store.go](../backend/store/store.go)、[connector_syncs.go](../backend/store/connector_syncs.go) |
| 完整单机入口、DB 打开与逆序停机 | **逐章实现** | 第 11 章全部子系统就位后，把最小骨架升级为完整生产 `main`、`run`、`openDB`（`ClientFoundRows=true`）、`serve`（`errgroup` + 逆序 `Stop`）；`koanf` 分层配置、`init-secrets` 与 `dig` Worker 装配配套 | [第 11 章](11-evaluation-and-quality.md)、[main.go](../backend/cmd/foundry/main.go)、[run.go](../backend/cmd/foundry/run.go) |

---

## 二、多源数据接入、连接器、文件源与文档解析

| 原项目功能 | 教程覆盖 | 实际写过什么，还有哪段使用配套 | 章节与源码 |
| --- | --- | --- | --- |
| 轮换 AES-256-GCM 凭证密封 | **逐章实现** | 手写 `NewKeyring`、`Seal`、`Open`（含绑定 `keyID` + `context` 的 AAD 与不透明 `ErrOpen`） | [第 3 章](03-connectors-and-sync.md)、[secretbox.go](../backend/pkg/secretbox/secretbox.go) |
| SSRF 与 DNS Rebinding 防护 | **逐章实现** | 手写 `Guard.permits`（含 NAT64/6to4 递归拆包）与 `Guard.DialContext`（先解析后直拨已验 IP）；`Resolve` 与 `blockedPrefixes` 配套 | [第 3 章](03-connectors-and-sync.md)、[guard.go](../backend/connector/guard.go) |
| PostgreSQL 统一快照与流式拷贝 | **部分展开** | 手写 `SourceSnapshot`（`RepeatableRead` + `idle_in_transaction_session_timeout=0`）与 `pgCopyRows`（`row_to_json`）；`Discover` 与 `pgoutput` CDC 槽协议在同包配套 | [第 3 章](03-connectors-and-sync.md)、[postgres.go](../backend/connector/postgres.go)、[postgres_cdc.go](../backend/connector/postgres_cdc.go) |
| 其余 12 种雷同连接器（MySQL 与 11 SaaS） | **配套复用（延后至第 12 章）** | 遵循代表性选材与瘦身原则：第 3 章仅留 PostgreSQL、S3、Events 三类代表，其余 12 种雷同连接器在核心学习章节不出现，第 12 章由 `support 12` 一次性补全并恢复完整 `NewCatalog` | [第 3 章](03-connectors-and-sync.md)、[第 12 章](12-troubleshooting-and-next-steps.md)、[connector/](../backend/connector/) |
| 不可变快照摘要与差分 | **逐章实现与部分展开** | 手写顺序无关 `Digest` 与低内存哈希差分 `Compare`（含窗口表跳过删除）；`Writer` 与磁盘 `ChangeSet.Merge` 配套 | [第 3 章](03-connectors-and-sync.md)、[snapshot/changes.go](../backend/snapshot/changes.go) |
| 文件源预算与两遍类型推断 | **部分展开** | 手写 `budgetReader.Read`（防压缩炸弹与超长单行）与类型格 `join`；`Layout` 湖表过滤与 CSV/JSON/Parquet 读取器配套 | [第 4 章](04-files-and-documents.md)、[budget.go](../backend/filesource/budget.go)、[schema.go](../backend/filesource/schema.go) |
| MDX 字节保长脱敏与 WASM PDFium | **逐章实现与部分展开** | 手写 `BlankMDX`、`mdxBlanker.run` 与完整 `PDFs.Text`（`AfterFunc` 强杀、`FPDFText_GetText` 保留非 BMP 字符、`\f` 分页、扫描件检测）；Presigned PUT 直传 API 与 `foundry-document-worker` 配套 | [第 4 章](04-files-and-documents.md)、[mdx.go](../backend/document/mdx.go)、[pdf.go](../backend/document/read/pdf.go) |
| 同步编排器 `Syncer` | **部分展开** | 随 `store` 在第 5 章引入，手写 6 条件增量/全量决策 `readMode`（含定期对账与主键漂移退全量）；全量/增量主循环、OAuth 刷新与文档流并发发布配套 | [第 5 章](05-ontology-modeling.md)、[syncer.go](../backend/syncer/syncer.go) |

---

## 三、Ontology 建模、Ontology Agent 与 HelixDB 知识图谱

| 原项目功能 | 教程覆盖 | 实际写过什么，还有哪段使用配套 | 章节与源码 |
| --- | --- | --- | --- |
| Ontology 解析、校验与版本 CAS | **逐章实现与部分展开** | 手写 `ontology.Parse`、`ontology.Validate`、`FoundryNormName`、`SetCurrentOntologyVersion`（`<=>` CAS + 决策裁剪）；`decodeFoundryKey` 与其余 Store 方法配套 | [第 5 章](05-ontology-modeling.md)、[ontology.go](../backend/ontology/ontology.go)、[ontology_versions.go](../backend/store/ontology_versions.go) |
| Ontology Agent 建模与映射路由 | **逐章实现与部分展开** | 手写 `TableSourceID`、`ParseDocumentRoutes`、`NewModelKey`、`LoadRefusal`、完整多轮建模状态机 `Generator.Run`；14 RPC gRPC 桩、AI 厂商解析 `ai/` 与契约目录 `contract/` 配套 | [第 6 章](06-ontology-agent-pipeline.md)、[ask.go](../backend/ontologyagent/ask.go)、[routes.go](../backend/ontologyagent/routes.go)、[key.go](../backend/ontologyagent/key.go)、[generator.go](../backend/ontologyagent/generator.go) |
| HelixDB 网关、`graphproxy` 与图谱增量加载 | **逐章实现与部分展开** | 手写 `helixgateway.Client.Query`、`graphproxy.Serve`/`ServeHTTP`/`readQuery`、`ReadProxy.ServeHTTP`（重序列化防重复键走私）、`AskingQuery`、`fitsChangeFile` Diff Reload 准入与 `Task.renewLease` 租约硬围栏；429/503 退避 `forwarder`、People Enrichment 与 `Extract` 消费流配套 | [第 7 章](07-helixdb-and-knowledge-graph.md)、[helixgateway.go](../backend/pkg/helixgateway/helixgateway.go)、[graphproxy.go](../backend/graphproxy/graphproxy.go)、[readonly.go](../backend/graphproxy/readonly.go)、[changes.go](../backend/workers/foundry-graph-worker/changes.go)、[task.go](../backend/workers/foundry-graph-worker/task.go) |

---

## 四、数据治理、图探索后端与前端复用

| 原项目功能 | 教程覆盖 | 实际写过什么，还有哪段使用配套 | 章节与源码 |
| --- | --- | --- | --- |
| 审核决策重放与跨文档别名 | **逐章实现与部分展开** | 手写完整 `runner.decisions`（分页装载、版本过滤、毫秒截断排序、最早跨文档 `AliasDecision`）；结算 API 与 `sendSplit` 拆批配套 | [第 8 章](08-data-governance.md)、[decisions.go](../backend/workers/foundry-graph-worker/decisions.go)、[review_decisions.go](../backend/api/review_decisions.go) |
| 自愈审计（`HealWorker`） | **逐章实现** | 手写 `FoundryHealFinding.Next`（2 倍支持/新拼写重新浮现）与完整 `runner.audit`（60s 截断自适应页减半 + 写任务礼让中止） | [第 8 章](08-data-governance.md)、[foundry_heal.go](../backend/store/model/foundry_heal.go)、[heal-worker/run.go](../backend/workers/foundry-heal-worker/run.go) |
| 自动化 DAG 与数据源级授权 | **逐章实现与部分展开** | 手写 Kahn 拓扑排序 `Spec.topological` 与 `Grants.Covers`/`Part`/`Part.Holds`（含 `Withheld` 属性扣留与撤权复验）；自动化执行 Worker 与默认拒绝 gRPC 拦截器配套 | [第 8 章](08-data-governance.md)、[automation/spec.go](../backend/automation/spec.go)、[access/grants.go](../backend/access/grants.go) |
| 图探索后端（`foundry-read` + 直读审核/引文） | **逐章实现** | 手写 `reader.Read`、`workspaceLimit.acquire`、`ListFoundryReviews` 与服务端权威引文核验 `foundryFactQuote` | [第 9 章](09-graph-exploration.md)、[foundry-read/read.go](../backend/services/foundry-read/read.go)、[api/reviews.go](../backend/api/reviews.go)、[api/review_labels.go](../backend/api/review_labels.go) |
| 前端 SPA（探索/表格/文档高亮/审核队列） | **配套复用** | 按“聚焦后端、前端直接复用”原则，正文讲解协同原理，第 12 章 `support 12` 直接复制完整 `src/`、`public/` 与构建配置 | [第 9 章](09-graph-exploration.md)、[第 12 章](12-troubleshooting-and-next-steps.md)、[src/web/areas/](../src/web/areas/) |

---

## 五、业务层召回、外部集成与六层评测体系

| 原项目功能 | 教程覆盖 | 实际写过什么，还有哪段使用配套 | 章节与源码 |
| --- | --- | --- | --- |
| 多步 `Ask` 召回与中途撤权复验 | **逐章实现与部分展开** | 手写完整 `runner.run`（限流 Boost + ReadProxy 绑定重检 + `still.within` 撤权复验）与 `heldLoad.within`；500ms 流式刷库 `ask()` 配套 | [第 10 章](10-business-recall.md)、[ask-worker/run.go](../backend/workers/foundry-ask-worker/run.go) |
| HTTP Ask、本地防 DNS Rebinding 与脱敏看板 | **逐章实现与部分展开** | 手写 `serveHTTP`、`httpClientToken`、`integrationHosts`、`dashboard.PublicQuery` 与 `dashboard.Public`；MCP 38 工具两阶段确认、`agent/` Founder 循环与 `agent-host/` 配套 | [第 10 章](10-business-recall.md)、[integration/http.go](../backend/integration/http.go)、[local/integration.go](../backend/local/integration.go)、[dashboard/snapshot.go](../backend/dashboard/snapshot.go) |
| 六层生产级评测体系 | **逐章实现与部分展开** | 手写 `assessor.attempt`（LLM-as-a-Judge）、`insightTotals`（5 阶段漏斗）、`prober.probe`（5 角色活体探针）与 `reviser.run`（实景图 `ReviseEval`）；前端分层随机抽样与三臂 `check_result.json` 契约配套 | [第 11 章](11-evaluation-and-quality.md)、[assess.go](../backend/workers/foundry-ask-worker/assess.go)、[workflow_insights.go](../backend/api/workflow_insights.go)、[probe.go](../backend/workers/foundry-ask-worker/probe.go)、[revise.go](../backend/workers/foundry-ontology-worker/revise.go) |

---

## 成品范围与运行验证

- **成品范围**：执行完第 2～12 章后，`$LEARN` 包含与基准提交 `9ffd68f0de6a686930e7ea85485f28dc1ad9cab8` 逐字节一致的完整可运行后端、JSON Schema 契约、单机 Docker 编排、示例工具、本地代理 `agent-host` 和完整 Next.js 前端站点（不含 `docs/`、`.github/`、`plans/`、`tests/docs/`）。
- **外部运行时依赖**：Rust `ontology-agent` 容器镜像、HelixDB、SeaweedFS、MySQL 8、PostgreSQL 与 LLM 模型端点。
- **验证方式**：第 2～10 章每章都将本章子系统通过 `<!-- insert-before -->` 接入学习者自己的演进式 `cmd/foundry/main.go`，**100% 脱离原项目**在 `$LEARN` 中实跑 `go run ./cmd/foundry` + `curl`/本地 Docker 验收本章核心能力并附排障表，再跑包内 `go test -v` 与可选 `steps.py check <章> "$LEARN"`；第 11 章升级为完整生产 `cmd/foundry` 并实测 `init-secrets` 与评测/总装单测；第 12 章执行 `steps.py audit 12`、`steps.py check 12 "$LEARN"`、`go vet ./...` 与本地 Docker 全栈验收。

---

## 调用链速查

```text
[1] 入口与多源同步（第 2、3、4 章）
cmd/foundry: main → run (openDB[ClientFoundRows] → Migrate → Seed → buildWorkers → serve[逆序 Stop])
POST /v1/connectors → secretbox.Seal(AAD) → Guard.DialContext → claimLease (SKIP LOCKED)
└─ syncer.Run → readMode(changes vs full) → PG SourceSnapshot/pgCopyRows → snapshot.Digest/Compare → S3
POST CreateDocument → Presigned PUT → budgetReader/join (表格) | BlankMDX | WASM PDFs.Text (\f 分页)

[2] Ontology 建模、Agent 协同与 HelixDB 落地（第 5、6、7 章）
ontology.Parse/Validate · FoundryNormName · TableSourceID · ParseDocumentRoutes · SetCurrentOntologyVersion(<=> CAS)
Generator.Run (Turn + needs_input) → LoadRefusal → GraphWorker (fitsChangeFile + renewLease 硬围栏)
└─ graphproxy.Proxy (Serve/ServeHTTP/readQuery) → helixgateway.Client.Query → HelixDB POST /v2/query
   落盘：业务点/边(foundry_load, entity_key/norm_name, <prop>__nn) + FoundryEvidence + FoundryReview + FoundryViolation

[3] 治理、图探索、业务召回与六层评测（第 8、9、10、11 章）
├─ 治理：AskingQuery → runner.decisions (Alias/毫秒排序) → $0 resend
│       HealWorker.audit (自适应页减半) → FoundryHealFinding.Next (2x/新拼写)
│       automation.Spec.topological (Kahn 防环) · access.Grants (Covers/Part/Withheld/Holds)
├─ 探索：foundry-read (Read/acquire) → ReadProxy.ServeHTTP (重序列化防走私) → Agent.Read
│       api.ListFoundryReviews (复合读 FOUNDRY_CONCERNS) · api.foundryFactQuote (权威读 FoundryEvidence)
├─ 召回：AskWorker.run (Boost + ReadProxy + within 撤权复验) · integration.serveHTTP (200/202 + httpClientToken)
│       local.integrationHosts (防 DNS Rebinding) · dashboard.PublicQuery/Public (脱敏快照)
└─ 评测：assessor.attempt (LLM 裁判) → api.insightTotals (5 阶段漏斗) · prober.probe · reviser.run (ReviseEval)
```

---

## 手写单元与原项目源码位置（60 个函数）

每行是一段正文里按 `<!-- implement: ... -->` 逐字节写入的真实生产函数，行号严格对应基准提交 `9ffd68f0de6a686930e7ea85485f28dc1ad9cab8`：

| 章 | 实现单元 | 来源 |
| --- | --- | --- |
| 02 | `tasks-Tick`（另含手写最小骨架 `cmd/foundry/main.go`） | [backend/server/tasks/worker.go:89-101](../backend/server/tasks/worker.go#L89-L101) |
| 03 | `secretbox-NewKeyring` | [backend/pkg/secretbox/secretbox.go:31-54](../backend/pkg/secretbox/secretbox.go#L31-L54) |
| 03 | `secretbox-Seal` | [backend/pkg/secretbox/secretbox.go:59-66](../backend/pkg/secretbox/secretbox.go#L59-L66) |
| 03 | `secretbox-Open` | [backend/pkg/secretbox/secretbox.go:69-79](../backend/pkg/secretbox/secretbox.go#L69-L79) |
| 03 | `guard-permits` | [backend/connector/guard.go:49-68](../backend/connector/guard.go#L49-L68) |
| 03 | `guard-DialContext` | [backend/connector/guard.go:99-118](../backend/connector/guard.go#L99-L118) |
| 03 | `postgres-SourceSnapshot` | [backend/connector/postgres.go:276-306](../backend/connector/postgres.go#L276-L306) |
| 03 | `postgres-pgCopyRows` | [backend/connector/postgres.go:349-368](../backend/connector/postgres.go#L349-L368) |
| 03 | `snapshot-Digest` | [backend/snapshot/changes.go:129-143](../backend/snapshot/changes.go#L129-L143) |
| 03 | `snapshot-Compare` | [backend/snapshot/changes.go:299-373](../backend/snapshot/changes.go#L299-L373) |
| 04 | `filesource-budgetRead` | [backend/filesource/budget.go:45-67](../backend/filesource/budget.go#L45-L67) |
| 04 | `filesource-join` | [backend/filesource/schema.go:59-75](../backend/filesource/schema.go#L59-L75) |
| 04 | `document-BlankMDX` | [backend/document/mdx.go:30-34](../backend/document/mdx.go#L30-L34) |
| 04 | `document-mdxBlanker-run` | [backend/document/mdx.go:49-66](../backend/document/mdx.go#L49-L66) |
| 04 | `pdf-Text` | [backend/document/read/pdf.go:155-240](../backend/document/read/pdf.go#L155-L240) |
| 05 | `store-claimLease` | [backend/store/store.go:617-655](../backend/store/store.go#L617-L655) |
| 05 | `syncer-readMode` | [backend/syncer/syncer.go:501-526](../backend/syncer/syncer.go#L501-L526) |
| 05 | `ontology-Parse` | [backend/ontology/ontology.go:93-104](../backend/ontology/ontology.go#L93-L104) |
| 05 | `ontology-Validate` | [backend/ontology/ontology.go:108-202](../backend/ontology/ontology.go#L108-L202) |
| 05 | `model-FoundryNormName` | [backend/store/model/foundry_review_decisions.go:539-570](../backend/store/model/foundry_review_decisions.go#L539-L570) |
| 05 | `store-SetCurrentOntologyVersion` | [backend/store/ontology_versions.go:232-248](../backend/store/ontology_versions.go#L232-L248) |
| 06 | `ontologyagent-TableSourceID` | [backend/ontologyagent/ask.go:154-157](../backend/ontologyagent/ask.go#L154-L157) |
| 06 | `ontologyagent-ParseDocumentRoutes` | [backend/ontologyagent/routes.go:28-62](../backend/ontologyagent/routes.go#L28-L62) |
| 06 | `ontologyagent-NewModelKey` | [backend/ontologyagent/key.go:25-30](../backend/ontologyagent/key.go#L25-L30) |
| 06 | `ontologyagent-LoadRefusal` | [backend/ontologyagent/generator.go:168-188](../backend/ontologyagent/generator.go#L168-L188) |
| 06 | `ontologyagent-Generator-Run` | [backend/ontologyagent/generator.go:229-396](../backend/ontologyagent/generator.go#L229-L396) |
| 07 | `helixgateway-Query` | [backend/pkg/helixgateway/helixgateway.go:70-109](../backend/pkg/helixgateway/helixgateway.go#L70-L109) |
| 07 | `graphproxy-Serve` | [backend/graphproxy/graphproxy.go:168-185](../backend/graphproxy/graphproxy.go#L168-L185) |
| 07 | `graphproxy-ServeHTTP` | [backend/graphproxy/graphproxy.go:197-221](../backend/graphproxy/graphproxy.go#L197-L221) |
| 07 | `graphproxy-readQuery` | [backend/graphproxy/graphproxy.go:247-274](../backend/graphproxy/graphproxy.go#L247-L274) |
| 07 | `graphproxy-ReadProxy-ServeHTTP` | [backend/graphproxy/readonly.go:118-159](../backend/graphproxy/readonly.go#L118-L159) |
| 07 | `ontologyagent-AskingQuery` | [backend/ontologyagent/asking.go:51-62](../backend/ontologyagent/asking.go#L51-L62) |
| 07 | `graphworker-fitsChangeFile` | [backend/workers/foundry-graph-worker/changes.go:47-75](../backend/workers/foundry-graph-worker/changes.go#L47-L75) |
| 07 | `graphworker-renewLease` | [backend/workers/foundry-graph-worker/task.go:357-402](../backend/workers/foundry-graph-worker/task.go#L357-L402) |
| 08 | `graphworker-decisions` | [backend/workers/foundry-graph-worker/decisions.go:54-178](../backend/workers/foundry-graph-worker/decisions.go#L54-L178) |
| 08 | `heal-Finding-Next` | [backend/store/model/foundry_heal.go:96-121](../backend/store/model/foundry_heal.go#L96-L121) |
| 08 | `heal-audit` | [backend/workers/foundry-heal-worker/run.go:192-278](../backend/workers/foundry-heal-worker/run.go#L192-L278) |
| 08 | `automation-topological` | [backend/automation/spec.go:440-474](../backend/automation/spec.go#L440-L474) |
| 08 | `access-Grants-Covers` | [backend/access/grants.go:207-211](../backend/access/grants.go#L207-L211) |
| 08 | `access-Grants-Part` | [backend/access/grants.go:274-315](../backend/access/grants.go#L274-L315) |
| 08 | `access-Part-Holds` | [backend/access/grants.go:321-329](../backend/access/grants.go#L321-L329) |
| 09 | `foundryread-Read` | [backend/services/foundry-read/read.go:80-147](../backend/services/foundry-read/read.go#L80-L147) |
| 09 | `foundryread-acquire` | [backend/services/foundry-read/read.go:181-198](../backend/services/foundry-read/read.go#L181-L198) |
| 09 | `api-ListFoundryReviews` | [backend/api/reviews.go:49-200](../backend/api/reviews.go#L49-L200) |
| 09 | `api-foundryFactQuote` | [backend/api/review_labels.go:243-319](../backend/api/review_labels.go#L243-L319) |
| 10 | `askworker-run` | [backend/workers/foundry-ask-worker/run.go:135-220](../backend/workers/foundry-ask-worker/run.go#L135-L220) |
| 10 | `askworker-within` | [backend/workers/foundry-ask-worker/run.go:242-247](../backend/workers/foundry-ask-worker/run.go#L242-L247) |
| 10 | `integration-serveHTTP` | [backend/integration/http.go:115-174](../backend/integration/http.go#L115-L174) |
| 10 | `integration-httpClientToken` | [backend/integration/http.go:197-200](../backend/integration/http.go#L197-L200) |
| 10 | `local-integrationHosts` | [backend/local/integration.go:148-154](../backend/local/integration.go#L148-L154) |
| 10 | `dashboard-PublicQuery` | [backend/dashboard/snapshot.go:139-148](../backend/dashboard/snapshot.go#L139-L148) |
| 10 | `dashboard-Public` | [backend/dashboard/snapshot.go:155-186](../backend/dashboard/snapshot.go#L155-L186) |
| 11 | `assess-attempt` | [backend/workers/foundry-ask-worker/assess.go:130-208](../backend/workers/foundry-ask-worker/assess.go#L130-L208) |
| 11 | `api-insightTotals` | [backend/api/workflow_insights.go:191-254](../backend/api/workflow_insights.go#L191-L254) |
| 11 | `probe-probe` | [backend/workers/foundry-ask-worker/probe.go:126-205](../backend/workers/foundry-ask-worker/probe.go#L126-L205) |
| 11 | `revise-run` | [backend/workers/foundry-ontology-worker/revise.go:51-180](../backend/workers/foundry-ontology-worker/revise.go#L51-L180) |
| 11 | `foundry-main` | [backend/cmd/foundry/main.go:27-54](../backend/cmd/foundry/main.go#L27-L54) |
| 11 | `foundry-run` | [backend/cmd/foundry/run.go:102-162](../backend/cmd/foundry/run.go#L102-L162) |
| 11 | `foundry-openDB` | [backend/cmd/foundry/run.go:182-215](../backend/cmd/foundry/run.go#L182-L215) |
| 11 | `foundry-serve` | [backend/cmd/foundry/run.go:390-430](../backend/cmd/foundry/run.go#L390-L430) |
