# 从零实现 Helix Foundry：从入口出发的逐步指南

这份指南带你在**一个空目录**里，亲手写出与 Helix Foundry 核心架构完全一致的企业级本体与知识图谱平台。为了聚焦核心引擎，我们主动跳过与业务无关的认证登录（WorkOS/OAuth）、计费订阅（Billing）、邮件提醒与营销着陆页，把全部篇幅留给真正困难的工程问题：**多源数据接入与同步、Ontology 语义建模、Ontology Agent 抽取加载、HelixDB 知识图谱与溯源、数据治理、图探索、业务层召回与多层次评测**。

## 这份指南的写法：总 → 分，问题驱动

很多平台类教程一上来就摊开 40 张数据库表和 15 个微服务，读完依然不知道为什么要有某个字段、为什么要多套一层代理。

这份指南反过来，沿用“从入口出发、症状驱动”的写法：

1. **先写入口。** 第 2 章就从 `cmd/foundry/main.go` 与端到端主链路写起，内部先用假连接器和假 Agent，让“建源 → 生成本体 → 加载图谱 → 提问召回”整条链路先跑通。
2. **看症状。** 程序跑起来后，观察它哪里还是假的、哪里会丢数据、哪里会被坏输入打崩、哪里会让多版本互相污染。
3. **由外往里改。** 每次只解决一个具体问题：先改最外层的接口或 Worker，发现里面缺什么，再钻进去把真实实现补齐。

所以你写下每一个结构体、每一张表、每一段 SQL 或 JSON 契约时，都清楚**它是被谁调用的，不写它会出什么事故**。

从第 2 章开始，你的 `my-foundry` 二进制始终能编译运行，只是内部一层层从“假实现”演进成与本项目核心源码对齐的真实实现。

## 问题链：整份指南就是这张表

每一章都由上一章留下的“症状”自然引出：

| 章 | 上一章留下的症状 / 问题 | 本章要回答的核心问题 | 引出的核心模块 |
|---|---|---|---|
| [1](01-the-big-picture.md) | 我想把分散的库和文档变成可追溯、可推理的知识图谱 | 整个系统分几层？数据怎么流转？ | 四层全局地图、核心术语表、本地栈环境 |
| [2](02-walking-skeleton.md) | 目录是空的，不知从哪下手 | 入口怎么启动？异步任务如何不重跑不死锁？ | `cmd/foundry`、MySQL `active_key` + `claimLease` 租约队列、假 Connector / 假 Agent |
| [3](03-connectors-and-sync.md) | 数据源是写死的假表，接不了真实数据库与 SaaS | 如何安全接入多源数据并做全量/增量同步？ | `connector.Kind`/`ChangeReader`、AES-GCM `secretbox`、SSRF `Guard`、`snapshot` 哈希与合并、`syncer`（PG CDC/游标/对账） |
| [4](04-files-and-documents.md) | 除了数据库，还有大量 CSV、Parquet、PDF、会议纪要 | 大文件如何不压垮后端？非结构化文本如何无损提取？ | S3 Presigned 直传、`filesource` 两遍流式推断、WASM 沙箱 PDFium、`BlankMDX` 字节保长脱敏 |
| [5](05-ontology-modeling.md) | 几十张表和文档字段各异，业务口径不统一 | 如何精确定义实体、属性、关系、规则、约束与来源映射？ | `ontology.toml`（Keyed/Named、Datalog 规则与约束）、`mappings.toml`（表映射 + 文档抽取路由）、不可变版本与 `Revise` |
| [6](06-ontology-agent-pipeline.md) | 手写完整本体和映射成本极高，文档也没法靠正则抽取 | Foundry 如何与 Ontology Agent 协同完成建模、映射、抽取与加载？ | 14 个 gRPC 契约、`x-foundry-model-key` 密钥隔离、多轮 `Turn`/`needs_input`、`Ingest` 三阶段与 Diff Reload、`Extract` 与 Artifact 0 成本重放 |
| [7](07-helixdb-and-knowledge-graph.md) | Agent 产出了实体、关系和引用，怎么安全写进图库且多版本隔离？ | Foundry 如何接入 HelixDB？实体、关系和来源证据在图里长什么样？ | `helixgateway.Client`、`graphproxy` 读写/只读代理、租约围栏、防重复键走私、`/v2/query` AST、`foundry_load`/`FoundryEvidence`/`FoundryReview` |
| [8](08-data-governance.md) | LLM 抽取必有歧义、冲突与漏连，图谱上线后会逐渐腐化 | 人如何高效纠错并原位生效？系统如何自愈与管控边界？ | 审核队列 5 类决策（`resolve`/`prop`/`release`/`reject`/`withdraw`）与跨文档 `Alias`、自愈审计 `Audit`、自动化 DAG、数据源级授权 `Grants`/`Visibility` |
| [9](09-graph-exploration.md) | 图谱里有上万节点，怎么可视化探索、查表、高亮原文且不打挂图库？ | 实时规则怎么推理与解释？遇到 6 万条边的超级节点怎么办？ | `foundry-read` 7 类读取与 Datalog 证明树、Hub 种子采样与超级节点保护、`naming.ts`、Records 有界分页、UTF-8 字节偏移与 `rehypeMarks` |
| [10](10-business-recall.md) | 业务系统、外部 Agent 和看板需要稳定地调用图谱知识 | 多跳召回如何保证句句有据？外部 Agent 写操作如何防 Prompt 注入？ | 多步 `Ask` 与 8 类可验证 `Citation`、MCP 38 工具与两阶段确认、HTTP Ask 幂等长轮询、Founder 与 `agent-host` 沙箱、脱敏 Dashboard 快照 |
| [11](11-evaluation-and-quality.md) | 改完本体或换完模型，怎么科学证明“真的变好了”？ | 没有离线金标准集时，生产系统如何持续评测抽取、本体与召回质量？ | 6 层评测体系：`Assess` LLM-as-a-Judge、分层随机抽样+5% 双盲复核、`ReviseEval`、三臂 `Check` 噪声标定、`Probe`、契约与全栈回归 |
| [12](12-troubleshooting-and-next-steps.md) | 收尾 | 高频故障怎么排查？这套架构的已知边界在哪？ | 排错清单、设计权衡复盘、自查题与动手练习 |
| [A](appendix-a-api.md) | 这个库或协议参数是干什么的？ | 每个关键外部 API、SQL 特性与协议头的用途与选型理由 | 速查表 |
| [B](appendix-b-coverage.md) | 真的覆盖了全部核心能力吗？ | 每个功能、完整端到端调用链与真实源码文件路径对照 | 覆盖表、调用链与源码索引 |

## 怎么用这份指南

**按章节顺序写，不要跳。** 后面的表结构、接口方法和 Worker 循环都建立在前面章节的增量演进上。

每一章都采用完全一致的展开节奏：

1. **上一章留下的问题**：明确展示当前系统暴露的症状。
2. **由外往里改**：一张 ASCII 架构定位图，指明哪些层不动、哪些层要改。
3. **本章任务卡**：一眼看清本步**要解决什么、要实现什么、要调用什么、为什么这样做**。
4. **增量代码 + 逐行看**：先给出与核心源码同构的代码，紧接着解释每一处关键写法背后的真实工程原因（并发锁、内存上限、安全防线、协议细节）。
5. **走一遍**：用虚构但真实感拉满的 **Acme Corp**（`accounts`、`contacts`、`subscriptions`、`invoices`、`support_tickets` + 客户会议纪要文档）把数据从头到尾手算走一遍。
6. **检查点**：给出可验证的结果，以及随之浮现的下一个症状。

## 项目最终的样子

括号里的数字是该文件（或核心目录）**第一次出现**的章节，目录组织直接对齐本仓库的 `backend/`、`contract/` 与 `src/`：

```text
my-foundry/
├── docker-compose.yaml                     (1) 本地一键依赖：MySQL + SeaweedFS + HelixDB + Ontology Agent
├── contract/
│   └── ontology_agent/                     (6) 4.26.0 JSON Schema 契约（turn/read/ask/audit/assess/check/probe）
├── cmd/foundry/
│   ├── main.go                             (2) 入口：启动服务与 init-secrets
│   ├── run.go                              (2) 迁移、建桶、装配前后端与所有 Worker、逆序优雅停机
│   └── config.go                           (2) 分层配置（defaults → YAML → HELIX_ 环境变量 → secrets）
├── pkg/
│   ├── secretbox/secretbox.go              (3) 轮换 AES-256-GCM 凭证密封（带上下文 AAD）
│   └── helixgateway/helixgateway.go        (7) 直连 HelixDB /v2/query 的控制面 HTTP 客户端
├── store/
│   ├── store.go                            (2) MySQL Store 与泛型 claimLease (FOR UPDATE SKIP LOCKED)
│   └── migrations/                         (2) 随章节递进增加的核心表（syncs/tables/docs/ontologies/loads/reviews/workflows）
├── connector/
│   ├── connector.go                        (3) Kind / ChangeReader / SnapshotKind / DocumentKind / PassKind / Targeted
│   ├── guard.go                            (3) 防 DNS Rebinding 与内网 SSRF 的 Dialer
│   ├── postgres.go & postgres_cdc.go       (3) PostgreSQL 统一快照读取 + pgoutput 逻辑复制 CDC
│   └── s3.go & events.go                   (3) S3 增量追加检测 + 推送型 API 事件源
├── filesource/
│   ├── layout.go                           (4) 对象键自动分组（忽略湖表元数据、提取 Hive 分区）
│   └── table.go                            (4) 两遍流式表推断、类型格合并与防 Zip-Bomb 预算读取器
├── document/
│   ├── document.go & mdx.go                (4) S3 Presigned 直传布局、BlankMDX 字节保长脱敏
│   └── read/{table,pdf}.go                 (4) 表格转写 + wazero WASM 沙箱 PDFium 提取
├── snapshot/
│   └── snapshot.go & changes.go            (3) 顺序无关内容摘要 Digest、Compare 差分与 ChangeSet Merge
├── syncer/
│   └── syncer.go                           (3) 全量/增量自动决策、定期对账、租约保护发布与刷新触发
├── ontology/
│   └── ontology.go                         (5) 定义解析、校验与不可变版本模型
├── ontologyagent/
│   ├── client.go & key.go                  (6) 14 个 gRPC RPC 封装、ContractVersion 锁定与 ModelKey 脱敏
│   ├── generator.go & revise.go            (6) 多轮问答建模与实景图 Revise 校验
│   └── graph.go & asking.go                (6,7) Ingest/Extract/DeleteLoad 流式封装与 AskingQuery
├── graphproxy/
│   ├── graphproxy.go                       (7) 读写代理：每次尝试独立令牌、租约硬围栏、429/503 退避重试
│   └── readonly.go                         (7) 只读代理：request_type="read" 校验与重序列化防重复键走私
├── access/
│   └── grants.go & rules.go                (8) 默认拒绝拦截器、数据源级授权与部分 Load 可见性裁剪
├── automation/
│   └── spec.go                             (8) 自动化工作流 DAG 拓扑校验、防自环与链深控制
├── integration/
│   ├── foundry.go                          (10) MCP 38 工具、untrustedContentNotice 与两阶段 Confirmation
│   └── http.go                             (10) HTTP Ask 幂等长轮询（200/202）
├── agent/ & agent-host/                    (10) 内嵌助手 Founder 与本地订阅 CLI 沙箱
├── dashboard/                              (10) 实时查询看板与脱敏公开快照
├── services/foundry-read/                  (9) 并发限流 + 7 类实时规则读取服务
├── workers/
│   ├── foundry-sync-worker/                (2,3) 同步调度、租约续约、CDC 槽位清理与快照回收
│   ├── foundry-document-worker/            (4) 文档异步读取与崩溃循环防护
│   ├── foundry-ontology-worker/            (2,5,6) 草案多轮生成、超时自动采纳默认答案、Revise 执行
│   ├── foundry-graph-worker/               (2,6,7,8) 结构化加载、Diff Reload、文档抽取、审核决策原位回写
│   ├── foundry-heal-worker/                (8) 自愈审计与自适应分页减半
│   └── foundry-ask-worker/                 (2,10,11) 多步问答流式落库、Assess 用例评估、Probe 能力探针
└── web/                                    (9,11) 图探索器（naming/seeding/queries）、Records、Documents 高亮与 Review 分层抽样队列
```

## 说明：哪些边界不在本指南代码范围内

1. **Ontology Agent 引擎内部（Rust）**：本仓库中的 `ontology-agent` 以独立容器/Sidecar 形式运行，其 Rust 内部源码不在本仓库内；本指南完全忠实于本仓库的 Go/TS 源码与 `contract/ontology_agent/`（`4.26.0`）协议，讲透 Foundry 如何构造输入、约束契约、解析输出、保护图库，以及如何用假实现/真实 Sidecar 联调。
2. **非核心周边逻辑**：托管版的多租户 WorkOS 登录、Stripe/Autumn 计费、SES 邮件提醒和营销页被刻意省略，保留与单机版（`local/`）一致的无摩擦本地体验。
