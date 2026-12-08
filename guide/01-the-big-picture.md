# 第 1 章：全局地图

## 1.1 我们到底要造一个什么系统

想象一家叫 **Acme Corp** 的 SaaS 公司。它的业务数据散落在两个完全不同的世界里：

1. **结构化世界（数据库与 SaaS）**：PostgreSQL 里有 `accounts`（客户）、`contacts`（联系人）、`subscriptions`（订阅）、`invoices`（账单）、`support_tickets`（工单）、`product_usage`（月度用量）六张表。
2. **非结构化世界（文档与沟通记录）**：S3 或本地文件夹里躺着几十份客户电话纪要（Markdown）、合同条款（PDF）和邮件。里面写着数据库里没有的东西：“我们在 Q3 电话中向 Northwind 公司承诺了 5,000 美元的服务抵扣，且合同约定解约通知期为 60 天，讨论到了工单 `TKT-1042`”。

如果直接把这些表和文档丢给传统 RAG（切片 + 向量检索），问一个真实的业务问题：

> “哪些即将续约的大客户目前有未付账单，同时我们在电话纪要里还欠着他们未履行的承诺？”

传统 RAG 会瞬间失效——它没法把“即将续约（`current_term_end <= today + 90d` 且未取消）”作为严格业务规则来算，没法跨 `Account → Subscription → Invoice` 做精确汇总，也没法把会议纪要里的“Northwind”稳定对齐到 `accounts` 表的 `ACC-007`，更无法给每一条结论附上“哪张表第几行”或“哪份 PDF 第几页第几个字符”的可点击证据。

**Helix Foundry 要实现的就是把这两类数据变成一个有语义、有规则、可追溯、可治理的知识图谱，并开放给人和 Agent 调用。**

从用户视角，最终要跑通的核心闭环只有四步：

```text
① 接入数据：连上 Acme 的 PostgreSQL，并上传客户会议纪要、合同 PDF 或 CSV 表格
② 定义本体：告诉系统业务目标，产出统一的实体、关系、规则与来源映射（ontology.toml + mappings.toml）
③ 构建图谱：按本体把结构化行与非结构化文档抽取、消歧并加载进 HelixDB（带完整来源证据）
④ 治理与消费：审核歧义、探索图谱、通过 Ask / MCP / HTTP / Dashboard 召回，并持续评测质量
```

整个项目的所有代码，都是在把这四步做得**可靠、不污染、可追溯、可量化**。

## 1.2 第一层拆解：四层架构与 Sidecar 硬边界

只要放到真实生产环境，简单的单脚本立刻会在五个地方崩掉：同步耗时与崩溃重入、SSRF/压缩炸弹/PDF 崩溃、本体多版本并行与回滚、LLM 越权双写图库、以及上线后无法量化效果。

因此，Helix Foundry 把系统拆成**控制面（Go 后端 + MySQL + SeaweedFS/S3）**、**语义引擎面（Ontology Agent Sidecar）**、**图存储面（HelixDB）**和**交互消费面（前端 SPA + MCP/HTTP 接口）**四块：

```text
                    ┌──────────────────────────────────────────┐
                    │   交互与消费面（第 9、10 章；前端第 12 章复用）│
                    │  Web SPA (探索/表格/审核/问答)  MCP / HTTP │
                    └────────────────────┬─────────────────────┘
                                         │ gRPC / REST / MCP
                    ┌────────────────────▼─────────────────────┐
                    │      控制面：Foundry 后端（Go，第 2 章）   │
                    │  API 服务 + 10 个异步 Worker（租约驱动）   │
                    │  ┌───────────┐  ┌───────────┐            │
                    │  │   MySQL   │  │ S3/Seaweed│            │
                    │  │ 元数据/队列│  │ 快照/文档 │            │
                    │  └───────────┘  └───────────┘            │
                    └───┬──────────────────┬───────────────────┘
          第 3、4 章    │                  │ 第 6 章 gRPC (127.0.0.1)
      拉取表/CDC/文件   │                  │ + 第 7 章 graphproxy 代理
                        ▼                  ▼
              ┌──────────────────┐  ┌─────────────────────────┐
              │ 外部多源数据      │  │ Ontology Agent Sidecar  │
              │ PG/MySQL/S3/SaaS │  │ 建模/映射/抽取/推理/问答 │
              └──────────────────┘  └────────────┬────────────┘
                                                 │ 只能经由 loopback graphproxy
                                                 │ (临时令牌 + 租约围栏 + 只读校验)
                                                 ▼
                                    ┌─────────────────────────┐
                                    │   图存储面：HelixDB      │
                                    │  POST /v2/query (JSON)  │
                                    │  实体 + 关系 + 证据 + 审核│
                                    └─────────────────────────┘
```

**为什么要采用“Go 控制面 + Rust Sidecar”双进程架构？**
1. **职责硬边界**：Go 控制面掌控 MySQL 租约、凭证加密、对象存储编排、HTTP/MCP 协议和细粒度权限；Rust Ontology Agent 专注 Datalog 求值、图查询 AST 编译、结构化批量映射与 LLM 多步代理，两者通过严格版本锁定的 JSON Schema 契约（`contract/ontology_agent/`，版本 `4.26.0`）通信。
2. **最小权限安全模型**：Ontology Agent 容器**不挂载任何密钥**（见 `local/compose.yaml` 注释）。模型 API Key 仅在单次 gRPC 调用时通过 metadata 头 `x-foundry-model-key` 传入；访问 HelixDB 只能走 Go 进程临时开启的 `127.0.0.1` 代理（`graphproxy`），租约一过期代理立刻关闭。
3. **只读文件共享**：两者共享同一个 `/work` 卷，Foundry 后端读写暂存快照与文档，Ontology Agent 以只读（`:ro`）挂载消费。

## 1.3 这个骨架会按什么顺序遇到问题？

下面这些问题你现在不用背，只需看清它们**环环相扣的先后顺序**——这就是第 2～12 章的推进路线：

```text
入口 backend/cmd/foundry（从 11 个文件起步，按 Go 包依赖逐章叠加）
└─ 第 2 章：仅 11 个文件，写通最小可运行骨架（探针 + 优雅停机）与 tasks.Tick 节拍器
   │
   ├─ 症状：多源数据怎么安全接进来？ → 第 3 章：凭证密封、SSRF Guard、PG 快照与不可变快照差分
   ├─ 症状：除了表还有 CSV/PDF/MDX → 第 4 章：防压缩炸弹预算、类型格、保长 MDX 脱敏、WASM PDFium（仅 +12 文件）
   │
   ├─ 症状：队列怎么不重跑、语义咋统一 → 第 5 章：MySQL 租约 claimLease、增量决策 readMode 与 Ontology 建模/版本 CAS
   ├─ 症状：手写大本体太慢         → 第 6 章：Ontology Agent（源标识、文档路由、密钥隔离、准入门禁、多轮 Turn）
   ├─ 症状：如何安全写进 HelixDB   → 第 7 章：helixgateway、graphproxy 读写/只读防走私、Diff Reload 与租约硬围栏
   │
   ├─ 症状：抽取有歧义、图会腐化   → 第 8 章：决策回写与别名、自愈审计、DAG 防环、数据源级细粒度授权
   ├─ 症状：怎么支撑图探索与读规则 → 第 9 章：foundry-read 并发限流、HelixDB 直查审核/引文、前端复用说明
   ├─ 症状：外部 Agent 和看板怎么用 → 第 10 章：多步 Ask 撤权复验、HTTP Ask 幂等、防 DNS Rebinding、脱敏看板
   ├─ 症状：怎么评测并总装完整后端 → 第 11 章：Assess/漏斗/Probe/ReviseEval + 升级 cmd/foundry 生产总装（main/run/openDB/serve）
   └─ 收尾：第 12 章复制前端与 agent-host 合拢全栈，整仓 audit / check / build 验收
```

## 1.4 开始前要认识的 10 个核心词

| 词 | 是什么 | 在代码/存储里的样子 |
| --- | --- | --- |
| **Connector（连接器）** | 外部数据源的配置与加密凭证（PG、MySQL、S3、SaaS、API 事件源） | `connectors` 表 + `connector.Kind` 接口 |
| **Snapshot（快照）** | 某张同步表在某一时刻的不可变 gzipped JSONL 文件 | S3 `ws/<ws>/connectors/<conn>/<table>/<id>.jsonl.gz` |
| **Document Set（文档集）** | 一组非结构化文件（Markdown、PDF、CSV 等）的逻辑容器 | `foundry_document_sets` + `foundry_documents` 表 |
| **Ontology（本体）** | 对业务世界的统一抽象：实体类型、属性、关系、Datalog 规则与约束 | `ontology.toml` + `foundry_ontologies` / `foundry_ontology_versions` |
| **Mapping（映射）** | 把“原始表列”和“非结构化文档集”映射到本体的说明书 | `mappings.toml`（`[mappings.*]` 与 `[extractions.*]`） |
| **Load（加载实例）** | 某一个 Ontology Version 写入 HelixDB 的一份完整图谱切片 | `foundry_loads` 表；图内所有点边都带 `foundry_load = <loadID>` |
| **Entity Key / Norm Name** | 实体的两种身份锚点：主键编码（如 `sACC-007`）或归一化名称（如 `northwind`） | 图节点属性 `entity_key` 或 `norm_name` |
| **Evidence（来源证据）** | 证明“某个实体属性或关系为什么成立”的原始表行或文档字节区间 | 图节点 `FoundryEvidence` + 边 `FOUNDRY_FROM_SECTION` |
| **Review（待审项）** | 抽取或映射中不确定、冲突或未对齐的条目，等待人工决策 | 图节点 `FoundryReview` + 边 `FOUNDRY_CONCERNS` |
| **Lease（租约）** | Worker 认领异步任务后的限时占有权，靠定时续约维持，超时自动接管 | `lease_owner` + `lease_until` + `FOR UPDATE SKIP LOCKED` |

## 1.5 本章验收：准备工具链与学习目录

在本仓库根目录执行以下命令，确认 Go、Python 3.11+、Git 和 Docker 就绪，并创建你的空白学习目录 `$LEARN`：

```bash
export UPSTREAM="$(pwd -P)"
export LEARN="$(mktemp -d "$HOME/my-foundry.XXXXXX")"
export CHECKPOINTS="$(mktemp -d "$HOME/foundry-checkpoints.XXXXXX")"

go version
python3 --version
docker --version
python3 "$UPSTREAM/guide/tools/steps.py" files 02 | head -n 10
```

能看到 `steps.py files 02` 正常列出第 2 章的 `support` 与 `edit` 文件清单，环境就算验收通过。

下一章，我们直接在 `$LEARN` 目录里从**仅 11 个文件**起步，把最小可运行骨架与后台 Worker 节拍器亲手跑通！
