# 第 1 章：全局地图

## 1.1 我们到底要造一个什么系统

想象一家叫 **Acme Corp** 的 SaaS 公司。它的业务数据散落在两个完全不同的世界里：

1. **结构化世界（数据库与 SaaS）**：PostgreSQL 里有 `accounts`（客户）、`contacts`（联系人）、`subscriptions`（订阅）、`invoices`（账单）、`support_tickets`（工单）、`product_usage`（月度用量）六张表。
2. **非结构化世界（文档与沟通记录）**：S3 或本地文件夹里躺着几十份客户电话纪要（Markdown）、合同条款（PDF）和邮件。里面写着数据库里没有的东西：“我们在 Q3 电话中向 Northwind 公司承诺了 5,000 美元的服务抵扣，且合同约定解约通知期为 60 天，讨论到了工单 `TKT-1042`”。

如果直接把这些表和文档丢给传统 RAG（切片 + 向量检索），问一个真实的业务问题：

> “哪些即将续约的大客户目前有未付账单，同时我们在电话纪要里还欠着他们未履行的承诺？”

传统 RAG 会瞬间失效——它没法把“即将续约（`current_term_end <= today + 90d` 且未取消）”作为严格业务规则来算，没法跨 `Account → Subscription → Invoice` 做精确汇总，也没法把会议纪要里的“Northwind”稳定对齐到 `accounts` 表的 `ACC-007`，更无法给每一条结论附上“哪张表第几行”或“哪份 PDF 第几页第几个字符”的可点击证据。

**Helix Foundry 要实现的就是把这两类数据变成一个有语义、有规则、可追溯、可治理的知识图谱，并开放给人和 Agent 调用。**

从用户视角，最终要跑通的只有四步核心动作：

```text
① 接入数据：连上 Acme 的 PostgreSQL，并上传 3 份客户会议纪要
② 定义本体：告诉系统业务目标，产出统一的实体、关系、规则与来源映射（ontology.toml + mappings.toml）
③ 构建图谱：按本体把结构化行与非结构化文档抽取、消歧并加载进 HelixDB（带完整来源证据）
④ 治理与消费：审核歧义、可视化探索图谱、通过 Ask / MCP / HTTP / Dashboard 召回，并持续评测质量
```

整个项目的所有代码，都是在把这四步做得**可靠、不污染、可追溯、可量化**。

## 1.2 第一层拆解：为什么不能写成一条大脚本？

初学者最容易想到的做法是写一个 Python 脚本：连数据库 → 调 LLM 生成 schema → 写进图数据库 → 调 LLM 回答问题。

只要放到真实业务里，这条大脚本立刻会在五个地方崩掉：

1. **同步耗时且会中断**：业务库可能上百万行，网络会抖动，不能在 HTTP 请求里同步跑，必须有**异步任务队列与租约机制**（第 2、3 章）。
2. **数据源与文档极易出安全/内存事故**：用户填入的数据库连接可能是内网恶意地址（SSRF）；一个 10 MB 的 `.gz` 文件解压后可能是 10 GB 的压缩炸弹；一个损坏的 PDF 可能把整个主进程带崩（第 3、4 章）。
3. **语义与存储必须解耦**：数据库表叫 `support_tickets`、字段叫 `requester_id`，但业务概念是 `Ticket —[requested_by]→ Contact`；而且随着业务演进，本体会从 v1 改到 v2，必须允许新旧两份图谱数据并存、随时回滚（第 5、7 章）。
4. **LLM 不可信**：Ontology Agent 跑着第三方大模型，决不能把 HelixDB 的管理员密钥或跨租户权限直接交给它，也不能相信它抽取出的每一条事实 100% 正确（第 6、7、8 章）。
5. **不知道好不好**：改了一条本体描述、换了一个模型，抽取准确率是升了还是降了？外部 Agent 调用图谱后到底有没有真的得到帮助？必须内建评测闭环（第 11 章）。

因此，Helix Foundry 把系统拆成**控制面（Go 后端 + MySQL + 对象存储）**、**语义引擎面（Ontology Agent Sidecar）**、**图存储面（HelixDB）**和**交互消费面（Web SPA + MCP/HTTP 接口）**四块：

```text
                    ┌──────────────────────────────────────────┐
                    │       交互与消费面（第 9、10 章）          │
                    │  Web SPA (探索/表格/审核/问答)  MCP / HTTP │
                    └────────────────────┬─────────────────────┘
                                         │ gRPC / REST / MCP
                    ┌────────────────────▼─────────────────────┐
                    │      控制面：Foundry 后端（Go，第 2 章）   │
                    │  API 服务 + 多个异步 Worker（租约驱动）     │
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

**记住这张图，这就是全书的骨架。** 后面每一章，都是把图里的一个箭头或一个方框从“假实现”逐步填实。

## 1.3 为什么采用“控制面 + Sidecar”双进程架构？

你可能会问：为什么 Ontology Agent 是一个独立的 Sidecar 进程，而不是直接写进 Go 后端？

看本项目 `local/compose.yaml` 的设计，答案很务实：

1. **职责硬边界**：Go 控制面擅长连接池管理、分布式租约、凭证加密、对象存储编排、权限拦截；Ontology Agent（Rust 实现）擅长 Datalog 规则求值、图查询 AST 编译、结构化批量映射与 LLM 多步代理。两者通过**强版本锁定的 JSON Schema 契约（`contract/ontology_agent/`，当前 `4.26.0`）**通信。
2. **最小权限安全模型**：Ontology Agent 容器**不挂载任何密钥**（看 `local/compose.yaml` 注释：`# No keys: foundry sends each call's key with it, over loopback`）。模型 API Key 仅在单次 gRPC 调用时通过 metadata 头传入；访问 HelixDB 只能走 Go 进程临时开启的 `127.0.0.1` 代理（`graphproxy`），租约一过期代理立刻关闭。
3. **只读文件共享**：两者共享同一个 `/work` 卷，Foundry 后端以读写方式暂存下载好的快照与文档，Ontology Agent 以 `:ro`（只读）方式读取。

## 1.4 这个骨架会按什么顺序遇到问题？

下面这些问题你现在不用背，只需看清它们**环环相扣的先后顺序**——这就是第 2～11 章的目录：

```text
入口 cmd/foundry
└─ 第 2 章：先搭空壳（MySQL 租约队列 + 假 Connector + 假 Agent），跑通四步闭环
   │
   ├─ 症状：数据是写死的 → 第 3 章：多源连接器、加密、SSRF 防护、快照与 CDC 增量同步
   ├─ 症状：只有表没有文档 → 第 4 章：S3 直传、文件表推断、WASM PDFium、MDX 保长脱敏
   │
   ├─ 症状：原始表和文档语义割裂 → 第 5 章：详细设计 Ontology（实体/关系/规则/映射/版本）
   ├─ 症状：手写本体与抽取太慢 → 第 6 章：接入 Ontology Agent（Turn/Ingest/Extract 与重放）
   ├─ 症状：图谱数据怎么落库且不串味 → 第 7 章：HelixDB 接入、graphproxy 围栏与图谱证据模型
   │
   ├─ 症状：抽取有歧义、图谱会腐化 → 第 8 章：审核队列、自愈审计、自动化 DAG、细粒度授权
   ├─ 症状：图大到看不过来还容易打挂图库 → 第 9 章：规则读取、超级节点保护、分页表、文档高亮
   ├─ 症状：外部 Agent 和业务看板怎么用 → 第 10 章：多步 Ask、MCP、HTTP Ask、Founder、Dashboard
   └─ 症状：怎么证明改完本体/模型真的更好 → 第 11 章：六层生产级评测与质量门禁
```

## 1.5 开始前要认识的 10 个核心词

后面的每一章都会反复出现这 10 个词，先建立直觉：

| 词 | 是什么 | 在代码/存储里的样子 |
|---|---|---|
| **Connector（连接器）** | 外部数据源的配置与加密凭证（PG、MySQL、S3、SaaS、API 事件源） | `connectors` 表 + `connector.Kind` 接口 |
| **Snapshot（快照）** | 某张同步表在某一时刻的不可变 gzipped JSONL 文件 | S3 路径 `ws/<ws>/connectors/<conn>/<table>/<id>.jsonl.gz` |
| **Document Set（文档集）** | 一组非结构化文件（Markdown、PDF、CSV 等）的逻辑容器 | `foundry_document_sets` + `foundry_documents` 表 |
| **Ontology（本体）** | 对业务世界的统一抽象：实体类型、属性、关系、Datalog 规则与约束 | `ontology.toml` + `foundry_ontologies` / `foundry_ontology_versions` |
| **Mapping（映射）** | 把“原始表列”和“非结构化文档集”映射到本体的说明书 | `mappings.toml`（`[mappings.*]` 与 `[extractions.*]`） |
| **Load（加载实例）** | 某一个 Ontology Version 在某一时刻写入 HelixDB 的一份完整图谱切片 | `foundry_loads` 表；图里所有节点和边都带 `foundry_load = <loadID>` |
| **Entity Key / Norm Name** | 实体的两种身份锚点：主键编码（如 `sACC-001`）或归一化名称（如 `northwind`） | 图节点属性 `entity_key` 或 `norm_name` |
| **Evidence（来源证据）** | 证明“某个实体属性或某条关系为什么成立”的原始行号或文档字符区间 | 图节点 `FoundryEvidence` + 边 `FOUNDRY_FROM_SECTION` |
| **Review（待审项）** | 抽取或映射中不确定、冲突或未对齐的条目，等待人工决策 | 图节点 `FoundryReview` + 边 `FOUNDRY_CONCERNS` |
| **Lease（租约）** | Worker 认领异步任务后的限时占有权，靠定时续约维持，超时自动被接管 | `lease_owner` + `lease_until` + `FOR UPDATE SKIP LOCKED` |

## 1.6 准备本地开发环境

我们要写的精简核心版 `my-foundry` 使用 **Go 1.24+**（后端与 Worker）和 **Docker Compose**（一键拉起 MySQL 8、SeaweedFS 对象存储、HelixDB 和 Acme 示例 PostgreSQL）。如果你也想在第 9 章跑前端图探索与高亮代码，还需要 **Node 24 + pnpm**。

新建空工作目录：

```bash
mkdir -p my-foundry && cd my-foundry
go mod init example.com/my-foundry
```

创建最小依赖编排文件 `docker-compose.yaml`（参考本项目 `local/compose.yaml`，去掉密钥初始化与托管扩展，保留 4 个核心基础设施容器）：

文件：`docker-compose.yaml`

<!-- file: docker-compose.yaml -->

```yaml
services:
  mysql:
    image: mysql:8.0
    environment:
      MYSQL_ROOT_PASSWORD: root
      MYSQL_DATABASE: foundry
      MYSQL_USER: foundry
      MYSQL_PASSWORD: foundry
    command: ["--character-set-server=utf8mb4", "--collation-server=utf8mb4_unicode_ci"]
    ports: ["127.0.0.1:3306:3306"]
    healthcheck:
      test: ["CMD-SHELL", "mysqladmin ping -h 127.0.0.1 -ufoundry -pfoundry --silent"]
      interval: 3s
      retries: 30

  storage:
    image: chrislusf/seaweedfs:4.47
    entrypoint: ["/bin/sh", "-c"]
    command:
      - >-
        printf '{"identities":[{"name":"foundry","credentials":[{"accessKey":"foundry","secretKey":"foundry-local-secret"}],"actions":["Admin","Read","Write","List","Tagging"]}]}' > /tmp/s3.json
        && exec weed server -dir=/data -ip=127.0.0.1 -ip.bind=127.0.0.1
        -s3 -s3.ip.bind=0.0.0.0 -s3.port=8333 -s3.config=/tmp/s3.json
    ports: ["127.0.0.1:8333:8333"]

  helix:
    image: ghcr.io/helixdb/helixdb:v0.0.16
    environment:
      HELIX_DATA_DIR: /var/lib/helix
      DO_NOT_TRACK: "1"
    ports: ["127.0.0.1:6969:6969"]

  acme-db:
    image: postgres:17-alpine
    environment:
      POSTGRES_DB: acme
      POSTGRES_USER: acme
      POSTGRES_PASSWORD: acme
    ports: ["127.0.0.1:5432:5432"]
```

**逐行看 `docker-compose.yaml` 的三个细节：**
- MySQL 指定 `utf8mb4_unicode_ci`：后面存文档引文、多语言实体名称（比如带音标的公司名）和 JSON 原文，不能用老的 `utf8`（3 字节）。
- SeaweedFS 只把 S3 API（`8333`）绑定到 `0.0.0.0`，它的 master/volume/filer 没有认证，全部绑死在 `127.0.0.1`——这是本项目 `local/compose.yaml` 里的安全细节。
- HelixDB 单机版不校验鉴权头、不做多租户隔离，所有本体的 Load 共享一个实例；我们会在第 7 章靠 `foundry_load` 属性实现彻底隔离。

### 检查点：基础设施就绪

```bash
docker compose up -d
docker compose ps
```

确认 `mysql`（3306）、`storage`（8333）、`helix`（6969）、`acme-db`（5432）都处于 `running` / `healthy` 状态。

下一章，我们从零写下 `cmd/foundry/main.go`，先用假连接器和假 Agent 把整条四步闭环跑通！
