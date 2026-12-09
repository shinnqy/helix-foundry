# 从零实现 Helix Foundry：从入口出发的逐步指南

这份指南带你在**一个空目录**里，按**总 → 分、问题驱动、逐章增量**的方式，亲手写出与 Helix Foundry 固定提交（`9ffd68f0de6a686930e7ea85485f28dc1ad9cab8`）核心后端**逐字节一致**的企业级本体与知识图谱平台。

## 这份指南的工程做法：后端精写 + 雷同/前端配套 + 自动校验

`helix-foundry` 的后端是单一 `go.mod` 下的紧耦合多包工程（`store` 90+ 文件、`api` 70+ 文件、`connector` 80+ 文件），且还包含完整的 Next.js 前端站点与 15 种连接器。为了既让初学者吃透**每一行核心代码为什么这样写**，又在终点得到**与原项目完全一致、可直接编译运行的完整代码树**，本指南融合了两种经过验证的做法：

1. **按 Go 依赖图逐章按需引入 + 演进式可运行 `cmd/foundry`（`steps.toml` + `steps.py`）**：
   - 第 2 章从**仅 11 个文件**的双端口可运行骨架起步（`pkg/log`、`server/endpoint`、`server/tasks` + 含 `:8083` 探针/`:8081` 业务端口与 4 个 `// +guide:*` 接线锚点的 `cmd/foundry/main.go`），绝不在一开头就把 700 多个文件倾倒给初学者！
   - 第 3～10 章每学完一个子系统，`steps.py support <章> "$LEARN"` 按真实 Go 包依赖（DAG）增量引入该章所需包，且你通过 `<!-- insert-before: ... -->` 把本章刚写完的子系统**直接接进自己的 `cmd/foundry/main.go`**，每章末尾都能**100% 脱离原项目**在 `$LEARN` 里直接 `go run ./cmd/foundry` + `curl`/本地 Docker 实跑验证本章解决的真实工程问题！
   - 全指南聚焦后端（`backend/`），精选 **60 个核心生产函数（横跨 34 个核心 Go 文件、2,447 行原项目真实源码）**；第 11 章所有子系统齐备后，把第 2～10 章演进的 `cmd/foundry/main.go` 正式升级为原项目的完整生产总装入口 `cmd/foundry`。
2. **极简学习面 + 雷同实现、无关单测与前端全部延后至第 12 章补全**：
   - 第 3 章只引入 **3 类代表性连接器**（PostgreSQL、S3、Events，共 15 个文件），其余 12 个高度雷同的 SaaS/MySQL 连接器、300+ 非本章单测与 `testdata/`、83 个历史 SQL 迁移（延后至第 11 章）、未嵌入的 Proto/Contract Schema 文件以及非核心外围 CRUD 全部从核心教学章节剥离（由 `steps.toml` 的 `!pattern` 排除与轻量 `[[shims]]` 过渡保证每章编译绿灯）。
   - 认证登录、计费订阅、邮件提醒、营销着陆页等非核心外围逻辑不手写。
   - 第 12 章运行 `steps.py support 12 "$LEARN"` 一键补齐全部 12 个雷同连接器（自动恢复完整 15 连接器 `NewCatalog`）、全套测试、契约、前端（`src/`、`public/`、`Dockerfile` 等）与本地代理 `agent-host/`，合拢成与原项目固定提交 **1,444 文件逐字节一致**的完整全栈工程。

## 准备环境与工作流

学习机器需要 **Go 1.26.3**（与 `backend/go.mod` 保持一致）、**Python 3.11+**（`steps.py` 自动查找 `python3.13/3.12/3.11`）、**Git** 和 **Docker**。

在本仓库根目录初始化变量：

```bash
export UPSTREAM="$(pwd -P)"
export LEARN="$(mktemp -d "$HOME/my-foundry.XXXXXX")"
export CHECKPOINTS="$(mktemp -d "$HOME/foundry-checkpoints.XXXXXX")"
```

**每章的标准跟写步骤（以第 3 章为例）：**

```bash
# 1. 准备本章新增的配套文件（已手写过的文件绝不会被覆盖）
python3 "$UPSTREAM/guide/tools/steps.py" support 03 "$LEARN"

# 2. 查看本章要手写哪些文件
python3 "$UPSTREAM/guide/tools/steps.py" files 03

# 3. 对照正文与“逐行看”，在 "$LEARN" 里手写完本章函数，再运行本章验收命令
#    如需查看精确改动 diff（含 import 恢复）：
python3 "$UPSTREAM/guide/tools/steps.py" diff 03 > "$CHECKPOINTS/03.patch"

# 4. 逐字节比对本章完成态（也可 build 一份标准对照目录）
python3 "$UPSTREAM/guide/tools/steps.py" check 03 "$LEARN"
```

> **提示**：执行 `python3 "$UPSTREAM/guide/tools/steps.py" audit 12` 可一键校验全指南 60 个 `<!-- implement: ... -->` 片段与固定提交 `9ffd68f0` 逐字节一致。

## 问题链：整份指南就是这张表

每一章都由上一章留下的“症状”自然引出：

| 章 | 症状 / 问题 | 本章手写的核心后端单元（共 60 个） | 累计文件数（本章新增） | 验收方式 |
| --- | --- | --- | --- | --- |
| [1](01-the-big-picture.md) | 我想把分散的库和文档变成可追溯、可推理的知识图谱 | 全局地图、四层架构、核心术语、本地环境 | 0 | 环境与依赖就绪 |
| [2](02-walking-skeleton.md) | 目录是空的，怎么先用最少文件跑通双端口骨架、节拍器与停机？ | `tasks.Tick`（1）+ 演进式双端口 `cmd/foundry/main.go` | **11**（+11） | 启动 `cmd/foundry` + `curl /healthz /readyz /metrics /v1/status` + `SIGINT` 优雅停机 |
| [3](03-connectors-and-sync.md) | 怎么安全接多源数据并做全量快照与增量差分？ | `secretbox`（3）、`guard`（2）、`postgres` 快照/行读（2）、`snapshot` Digest/Compare（2）（共 9）+ 接线 `:8081` | **90**（+79） | 启动 `cmd/foundry` + Docker PG16：`curl` 实测 SSRF/NAT64、AAD 篡改、跨表一致性、顺序无关 Digest 与 Delta 差分 |
| [4](04-files-and-documents.md) | 除了数据库还有 CSV/Parquet/PDF/MDX，怎么防 OOM 与错位？ | `budgetReader.Read`、`filesource.join`、`BlankMDX`/`mdxBlanker.run`、`PDFs.Text`（共 5）+ 接线 `:8081` | **105**（+15） | 启动 `cmd/foundry`：`curl` 实测类型格提升、Gzip 炸弹硬熔断、`BlankMDX` 等长替换、真实 WASM PDFium 提取与扫描件识别 |
| [5](05-ontology-modeling.md) | 怎么持久化任务队列、决策增量同步，并定义本体、规则与版本？ | `store.claimLease`、`syncer.readMode`、`ontology.Parse`/`Validate`、`FoundryNormName`、`SetCurrentOntologyVersion`（共 6）+ 升级 `onTick` | **158**（+53） | 启动双 `cmd/foundry` + Docker MySQL 8：实测 `SKIP LOCKED` 认领、`active_key` 防重、本体校验/三端归一化与 `<=>` CAS |
| [6](06-ontology-agent-pipeline.md) | 手写大本体太慢，如何安全编排 Ontology Agent 多轮建模与路由？ | `TableSourceID`、`ParseDocumentRoutes`、`NewModelKey`、`LoadRefusal`、`Generator.Run`（共 5）+ 环回 gRPC 桩 | **210**（+52） | 启动 `cmd/foundry`：`curl` 实测确定性源 ID、文档路由拦截、规则准入门禁、密钥零泄露与两轮 gRPC 起草 |
| [7](07-helixdb-and-knowledge-graph.md) | 怎么安全写入 HelixDB、增量 Diff Reload 并防双写脑裂？ | `helixgateway.Query`、`graphproxy`（4）、`AskingQuery`、`fitsChangeFile`、`renewLease`（共 8）+ 真实读写代理 | **241**（+31） | 启动 `cmd/foundry`（可选 Docker HelixDB）：实测错 Token `401`、伪造租户头 `400`、JSON 重复键走私 `403` 与 AST 转发 |
| [8](08-data-governance.md) | 抽取有歧义、本体会落后、自动化怕死循环、成员要按源隔离 | `decisions`、`FoundryHealFinding.Next`、`heal.audit`、`automation.topological`、`Grants.Covers`/`Part`/`Holds`（共 7）+ 接线 `:8081` | **252**（+11） | 启动 `cmd/foundry`：`curl` 实测 DAG 环检测、机密合同 `Withheld` 遮蔽与撤权感知、`3→5/3→6`/新拼写自愈重浮 |
| [9](09-graph-exploration.md) | 业务探索要实时规则推理、防超级节点、还要精确查审核与引文 | `foundry-read.Read`/`acquire`、`ListFoundryReviews`、`foundryFactQuote` + 进程内真 `foundry-read`/`api.Service`（共 4） | **269**（+17） | 启动 `cmd/foundry`：并发打满单工作区 `429 ResourceExhausted`（另一工作区 `200`）+ 跨 Load 翻页令牌 `412` |
| [10](10-business-recall.md) | 业务系统、外部 Agent 和看板如何安全、幂等、可追溯地召回？ | `askworker.run`/`within`、`serveHTTP`/`httpClientToken`、`integrationHosts`、`dashboard.PublicQuery`/`Public`（共 7）+ 真实 HTTP Ask | **329**（+60） | 启动 `cmd/foundry`：`curl` 实测 `200`/`202`+`Location`、幂等冲突 `400`、`HEAD 405`、DNS Rebinding `403` 与看板脱敏 |
| [11](11-evaluation-and-quality.md) | 如何量化评测质量，并把全部子系统总装进生产 `cmd/foundry`？ | `assessor.attempt`、`insightTotals`、`prober.probe`、`reviser.run` + 升级为完整生产 `main`/`run`/`openDB`/`serve`（共 8） | **518**（+189） | 编译生产 `cmd/foundry` 实测 `init-secrets` 权限与防覆盖 + 评测/逆序停机单测 |
| [12](12-troubleshooting-and-next-steps.md) | 一键补齐 12 个雷同连接器、全套单测、契约与前端，整仓最终验收 | `support 12` 补齐剩余全部上游文件，0 手写，整仓最终验收 | **1,444**（+926） | `steps.py audit 12` + `check 12` + `go build/vet` + 本地全栈 |
| [A](appendix-a-api.md) | 这个库或协议头是干什么的？ | 外部库、SQL 特性与协议头速查表 | — | 速查 |
| [B](appendix-b-coverage.md) | 到底写过哪些函数、哪些直接配套？ | 四级覆盖清单、完整调用链、60 个手写单元精确源码行号 | — | 审计对照 |

## 每章固定结构

每章都按同一节奏展开：

1. **上一章留下的问题** + **由外往里改（架构定位图）** + **本章任务卡**（要解决什么 / 要实现什么 / 要调用什么 / 为什么这样做）。
2. **`steps.py` 准备命令**（`support` + `files`）。
3. **逐个真实生产函数（`<!-- implement: ... -->`）+ 逐行看**（解释每一处工程细节为什么非这样写不可）。
4. **接入第 2 章骨架（`<!-- insert-before: ... -->`）**：把本章刚写完的子系统挂到你的 `cmd/foundry/main.go`（第 11 章升级为生产总装）。
5. **独立实战验收 + 排障表**：**100% 脱离原项目**，在 `$LEARN` 里运行你自己编译的 `cmd/foundry` + `curl`/本地 Docker 验证本章解决的问题，再跑包内 `go test -v` 与可选 `steps.py check`，并自然引出下一章的新症状。
