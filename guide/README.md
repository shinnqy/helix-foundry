# 从零实现 Helix Foundry：从入口出发的逐步指南

这份指南带你在**一个空目录**里，按**总 → 分、问题驱动、逐章增量**的方式，亲手写出与 Helix Foundry 固定提交（`9ffd68f0de6a686930e7ea85485f28dc1ad9cab8`）核心后端**逐字节一致**的企业级本体与知识图谱平台。

## 这份指南的工程做法：后端精写 + 雷同/前端配套 + 自动校验

`helix-foundry` 的后端是单一 `go.mod` 下的紧耦合多包工程（`store` 90+ 文件、`api` 70+ 文件、`connector` 80+ 文件），且还包含完整的 Next.js 前端站点与 15 种连接器。为了既让初学者吃透**每一行核心代码为什么这样写**，又在终点得到**与原项目完全一致、可直接编译运行的完整代码树**，本指南融合了两种经过验证的做法：

1. **后端核心函数逐章手写（`steps.toml` + `steps.py` 挖空填回）**：
   - 本指南聚焦后端（`backend/`），精选 **60 个核心生产函数（横跨 34 个核心 Go 文件、2,447 行原项目真实源码）**，覆盖多源同步/PG CDC、文件与 WASM PDF、Ontology 建模与版本、Ontology Agent 协同、HelixDB `graphproxy` 代理围栏、数据治理、图探索后端、业务召回与六层评测。
   - `steps.py support <章> "$LEARN"` 会从固定提交铺好同包编译框架，并把**尚未学到的核心函数自动挖空为 `panic("implement ...")` 桩**（`format_source.go` 自动清理临时未用 import，保证每一章都能直接 `go build ./...`）。
   - 你只需顺着正文把本章的 `<!-- implement: ... -->` 真实生产函数逐个填回，跑通本章的验收测试。
2. **雷同实现与前端直接配套复用**：
   - 15 种连接器里我们重点手写通用安全底座（`secretbox`、`guard`）、PostgreSQL 快照/拷贝、`snapshot` 摘要差分与 `syncer` 增量决策，其余 11 个高度雷同的 SaaS 连接器由 `support` 直接从上游带入。
   - 认证登录、计费订阅、邮件提醒、营销着陆页等非核心外围逻辑不手写。
   - 前端（`src/`、`public/`、`Dockerfile` 等）与本地代理 `agent-host/` 在第 12 章通过 `support 12` 直接完整复制到你的学习目录，合拢成与原项目固定提交逐字节一致的全栈工程。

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

| 章 | 症状 / 问题 | 本章手写的核心后端单元（共 60 个） | 验收方式 |
| --- | --- | --- | --- |
| [1](01-the-big-picture.md) | 我想把分散的库和文档变成可追溯、可推理的知识图谱 | 全局地图、四层架构、核心术语、本地环境 | 环境与依赖就绪 |
| [2](02-walking-skeleton.md) | 目录是空的，入口怎么启动、异步任务如何不重跑不死锁？ | `main`、`run`、`openDB`、`serve`、`claimLease`、`Tick`（6） | `go build ./...` + `cmd/foundry` & `tasks` 验收 |
| [3](03-connectors-and-sync.md) | 怎么安全接多源数据并做全量快照与增量同步？ | `secretbox`（3）、`guard`（2）、`postgres` 快照/行读（2）、`snapshot` Digest/Compare（2）、`syncer.readMode`（10） | `secretbox` / `snapshot` / `connector` / `syncer` 单测 |
| [4](04-files-and-documents.md) | 除了数据库还有 CSV/Parquet/PDF/MDX，怎么防 OOM 与错位？ | `budgetReader.Read`、`filesource.join`、`BlankMDX`/`mdxBlanker.run`、`PDFs.Text`（5） | `filesource` / `document` / `document/read` 单测 |
| [5](05-ontology-modeling.md) | 几十张表和文档字段各异，怎么精确定义本体、规则、映射与版本？ | `ontology.Parse`/`Validate`、`FoundryNormName`、`TableSourceID`、`ParseDocumentRoutes`、`SetCurrentOntologyVersion`（6） | `ontology` / `store/model` / `ontologyagent` 单测 |
| [6](06-ontology-agent-pipeline.md) | 手写大本体太慢、文档无法正则抽取，如何与 Agent 协同？ | `NewModelKey`、`LoadRefusal`、`Generator.Run`、`fitsChangeFile`、`renewLease` 硬围栏（5） | `ontologyagent` / `foundry-graph-worker` 单测 |
| [7](07-helixdb-and-knowledge-graph.md) | 怎么把实体、关系和来源证据安全写入 HelixDB 且多版本隔离？ | `helixgateway.Query`、`graphproxy.Serve`/`ServeHTTP`/`readQuery`、`ReadProxy.ServeHTTP`、`AskingQuery`（6） | `helixgateway` / `graphproxy` / `asking` 安全与单测 |
| [8](08-data-governance.md) | 抽取有歧义、本体会落后、自动化怕死循环、成员要按源隔离 | `decisions`、`FoundryHealFinding.Next`、`heal.audit`、`automation.topological`、`Grants.Covers`/`Part`/`Holds`（7） | `automation` / `access` / `heal` / `decisions` 单测 |
| [9](09-graph-exploration.md) | 业务探索要实时规则推理、防超级节点、还要精确查审核与引文 | `foundry-read.Read`/`acquire`、`ListFoundryReviews`、`foundryFactQuote` + 前端复用说明（4） | `services/foundry-read` / `api` 单测 |
| [10](10-business-recall.md) | 业务系统、外部 Agent 和看板如何安全、幂等、可追溯地召回？ | `askworker.run`/`within`、`serveHTTP`/`httpClientToken`、`integrationHosts`、`dashboard.PublicQuery`/`Public`（7） | `integration` / `local` / `dashboard` / `ask-worker` 单测 |
| [11](11-evaluation-and-quality.md) | 改完本体或换完模型，如何量化评测抽取、本体与召回质量？ | `assessor.attempt`、`insightTotals`、`prober.probe`、`reviser.run`（4） | `foundry-ask-worker` / `ontology-worker` / `api` 单测 |
| [12](12-troubleshooting-and-next-steps.md) | 全栈合拢：复制前端与 `agent-host`，排错清单与整仓最终验收 | `support 12` 引入前端与辅助工具，0 手写，整仓最终验收 | `steps.py audit 12` + `check 12` + `go build ./...` |
| [A](appendix-a-api.md) | 这个库或协议头是干什么的？ | 外部库、SQL 特性与协议头速查表 | 速查 |
| [B](appendix-b-coverage.md) | 到底写过哪些函数、哪些直接配套？ | 四级覆盖清单、完整调用链、60 个手写单元精确源码行号 | 审计对照 |

## 每章固定结构

每章都按同一节奏展开：

1. **上一章留下的问题** + **由外往里改（架构定位图）** + **本章任务卡**（要解决什么 / 要实现什么 / 要调用什么 / 为什么这样做）。
2. **`steps.py` 准备命令**（`support` + `files`）。
3. **逐个真实生产函数（`<!-- implement: ... -->`）+ 逐行看**（解释每一处工程细节为什么非这样写不可）。
4. **走一遍**（用 Acme Corp 的真实数据手算跑通关键链路）。
5. **本章验收**（在 `$LEARN/backend` 下运行对应 Go 编译/单元测试与 `steps.py check`，以及引出下一章的新症状）。
