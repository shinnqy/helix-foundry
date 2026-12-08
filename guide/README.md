# 从零实现 Helix Foundry：从入口出发的逐步指南

这份指南带你在**一个空目录**里，按**总 → 分、问题驱动、逐章增量**的方式，亲手写出与 Helix Foundry 固定提交（`9ffd68f0de6a686930e7ea85485f28dc1ad9cab8`）核心后端**逐字节一致**的企业级本体与知识图谱平台。

## 这份指南的工程做法：后端精写 + 雷同/前端配套 + 自动校验

`helix-foundry` 的后端是单一 `go.mod` 下的紧耦合多包工程（`store` 90+ 文件、`api` 70+ 文件、`connector` 80+ 文件），且还包含完整的 Next.js 前端站点与 15 种连接器。为了既让初学者吃透**每一行核心代码为什么这样写**，又在终点得到**与原项目完全一致、可直接编译运行的完整代码树**，本指南融合了两种经过验证的做法：

1. **按 Go 依赖图逐章按需引入 + 后端核心函数手写（`steps.toml` + `steps.py`）**：
   - 第 2 章从**仅 11 个文件**的最小可运行骨架起步（`pkg/log`、`server/endpoint`、`server/tasks` + 手写最小 `cmd/foundry/main.go`），绝不在一开头就把 700 多个文件倾倒给初学者！
   - 随后每学一个子系统，`steps.py support <章> "$LEARN"` 只按真实 Go 包依赖（DAG）增量引入该章需要的包，并把尚未学到的核心函数自动挖空为 `panic("implement ...")` 桩（`format_source.go` 自动清理临时未用 import，保证**从第 2 章到第 12 章每一章都能直接 `go build ./...`**）。
   - 全指南聚焦后端（`backend/`），精选 **60 个核心生产函数（横跨 34 个核心 Go 文件、2,447 行原项目真实源码）**；第 11 章所有子系统齐备后，把第 2 章的最小骨架正式升级为真正的全功能生产入口 `cmd/foundry`。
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

| 章 | 症状 / 问题 | 本章手写的核心后端单元（共 60 个） | 累计文件数 | 验收方式 |
| --- | --- | --- | --- | --- |
| [1](01-the-big-picture.md) | 我想把分散的库和文档变成可追溯、可推理的知识图谱 | 全局地图、四层架构、核心术语、本地环境 | 0 | 环境与依赖就绪 |
| [2](02-walking-skeleton.md) | 目录是空的，怎么先用最少文件跑通健康探针、节拍器与停机？ | `tasks.Tick`（1）+ 最小骨架 `cmd/foundry/main.go` | **11** | `go build ./...` + `go run` 探活 |
| [3](03-connectors-and-sync.md) | 怎么安全接多源数据并做全量快照与增量差分？ | `secretbox`（3）、`guard`（2）、`postgres` 快照/行读（2）、`snapshot` Digest/Compare（2）（共 9） | 199 | `secretbox` / `snapshot` / `connector` 单测 |
| [4](04-files-and-documents.md) | 除了数据库还有 CSV/Parquet/PDF/MDX，怎么防 OOM 与错位？ | `budgetReader.Read`、`filesource.join`、`BlankMDX`/`mdxBlanker.run`、`PDFs.Text`（共 5） | 211（+12） | `filesource` / `document` / `document/read` 单测 |
| [5](05-ontology-modeling.md) | 怎么持久化任务队列、决策增量同步，并定义本体、规则与版本？ | `store.claimLease`、`syncer.readMode`、`ontology.Parse`/`Validate`、`FoundryNormName`、`SetCurrentOntologyVersion`（共 6） | 412 | `ontology` / `syncer` / `store/model` 单测 |
| [6](06-ontology-agent-pipeline.md) | 手写大本体太慢，如何安全编排 Ontology Agent 多轮建模与路由？ | `TableSourceID`、`ParseDocumentRoutes`、`NewModelKey`、`LoadRefusal`、`Generator.Run`（共 5） | 544 | `ontologyagent` 单测 |
| [7](07-helixdb-and-knowledge-graph.md) | 怎么安全写入 HelixDB、增量 Diff Reload 并防双写脑裂？ | `helixgateway.Query`、`graphproxy`（4）、`AskingQuery`、`fitsChangeFile`、`renewLease`（共 8） | 583（+39） | `helixgateway` / `graphproxy` / `foundry-graph-worker` 单测 |
| [8](08-data-governance.md) | 抽取有歧义、本体会落后、自动化怕死循环、成员要按源隔离 | `decisions`、`FoundryHealFinding.Next`、`heal.audit`、`automation.topological`、`Grants.Covers`/`Part`/`Holds`（共 7） | 615（+32） | `automation` / `access` / `heal` / `decisions` 单测 |
| [9](09-graph-exploration.md) | 业务探索要实时规则推理、防超级节点、还要精确查审核与引文 | `foundry-read.Read`/`acquire`、`ListFoundryReviews`、`foundryFactQuote` + 前端复用说明（共 4） | 772 | `services/foundry-read` / `api` 单测 |
| [10](10-business-recall.md) | 业务系统、外部 Agent 和看板如何安全、幂等、可追溯地召回？ | `askworker.run`/`within`、`serveHTTP`/`httpClientToken`、`integrationHosts`、`dashboard.PublicQuery`/`Public`（共 7） | 816（+44） | `integration` / `local` / `dashboard` / `ask-worker` 单测 |
| [11](11-evaluation-and-quality.md) | 如何量化评测质量，并把全部子系统总装进生产 `cmd/foundry`？ | `assessor.attempt`、`insightTotals`、`prober.probe`、`reviser.run` + 生产 `main`/`run`/`openDB`/`serve`（共 8） | 896（+80） | `ask-worker` / `ontology-worker` / `api` / `cmd/foundry` 单测 |
| [12](12-troubleshooting-and-next-steps.md) | 全栈合拢：复制前端与 `agent-host`，排错清单与整仓最终验收 | `support 12` 引入前端与辅助工具，0 手写，整仓最终验收 | 1,444 | `steps.py audit 12` + `check 12` + `go build ./...` |
| [A](appendix-a-api.md) | 这个库或协议头是干什么的？ | 外部库、SQL 特性与协议头速查表 | — | 速查 |
| [B](appendix-b-coverage.md) | 到底写过哪些函数、哪些直接配套？ | 四级覆盖清单、完整调用链、60 个手写单元精确源码行号 | — | 审计对照 |

## 每章固定结构

每章都按同一节奏展开：

1. **上一章留下的问题** + **由外往里改（架构定位图）** + **本章任务卡**（要解决什么 / 要实现什么 / 要调用什么 / 为什么这样做）。
2. **`steps.py` 准备命令**（`support` + `files`）。
3. **逐个真实生产函数（`<!-- implement: ... -->`）+ 逐行看**（解释每一处工程细节为什么非这样写不可）。
4. **走一遍**（用 Acme Corp 的真实数据手算跑通关键链路）。
5. **本章验收**（在 `$LEARN/backend` 下运行对应 Go 编译/单元测试与 `steps.py check`，以及引出下一章的新症状）。
