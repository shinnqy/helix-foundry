# 从零实现 Helix Foundry：从入口出发的逐步指南

从一个空目录写起，回答 Acme 的一个具体问题：Brightmoor 现在购买多少席位，续约时想减到多少，合同要求提前几天通知？订阅行、电话纪要和合同来自仓库自带的同一家样例公司。每章沿一次实际调用深入，在上一章的工程和数据上继续写。学习基线是提交 `9ffd68f0de6a686930e7ea85485f28dc1ad9cab8`。[业务数据](../local/acme/acme.sql) · [样例合同与纪要](../backend/sample/acme)

| 章                                                                       | 从哪里进入                 | 本章交给后续章节的结果               |
| ------------------------------------------------------------------------ | -------------------------- | ------------------------------------ |
| [01 全局地图](01-the-big-picture.md)                                     | 一个续约问题               | 认识同一条订阅、文档、版本和 load    |
| [02 启动入口、配置与可运行骨架](02-walking-skeleton.md)                  | `foundry -config`          | 能探活、能关闭的进程                 |
| [03 多源数据接入与 PostgreSQL 连接器](03-connectors-and-sync.md)         | 测试与保存连接             | 六张表的结构、重启后能查回的连接 ID  |
| [04 异步同步、任务租约与首次快照发布](04-sync-and-snapshots.md)          | 对该连接提交同步           | 任务记录、快照对象与表元数据         |
| [05 跨表一致性、快照复用与增量差分](05-incremental-sync.md)              | 对同一连接再次同步         | 无变更时复用、有变更时定位到订阅行   |
| [06 文件源、非结构化文档与解析流水线](06-files-and-documents.md)         | 合同上传与读取             | 文档集、原件、可定位到页的通知条款   |
| [07 Ontology 建模、Agent 协同与版本管理](07-ontology-modeling.md)        | 选取连接和文档集，发起生成 | 可供加载的 Acme 草案版本             |
| [08 HelixDB 接入、图谱加载与增量刷新](08-helixdb-and-knowledge-graph.md) | 给指定版本创建 load        | 可跟踪的图任务，固定的加载输入       |
| [09 图探索后端、实时规则读取与来源证据](09-graph-exploration.md)         | 指定 load 读取实体         | 按该版本解释属性、规则和证据         |
| [10 数据治理闭环、审核回写与决定复用](10-data-governance.md)             | 审核员打开歧义项           | 可用于当前加载及后续抽取的决定       |
| [11 业务层召回、多轮问答与外部集成](11-business-recall.md)               | 针对 load 提问             | 问题、事件和带来源的结果             |
| [12 质量评测、全栈合拢与最终验收](12-evaluation-and-quality.md)          | 对照运行记录和预期证据     | 核验业务答案、编译完整后端并比对源码 |

## 从空目录跟写

需要 Go（最低版本见 [go.mod](../backend/go.mod)）、Git、Python 3.11+、curl、jq。基础设施示例使用 Docker Compose；最后验收站点时使用 Node 24 和项目指定的 pnpm。先在本仓库根目录运行以下命令。学习源码放在 `LEARN`，二进制、实验配置、密钥和各章生成的 ID 放在另一个目录 `LAB`。

```bash
export UPSTREAM="$(pwd -P)"
export LEARN="$(mktemp -d "$HOME/foundry-learn.XXXXXX")"
export LAB="$(mktemp -d "$HOME/foundry-lab.XXXXXX")"
cp "$UPSTREAM"/guide/lab/{compose.yaml,foundry.env,upload.py,contract_test.go,snapshot_test.go} "$LAB/"
step() { python3 "$UPSTREAM/guide/tools/steps.py" "$@"; }
. "$LAB/foundry.env"
```

使用两个终端。第一个运行前台服务，第二个发请求。在第二个终端将上面三个变量设为同一组实际路径，再定义 `step`、载入 `"$LAB/foundry.env"`。每次切换章节先用 Ctrl+C 停掉上一个前台进程，完成新章的代码后运行 `build_foundry` 和 `run_foundry`。数据库和对象存储保持运行，密钥只需初始化一次。`db`、`build_foundry`、`run_foundry` 的实现见 [foundry.env](lab/foundry.env)：分别调用 Docker Compose、`go build ./cmd/foundry` 和自己的二进制。

## 每章怎么写，怎么核对

以下以第 3 章为例（先完成第 2 章）。所有相对 Go 路径都以学习工程的 `backend/` 为起点。

```bash
step support 03 "$LEARN"
step files 03
step diff 03 > "$LAB/03.patch"
```

`support` 安装本章依赖与正式装配位置，并把需要填写的函数留在生产路径上。用 `files` 找 `edit` 行，再打开正文标出的函数；可折叠代码把本章需要填写的函数标为“动手实现”，把已经工作、这次需要深入理解的函数标为“跟读已有函数”。`diff` 精确列出准备后到完成态的改动。已有实现如果本章继续调用，保留原文。少数开头的 API 和配置只实现当前已经接通的能力，正文用“本章实现”标出，随后逐步扩展。生成协议、数据库迁移、重复驱动和前端样式随使用者配套。

先在学习工程运行章节的行为验收，再执行 `step check 03 "$LEARN"`。如需比较，`step build 03 "$LAB/reference-03"` 会在一个空目录还原标准答案。源码校验是严格的字节比较，自己的中文注释也会表现为差异；遇到已有编辑冲突，`support` 列出文件并保留现场。已有旧版第 3 章学习仓库的读者可单独生成新版参考目录，按函数迁移已有实现。[旧章对应关系](appendix-b-coverage.md)

## 实验使用哪些服务

第 3 章启动独立的 MySQL 和 Acme PostgreSQL，第 4 章加入 S3 兼容存储。第 6 章用实际 PDF 验证读取器；第 7 章走产品自带的 Acme 样例草案分支。实验环境显式设 `HELIX_FOUNDRY__AI__DEFAULT__PROVIDER=none`。第 8 章在真实 API 提交加载；图写入、typed read、审核、Ask 和评测的成功与失败分支，使用各自包内的生产调用方和测试端点复验。正文另列已有可查询 load 时的实际请求。跑这些检查无需加载模型。

[接口与标识速查](appendix-a-api.md) · [源码覆盖、配套范围与回放](appendix-b-coverage.md)
