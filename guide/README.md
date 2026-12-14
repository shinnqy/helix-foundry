# 从零实现 Helix Foundry：从入口出发的逐步指南

这份指南带你在**一个空目录**里，按**总 → 分、问题驱动、逐章增量**的方式，亲手写出与 Helix Foundry 固定提交（`9ffd68f0de6a686930e7ea85485f28dc1ad9cab8`）核心后端**逐字节一致**的企业级本体与知识图谱平台。

全书围绕仓库自带样例公司 **Acme Corp** 的一个真实业务问题展开：**Brightmoor 现在买了多少席位，续约时想减到多少，合同要求提前几天书面通知？** 关系订阅行、电话纪要和 PDF 合同来自同一家样例公司；每一章都由上一章留下的“真实症状”自然引出，在上一章编译好的同一份 `cmd/foundry` 工程和同一份持久化数据上继续演进，绝不插生硬的教学胶水代码。[业务数据](../local/acme/acme.sql) · [样例合同与纪要](../backend/sample/acme)

## 问题链：整份指南就是这张表

每一章都先承接上一章留下的症状，再由外往里深入真实生产调用链，最后在学习目录里独立验收并交出下一章依赖的标识与结果：

| 章 | 上一章留下的症状 / 本章要解决的问题 | 从哪里进入 | 本章交给后续章节的结果 |
| --- | --- | --- | --- |
| [01 全局地图](01-the-big-picture.md) | 事实分散在关系库、PDF 合同与纪要里，纯单库或向量检索答不全也溯不了源 | 一个真实续约问题 | 认识同一条订阅 `SUB-2028`、文档、版本与 `load` 的接力链 |
| [02 启动入口、配置与可运行骨架](02-walking-skeleton.md) | 目录是空的，怎么先搭出可配置、可探活、可逆序优雅停机的主进程骨架？ | `foundry -config` | 唯一入口二进制 `cmd/foundry` 与多组件 `serve` 调度框架 |
| [03 多源数据接入与 PostgreSQL 连接器](03-connectors-and-sync.md) | 骨架还是空的：怎么安全连库、查出只读账号可见的主外键、防 SSRF 并加密落库？ | 测试与保存连接 | 6 张表的结构与主外键、重启后仍可查回的 `connectorId` |
| [04 异步同步、任务租约与首次快照发布](04-sync-and-snapshots.md) | 只能看表结构还读不到行：怎么异步解耦大表搬运、防并发重入并写 S3 快照？ | 对该连接提交同步 | 可追踪的 `syncId`、6 份不可变 S3 表快照与 MySQL 元数据 |
| [05 跨表一致性、快照复用与增量差分](05-incremental-sync.md) | 数据没变也在反复空刷、多表读不在同一时刻、改 1 行不知改了哪行怎么办？ | 对同一连接再次同步 | 跨表一致快照、无变更零上传复用、单行修改精准定位到 `SUB-2028` |
| [06 文件源、非结构化文档与解析流水线](06-files-and-documents.md) | 关系表里没有“提前 30 天通知”条款：大 PDF 怎么不撑爆内存、无乱码分页提取？ | 合同上传与读取 | `setId`、`documentId`、三段直传原件与可定位到第 1 页的合同条款 |
| [07 Ontology 建模、Agent 协同与版本管理](07-ontology-modeling.md) | 表和文档还是孤立字段：怎么定义业务实体/关系/规则、钉死输入并产出版本？ | 选取连接与文档集发起生成 | 不可变的 `agent_bundle` 版本 `versionId` |
| [08 HelixDB 接入、图谱加载与增量刷新](08-helixdb-and-knowledge-graph.md) | 版本只是蓝图还没进图库：怎么防重复加载、守住规则门禁、安全写图并增量刷新？ | 给指定版本创建 load | 幂等 `loadId`、钉死的快照输入与增量 Diff Reload 准入能力 |
| [09 图探索后端、实时规则读取与来源证据](09-graph-exploration.md) | 点开客户查属性和证据时，怎么不读错版本、裁剪受限成员视图并防邻居打爆读服务？ | 指定 load 读取实体 | 按 `load.VersionID` 实时解释规则与证据、每工作区并发隔离 |
| [10 数据治理闭环、审核回写与决定复用](10-data-governance.md) | 合同简称撞上多个候选、属性值冲突怎么办？怎么审核不串版且下次抽取自动复用？ | 审核员打开歧义项 | 服务端核实的持久化决定，支持当前加载与后续抽取自动重放 |
| [11 业务层召回、多轮问答与外部集成](11-business-recall.md) | 业务和外部 Agent 怎么直接提问并溯源、支持多轮追问且防止运行途中被撤权泄密？ | 针对 load 提问 | 异步 `questionId`、事件流、带撤权复验与引用的回答及外部 HTTP/MCP 出口 |
| [12 质量评测、全栈合拢与最终验收](12-evaluation-and-quality.md) | 怎么证伪业务答案、量化工作流价值漏斗，并把全栈代码与原仓库逐字节合拢？ | 对照运行记录与预期证据 | 端到端业务事实验证、自动评测与价值漏斗、1,754 文件逐字节一致 |

## 每章固定结构

为了让你始终知道“**为什么要写这一行代码**”，每章都遵循同一写作节奏：
1. **上一章留下的问题** + **由外往里改（调用链定位图）** + **本章任务卡**（要解决什么 / 要实现什么 / 要调用什么 / 为什么这样做）。
2. **`step support` 与 `step files` 准备命令**。
3. **沿着真实生产调用链逐个实现函数**（可折叠代码块标明“动手实现”与“跟读已有函数”）+ 每个函数紧跟 **“逐行看”**（把工程坑和设计取舍讲透）。
4. **走一遍**（结合 Acme Brightmoor 真实数据手算关键路径）。
5. **从自己的工程独立验收 + 常见排障表 + “新的症状出现了”**（自然引出下一章）。

## 从空目录跟写

准备环境：Go（最低版本见 [go.mod](../backend/go.mod)）、Git、Python 3.11+、curl、jq；基础设施使用 Docker Compose；第 12 章如需额外验收前端站点，再使用 Node 24 与项目指定的 pnpm。

先在本仓库根目录初始化目录与辅助函数：学习源码放在 `LEARN`，二进制、实验配置、密钥和各章沉淀下来的 ID 放在 `LAB`：

```bash
export UPSTREAM="$(pwd -P)"
export LEARN="$(mktemp -d "$HOME/foundry-learn.XXXXXX")"
export LAB="$(mktemp -d "$HOME/foundry-lab.XXXXXX")"
cp "$UPSTREAM"/guide/lab/{compose.yaml,foundry.env,upload.py,contract_test.go,snapshot_test.go} "$LAB/"
step() { python3 "$UPSTREAM/guide/tools/steps.py" "$@"; }
. "$LAB/foundry.env"
```

推荐使用两个终端：**终端一**运行前台 `cmd/foundry` 服务，**终端二**发 API 请求和跑验收命令。在终端二把 `UPSTREAM`、`LEARN`、`LAB` 设为同一组路径，再定义 `step` 并执行 `. "$LAB/foundry.env"`。每次切到下一章前，先在终端一按 `Ctrl+C` 停掉上一章进程，写完新章代码后执行 `build_foundry` 和 `run_foundry`；数据库、对象存储与密钥跨章持续复用，无需反复重建。`db`、`build_foundry`、`run_foundry` 的具体实现见 [foundry.env](lab/foundry.env)。

## 每章怎么写，怎么核对

以下以第 3 章为例（假设已完成第 2 章；所有相对 Go 路径以 `$LEARN/backend/` 为起点）：

```bash
step support 03 "$LEARN"
step files 03
step diff 03 > "$LAB/03.patch"
```

- **`step support <章> "$LEARN"`**：只引入本章真正需要的包、阶段配置与生产装配，把本章要求动手写的函数自动挖空为 `panic("TODO")`；已有且未变动的实现绝不覆盖，若遇到编辑冲突会明确列出文件并保留现场。
- **`step files <章>`**：列出本章需要编辑的 `edit` 文件清单。
- **`step diff <章>`**：查看本章从准备态到完成态的精确代码补丁。正文里标为“动手实现”的函数由你填入，“跟读已有函数”则已经工作、需要顺着调用链吃透设计细节；少数前期配置和 API 只保留当前已接通能力（正文标为“本章实现”），后续章节再逐步扩展。
- **`step check <章> "$LEARN"`**：先在自己的工程里跑完本章的真实行为验收，再运行 `step check` 做逐字节对齐核对（注意严格字节比较会把自加中文注释也标成差异；需要完整对照目录时可运行 `step build 03 "$LAB/reference-03"`）。已有旧版第 3 章学习仓库的读者，可参考[旧章对应关系](appendix-b-coverage.md)迁移。

## 实验环境与外部依赖边界

第 3 章起动本地 Docker MySQL 与 Acme PostgreSQL，第 4 章加入 S3 兼容存储；实验环境显式设定 `HELIX_FOUNDRY__AI__DEFAULT__PROVIDER=none`，**全程无需加载任何本地模型，也无需配置商业 LLM 密钥**。第 6 章用内置真实 PDF 合同验证 WASM 读取器；第 7 章走产品自带的 Acme 样例草案分支；第 8～12 章在真实 API 提交加载后，涉及外部 Ontology Agent 与图引擎的成功/失败分支由各自包内的生产调用方与可控测试端点确定性复验，正文同时给出完整部署上的真实查询命令。

[附录 A · 接口、标识与源码入口](appendix-a-api.md) · [附录 B · 源码覆盖、配套范围与回放](appendix-b-coverage.md)
