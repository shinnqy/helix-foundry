# 附录 B：源码覆盖、配套范围与回放

本指南以固定提交 `9ffd68f0de6a686930e7ea85485f28dc1ad9cab8` 为基准。前期学习工程只按需启用当前章节已经走通的调用链，全程复用原项目真实的 Go 包、进程入口 `cmd/foundry`、REST 路径与 MySQL 生产表——**没有临时教学专用路由，也没有脱节的玩具代码**。每一章必须吃透的核心 Go 函数放在正文里动手实现或逐行跟读，配套文件和各阶段完整边界全部由 [steps.toml](steps.toml) 声明管理。

## 一、12 章生产调用链与独立验收覆盖表

| 章 | 沿着哪些生产符号读写（共 43 处校验片段） | 脱离原项目的独立行为验收 |
| --- | --- | --- |
| [02](02-walking-skeleton.md) | `main → load → run → serve` | 编译运行 `cmd/foundry`，验证环境变量覆盖配置、`/readyz` & `/healthz` 就绪、收到 `SIGINT` 优雅退出 |
| [03](03-connectors-and-sync.md) | `TestConnector → testSource → Discover → DialContext`，`CreateConnector → Seal` | 发现 Acme 6 张表及只读账号可见主外键、重启后以原 ID 查回、`./connector` 与 `./pkg/secretbox` 安全单测 |
| [04](04-sync-and-snapshots.md) | `SyncConnector → queueConnectorSync → Tick → drain → ClaimConnectorSync → fullTable → publishFull` | 异步同步 6 张表（1,121 行）成功，查 MySQL 元数据并按 `s3_key` 从 S3 读出 `SUB-2028` |
| [05](05-incremental-sync.md) | `readMode`，`readTables → SourceSnapshot`，`publishFull → Digest / Compare` | 无变更再同步零上传复用 6 个对象；改 `SUB-2028` 为 121 席精准报告 1 条更新；`./snapshot` 单测 |
| [06](06-files-and-documents.md) | `CreateFoundryDocument → completeFoundryDocumentUpload`，`Task.read → PDFs.Text` | 三段直传真实 PDF 合同、核验完成门禁与 worker 测试、WASM PDFium 提取合同第 1 页通知条款 |
| [07](07-ontology-modeling.md) | `GenerateOntology → sampleDraft / TableSourceID / Generator.Run` | 用真实 6 张已同步表与文档集生成 `agent_bundle` 版本 `versionId`，测试覆盖多轮草案与准入 |
| [08](08-helixdb-and-knowledge-graph.md) | `CreateFoundryLoad → LoadRefusal`，`runner.ingest / fitsChangeFile` | 相同 `clientToken` 幂等返回同一 `loadId`，真实 `graph-worker` 测试核对快照钉死、租约围栏与增量准入 |
| [09](09-graph-exploration.md) | `ReadFoundryGraph → reader.Read → workspaceLimit.acquire` | 验证按 `load.VersionID` 读取、受限成员可见性传递与每工作区并发配额回收 |
| [10](10-data-governance.md) | `ListFoundryReviews → SettleFoundryReview`，`runner.decisions` | 验证防跨 Load 翻页、服务端图核实与决定持久化、下次抽取复用有效决定并跳过过期决定 |
| [11](11-business-recall.md) | `AskFoundryQuestion → askFoundryQuestion → runner.run / heldLoad.within` | 验证 API 入队幂等、流式事件落库，以及运行中途撤权时 `still.within(held)` 清空结果 |
| [12](12-evaluation-and-quality.md) | `assessor.attempt → insightTotals`（对照 `reviser.run`） | Brightmoor 三项硬事实端到端核验、评测与价值漏斗单测、`audit 12` + `check 12` + `go build/vet` |

## 二、为什么各章新增文件数不同？哪些配套，哪些跳过？

- **按真实 Go 依赖图渐进展开**：首次引入某个 Go 包时，必须一并放入它的类型定义、生成协议、嵌入资源与编译依赖。第 3 章只注册 PostgreSQL 驱动与精简的 owner 服务；第 4 章加入同步所需的迁移、对象存储与 `sync-worker`；第 5 章几乎只在已有文件上扩展读取和发布分支；第 6 章切入文档 API、生产 store、完整迁移与测试夹具。每章用 `step files <章>` 即可一眼区分哪些是你要亲手写的 `edit` 文件，其余配套文件可按感兴趣的调用点顺藤摸瓜追读。
- **最终 1,754 文件完整合拢**：第 12 章恢复全部连接器驱动、完整配置、全套后端测试、JSON Schema 契约、前端站点与 mock，使 `$LEARN` 与基准提交的 1,754 个文件逐字节一致。外部 Ontology Agent 内部引擎、托管版 WFE 与 HelixDB 内核由独立项目提供。
- **明确配套、不安排手写的内容**：登录认证、计费订阅、营销着陆页、雷同 SaaS 连接器驱动与前端 UI 样式随工程配套；凡是直接影响数据正确性的安全边界（如凭证 AAD 密封、SSRF 拨号护栏、加载准入门禁、受限成员数据源权限复验），正文均沿真实调用链亲手写实。
- **实验工具与源码隔离**：实验用的 `compose.yaml`、`foundry.env`、HTTP 上传脚本与证据检查测试放在 `$LAB`，你的服务进程始终只编译运行 `$LEARN` 里自己的源码。

## 三、如果你已经跟写过旧版第 3 章

建议在一个独立的新目录里用 `step build` 生成新版参考对照，完全不影响你已有的学习目录：
- 旧版 `pkg/secretbox` 与 `connector/guard.go` 对应新版**第 3 章**；
- 旧版 `pgCopyRows` 与快照行输出对应新版**第 4 章**；
- 旧版 `SourceSnapshot`、`Digest` 与 `Compare` 对应新版**第 5 章**；
- 旧版 `main.go` 里的教学胶水路由，新版已全部替换为真实生产入口 `cmd/foundry/run.go` + `api/`（第 2、3 章）。迁移时先核对包路径、函数签名和调用方，再决定保留已有实现和个人注释。

## 四、维护者复验：从空目录一键重放第 2～12 章

以下命令把读者的整套跟写路径从空目录完整回放一遍（无需在学习目录初始化 Git 仓库；行为验收只跑每章列出的 Go 命令、HTTP 请求和样例，绝不读取原仓库 Go 源码）：

```bash
(
  set -eu
  REPLAY=$(mktemp -d)
  for ch in 02 03 04 05 06 07 08 09 10 11 12; do
    step support "$ch" "$REPLAY"
    step diff "$ch" > "$LAB/$ch.patch"
    if test -s "$LAB/$ch.patch"; then
      (cd "$REPLAY" && git apply --whitespace=nowarn "$LAB/$ch.patch")
    fi
    step check "$ch" "$REPLAY"
    go -C "$REPLAY/backend" build -o "$LAB/foundry-$ch" ./cmd/foundry
  done
  step audit 12
)
```

- **`step audit 12`**：核对全书 43 处正文代码片段是否严格属于对应章节的完成态，其中标为“固定提交”的片段还会直接比对 Git 固定提交对象；
- **`step check <章> "$REPLAY"`**：独立逐文件核对路径、字节内容和可执行权限位。
