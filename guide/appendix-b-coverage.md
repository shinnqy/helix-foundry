# 附录 B：源码覆盖、配套范围与回放

基准是 `9ffd68f0de6a686930e7ea85485f28dc1ad9cab8`。前期的学习工程只启用当前调用链，使用与产品相同的包、进程入口、REST 路径和持久化表。必须理解的 Go 实现放在章节里，配套代码和各阶段完整差异由[清单](steps.toml)记录。

| 章  | 沿着哪些生产符号读写                                                                                        | 独立行为检查                                                          |
| --- | ----------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| 02  | `main → load → run → serve`                                                                                 | 二进制启动、探针就绪、收到中断后退出                                  |
| 03  | `TestConnector → testSource → Discover`，`CreateConnector → Seal`                                           | 发现六张表，重启后取回同一 ID                                         |
| 04  | `SyncConnector → queueConnectorSync → ClaimConnectorSync → drain → Syncer.Run → fullTable → publishFull`    | 任务成功，按元数据的对象键读出 `SUB-2028`                             |
| 05  | `readMode → readFull/readChanges`，`readTables → SourceSnapshot`，`publishFull → Digest/Compare`            | 相同行集得到空差分，改一行计为一次更新                                |
| 06  | `CreateFoundryDocument → PresignPut → CompleteFoundryDocumentUpload`，document worker 的 `read → PDFs.Text` | PUT 实际文件；验证完成门槛和工作进程测试；从 PDF 取出指定页的通知条款 |
| 07  | `GenerateOntology → process → sampleDraft / Generator.Run`                                                  | 六张已同步的表与文档集产生实际版本，固定夹具覆盖多轮草案              |
| 08  | `CreateFoundryLoad → LoadRefusal`，graph worker 的 `run → ingest / extract`                                 | 同一令牌返回同一 load，worker 测试核对快照固定与租约                  |
| 09  | `ReadFoundryGraph → reader.Read → workspaceLimit.acquire`                                                   | 读取固定 load 的规则和结果，并发额度回收                              |
| 10  | `ListFoundryReviews → SettleFoundryReview`，graph worker 的 `decisions`                                     | 从当前图核对候选，把有效决定带入抽取，跳过失效决定                    |
| 11  | `AskFoundryQuestion → askFoundryQuestion → runner.run`                                                      | API 入队、流式事件、回答落库，以及权限变化时的处理                    |
| 12  | `assessor.attempt → insightTotals`，`reviser.run`                                                           | 运行及证据对应、评测记录、源码比对和构建                              |

## 为什么有些章文件多，有些章只改原文件

首次加载某个 Go 包时，同时需要该包的类型、生成协议、嵌入资源和编译依赖。第 3 章使用只注册 PostgreSQL 的目录和精简的 owner 服务。第 4 章增加同步所需的迁移、对象存储和 worker。第 5 章主要扩展已有文件里的读取和发布分支。第 6 章转到文档 API、生产 store 和上传服务，迁移、包接口、schema 及测试夹具也在这一步进入。各章的 `step files` 把需要动手写的文件标为 `edit`。配套文件可按自己关心的调用点阅读。

第 12 章的标准树覆盖清单中指定的 1,754 个文件，包括完整 `backend/`、站点、契约和测试。此时所有阶段代码都恢复为固定版本。外部 Ontology Agent 的内部实现、托管 WFE、HelixDB 内核由各自项目提供。登录、计费、营销页、重复连接器和 UI 样式随工程配套；当来源权限、凭证或加载准入影响数据正确性时，正文沿实际调用说明。实验客户端、Compose 配置和样例证据检查在 `LAB`，应用进程只运行学习仓库自己的源码。

## 已经跟写过旧版第 3 章

在独立的新目录生成新版参考，不影响自己的工程。旧 `pkg/secretbox` 和 `connector/guard.go` 对应新第 3 章；`pgCopyRows` 和行输出对应第 4 章；`SourceSnapshot`、`Digest` 和 `Compare` 对应第 5 章。迁移时先核对包路径、函数签名和调用方，再决定保留已有实现及自己的注释。旧版 `main.go` 里的课程路由可以整体与新版第 2、3 章的入口对照。

## 从空目录复验教程

以下是维护者回放读者工作的方式。要自己练习时，用正文的实现逐个填入 `TODO`。命令中的 `git apply` 只应用差异，无需在学习目录建立 Git 仓库。行为验收使用每章所列的 Go 命令、HTTP 请求和样例，不读取本仓库的 Go 实现。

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

`audit` 核对正文代码是否属于对应章节的完成态，标为“固定提交”的函数还逐段比对 Git 对象。`check` 独立核对学习工程的路径、内容和可执行位。运行示例、验证 Agent 协议和检查最终源码是三项不同的验收。
