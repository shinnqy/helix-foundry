# 第 12 章：全栈合拢、前端复用与最终验收

**上一章留下的状态**：你已经亲手把 Helix Foundry 后端最核心的 **60 个生产函数** 从第 2 章一路填回到第 11 章，完整后端单进程总装 `cmd/foundry` 也已编译跑通。为了让第 2～11 章的学习过程始终保持极简聚焦，我们在核心章节里特意延后了 12 个雷同 SaaS/MySQL 连接器、300+ 非核心单测与 `testdata/`、未嵌入的 Proto/Contract 契约文件、外围 `services/foundry-events/` 以及前端站点。

**本章要做的事**：
1. 运行 `steps.py support 12 "$LEARN"` 一键补齐全部剩余雷同连接器（自动恢复完整的 15 连接器 `connector.NewCatalog`）、全套后端测试、契约文件、前端站点（`src/`、`public/`、`Dockerfile`、`package.json` 等）、本地订阅代理（`agent-host/`）和业务接入样例（`examples/ask_tool.py`），让 `$LEARN` 合拢成与固定提交 `9ffd68f0de6a686930e7ea85485f28dc1ad9cab8` 逐字节一致的完整全栈工程；
2. 跑通最终四项整仓验收：**`steps.py audit 12`**、**`steps.py check 12`**、**`go build ./...` / `go vet ./...`** 以及 **本地 Docker 全栈启动**；
3. 留下一份实战高频排错清单、架构已知边界和自查题，方便你后续独立开发类似系统时随时查阅。

## 12.1 一键补齐雷同连接器、完整测试与前端

本章没有新的手写函数，直接用 `steps.py support 12` 补齐剩余全部上游文件并合拢到 `$LEARN`：

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 12 "$LEARN"
```

## 12.2 最终整仓验收

依次运行以下 4 步，确认你的 `$LEARN` 目录与原项目固定提交逐字节一致、编译无警告、并可拉起全栈：

```bash
# 1. 校验全指南 60 个手写片段与固定提交 9ffd68f0 逐字节一致
python3 "$UPSTREAM/guide/tools/steps.py" audit 12

# 2. 逐文件比对你的学习目录 "$LEARN" 与第 12 章基准树（含全部前后端文件）
python3 "$UPSTREAM/guide/tools/steps.py" check 12 "$LEARN"

# 3. 后端全量编译与静态检查
cd "$LEARN/backend"
go build ./...
go vet ./...

# 4. 可选：如需带真实 MySQL/PostgreSQL 跑全套后端集成测试（需要 Docker）
docker compose -f compose.test.yaml up -d --wait
HELIX_TEST_ROOT_DSN='root:helix@tcp(127.0.0.1:3307)/' go test ./...
docker compose -f compose.test.yaml down -v
```

如果想在本地拉起包含前端 UI、你亲手写完的后端、Ontology Agent、HelixDB、SeaweedFS 和 Acme Corp 示例库在内的完整单机栈：

```bash
cd "$LEARN"
FOUNDRY_IMAGE=helix-foundry/foundry:local FOUNDRY_SITE_IMAGE=helix-foundry/site:local \
  docker compose build foundry site
FOUNDRY_IMAGE=helix-foundry/foundry:local FOUNDRY_SITE_IMAGE=helix-foundry/site:local \
  docker compose up -d --wait
# 浏览器打开 http://localhost:3000 即可体验完整产品！
```

---

## 12.3 实战高频排错清单

| 症状 | 最可能的原因 | 定位与修复（对应章节） |
| --- | --- | --- |
| **Worker 续约动不动报 `lease lost` 误杀正常任务** | MySQL DSN 没开 `ClientFoundRows=true`，同毫秒 `UPDATE` 返回 `RowsAffected() == 0` | 检查 `openDB` 里 `mc.ClientFoundRows = true`（第 11 章） |
| **高并发时 MySQL 频繁报 `Error 1213: Deadlock`** | 不同事务锁表顺序不一致 | 严格遵守全局加锁顺序：`foundry_ontologies (ORDER BY created_at, id)` → `connectors` → `foundry_document_sets (ORDER BY id)` → `foundry_documents / connector_tables`（第 3 章） |
| **PostgreSQL 只读账号同步找不到主/外键** | 查了 `information_schema`，PG 对非表 owner 隐藏约束 | 改查 `pg_catalog.pg_constraint`（第 3 章） |
| **删除 PG 连接器后客户库磁盘持续上涨** | 未清理 PG 逻辑复制槽 `helix_foundry_<id>`，WAL 无法回收 | 实现 `Releaser.Release` 并接入后台 `ListStrandedConnectorCursors` 清槽（第 3 章） |
| **两次全量同步数据未变却反复上传 S3 刷图** | 直接对文件算 SHA-256，受扫描行序影响 | 改用先去重再按 `(Key, Row)` 排序的 `snapshot.Digest`（第 3 章） |
| **加载图谱中途 S3 报 `404 NoSuchKey`** | 快照清扫器删掉了正在运行加载任务依赖的老快照 | 首次尝试把快照钉进 `foundry_load_jobs.sources`，清扫过滤 `ListPinnedSnapshotKeys`（第 3、6 章） |
| **WASM PDF 提取 Emoji 或生僻字变 `U+FFFD`** | 用了逐 UTF-16 码元读取的 `GetPageText` | 改用整页一次解码的 `FPDFText_CountChars` + `FPDFText_GetText`（第 4 章） |
| **MDX 文档引文高亮全部错位** | 直接删掉了 `import`/`{expr}` 而非等长空格覆盖 | 必须用字节保长的 `BlankMDX`，前端按 `utf16At` 映射 UTF-8 偏移（第 4、9 章） |
| **本体草案生成完成但拒绝加载进图库** | 状态为 `budget_exhausted` 或 `Rules.Evaluated != Rules.Count` | 检查 `LoadRefusal` 准入条件，所有 Datalog 规则必须完成数据实测（第 6 章） |
| **只读代理 `ReadProxy` 面临重复键走私风险** | 只校验 `request_type` 却转发原始字节流 | 必须 `Unmarshal` 到 map 校验后再 `json.Marshal` 重序列化转发（第 7 章） |
| **受限成员在长 `Ask` 期间被撤权后仍看到答案** | 只在提问开始时校验过一次授权 | 跑完 `r.ask` 落盘前再调 `r.granted` + `still.within(held)` 复验（第 8、10 章） |
| **本地 Ollama 跑长 Prompt 静默截断** | 走了 `/v1` 兼容端点无法设置 `num_ctx` | 改走原生 `/api/chat` 显式传 `num_ctx: 65536` 并限单并发（第 6 章） |

---

## 12.4 架构已知边界

1. **外部闭源/独立引擎边界**：Rust `ontology-agent` 引擎与 HelixDB 的内部源码不在本仓库内，通过固定版本的容器镜像与 `contract/ontology_agent/4.26.0` JSON Schema 契约解耦协同。
2. **单机 HelixDB 逻辑隔离**：单机模式多个本体共用一个无鉴权 HelixDB，靠 `foundry_load` 属性隔离；生产多租户必须启用控制面 `ProvisionerKey` 与 `X-Helix-Tenant-ID`。
3. **无内置离线黄金评测集**：本仓库聚焦在线 6 层生产评测（`Assess`、分层随机抽样+双盲、`ReviseEval`、三臂 `Check`、`Probe`、契约回归），若需微调模型可在外部维护固定域 Golden Set 配合三臂 `Check` 运行。
4. **文档原生解析边界**：覆盖 MD/MDX/TXT、CSV/TSV/JSON/JSONL/Parquet 与有文本层的 PDF；扫描版纯图片 PDF（需外部 OCR）与 `.docx` 尚未内置。

---

## 12.5 自查题：不看正文，试着讲清楚这 8 个问题

1. 为什么 `openDB` 必须开 `ClientFoundRows = true`？为什么 `claimLease` 的 `attempts+1` 写在认领时而不是失败时？
2. 为什么 `guard.permits` 必须单独判断 `nat64` 和 `sixToFour` 并递归检查？为什么 `DialContext` 要先解析再直拨 IP？
3. 为什么 `PDFs.Text` 宁可自己调三个底层 API（`LoadPage`/`CountChars`/`GetText`）也不用现成的 `GetPageText`？
4. 为什么 `FoundryNormName` 要单独处理 `\u0130`、希腊词尾 `ς` 和 `joinsDot()`？
5. 为什么 `GraphWorker.renewLease` 里 `renewed := time.Now()` 要记在调用续约 RPC **之前**，且用 `Lease - HelixTimeoutSecs` 建本地 `fence` 定时器？
6. 为什么 `ReadProxy.ServeHTTP` 校验完 `request_type == "read"` 后还要重新 `json.Marshal(envelope)` 一遍？
7. 为什么 `AskWorker.run` 里 `defer release()` 必须写在 `defer endCall()` 之前？以及为什么 `access.Part.Holds` 里 `withheld` 的子集方向和 `tables` 刚好相反？
8. 为什么自愈门禁 `Check` 要跑**三臂**（`base_replay` / `base_fresh` / `draft`）而不是两臂 A/B？
