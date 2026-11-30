# 附录 A：核心外部 API、协议与数据库机制速查

这里汇集了全书用到的关键标准库、外部依赖、数据库机制与协议头：它做什么、本项目为什么选它。括弧里的数字是第一次出现的章节。

---

## MySQL 8 与 Go `database/sql`

| 机制 / API | 做什么 | 这里为什么用它 |
|---|---|---|
| `mc.ClientFoundRows = true`（2） | `UPDATE` 返回匹配行数而非值变更行数 | 租约续约同毫秒内重复写同一 `lease_until` 时不会误判 `RowsAffected == 0` |
| `FOR UPDATE SKIP LOCKED`（2） | 行级排他锁，已被其他事务锁住的行直接跳过 | 多 Worker 并发认领队列任务，零阻塞、零重复认领 |
| `active_key TINYINT` + `UNIQUE (res_id, active_key)`（2） | 活跃置 `1`、终态置 `NULL`；SQL 中 `NULL != NULL` | 原子保证同一连接器/本体最多 1 个活跃任务，同时保留无限条历史任务 |
| 空安全等号 `<=>`（5） | `NULL <=> NULL` 为真 | `SetCurrentOntologyVersion` 对可空的 `current_version_id` 做 CAS 乐观锁 |
| `COALESCE(started_at, NOW(6))`（2） | 仅在首次为 `NULL` 时写入时间 | 崩溃重试后保留最早开始时间，用于计算总 Wall Time |
| `JSON_EXTRACT(definition, '$.mappings_toml')`（5） | 仅从大 JSON 列里提取单个字段 | 避免把几 MB 的 `ontology_versions.definition` 整行拖回内存 |
| `goose` 嵌入式迁移（2） | 按序执行版本化 SQL 迁移 | 单机版先跑 `local/directory/migrations`，再跑 `store/migrations` |

---

## Go 标准库与并发安全

| API | 做什么 | 这里为什么用它 |
|---|---|---|
| `signal.NotifyContext`（2） | 监听 `SIGINT`/`SIGTERM` 自动取消 ctx | 优雅停机总开关 |
| `errgroup.WithContext`（2） | 并发启动多组件，任一出错取消全体 | 同时管理前端 API 与全部后台 Worker |
| `context.WithoutCancel`（2） | 派生不受父 ctx 取消影响的上下文 | 优雅停机或任务取消后，依然能把终态或退回队列的 SQL 写进 MySQL |
| `context.AfterFunc`（4、7） | ctx 取消时自动触发回调 | 租约取消时立刻销毁 `ReadProxy` 令牌或 `Kill` WASM PDFium 实例 |
| `crypto/aes` + `cipher.NewGCM`（3） | 带认证的对称加密（AEAD） | `secretbox.Keyring` 密封连接器密码、AI Key 与公开看板令牌，并用 AAD 绑定行 ID |
| `crypto/subtle.ConstantTimeCompare`（7） | 常量时间字节比较 | 校验 `graphproxy` 临时令牌与 `site-token`，防止计时侧信道攻击 |
| `http.NewCrossOriginProtection()`（10） | Go 标准库跨站请求防护 | 防止恶意网页跨站调用本地 `127.0.0.1:8081` 的 MCP / HTTP Ask |
| `io.LimitReader(r, max+1)`（4、7） | 限制最多读取 `max+1` 字节 | 精确区分“刚好等于上限”与“超出上限”，防大响应或大请求体 OOM |
| `iter.Seq2`（4） | Go 1.23+ 惰性流式迭代器 | `filesource.Schema.Rows(ctx)` 逐行吐出百万行表数据，内存恒定 |
| `hash/maphash`（4） | 高速 64 位非加密哈希 | `filesource` 在 200 万行内极低内存检测 `id` 列唯一性 |
| `golang.org/x/text/unicode/norm`（5） | Unicode NFKC / NFC 规范化 | `FoundryNormName` 与 Rust / TS 端保持逐字符一致的实体名归一化 |

---

## 数据接入、存储与解析依赖

| 库 / API | 做什么 | 这里为什么用它 |
|---|---|---|
| `pgx/v5` + `pglogrepl`（3） | PostgreSQL 驱动与逻辑复制协议客户端 | 统一只读快照、`EXPORT_SNAPSHOT` 与 `pgoutput` WAL 增量 CDC |
| `go-mysql-org/go-mysql/replication`（3） | MySQL Binlog / GTID 流式复制 | 支持主从切换不丢进度的 MySQL 增量同步 |
| `aws-sdk-go-v2/service/s3`（3、4） | S3 兼容对象存储客户端与 Presigner | 不可变表快照、Delta 批次、文档 Presigned PUT 与 `IfNoneMatch: "*"`（`PutOnce`） |
| `apache/arrow-go/v18/parquet`（4） | 纯 Go Parquet 读取 | 仅凭 `ReaderAt` 范围读 1 MiB Footer 即可预览 S3 Parquet 表结构 |
| `go-pdfium` + `wazero`（4） | 零 CGO 的 WebAssembly 版 PDFium | 每个 PDF 独立 512 MiB 内存沙箱，畸形 PDF 绝不拖垮 Go 进程，零内存泄漏 |
| `bufconn.Listen`（2） | 内存级虚拟网络监听器 | `grpc-gateway` 在进程内直连 gRPC 服务，零网络开销 |
| `go.uber.org/dig`（2） | 反射式依赖注入容器 | 装配 `foundry-read` 与 7+ 个 Worker 到统一 `group:"components"` |

---

## 协议、HelixDB 与 Agent 集成

| 协议 / API | 做什么 | 这里为什么用它 |
|---|---|---|
| `POST /v2/query`（7、9） | HelixDB v3 JSON AST 查询接口 | 统一读写入口，Go 侧无需拼接 HQL 文本 |
| `X-Helix-Require-Writer`（7） | 指示网关路由到主写节点 | 确保加载后的只读查询立刻可见刚提交的数据 |
| `X-Helix-Await-Durable`（7） | 等待写操作落盘持久化 | 仅读写代理 `Proxy` 放行，`ReadProxy` 明确拒绝 |
| `X-Helix-Tenant-ID`（7） | 托管模式指定租户库 | 仅控制面 `helixgateway` 注入，`graphproxy` 拒绝任何客户端自带该头 |
| `x-foundry-model-key`（6） | gRPC Outgoing Metadata 头 | 单次调用透传模型 API Key 给 Sidecar，永不进入请求体 JSON |
| `modelcontextprotocol/go-sdk/mcp`（10） | Go 官方 MCP SDK（Streamable HTTP） | 暴露 38 个结构化工具供外部 Agent 与 Founder 复用 |
| `Idempotency-Key` + `200`/`202`（10） | HTTP Ask 异步长轮询幂等协议 | 25 秒内直返 200，超时返 202 + `Location`，断网重传不重复扣费 |
| `ajv`（2020-12） / `google/jsonschema-go`（11） | TS 与 Go 双向 JSON Schema 校验器 | 把前端、Mock、Go 后端与 Rust Sidecar 死死钉在 `4.26.0` 契约上 |
| `rehype` HAST 插件 + `TextEncoder`（9） | HTML 抽象语法树转换与 UTF-8 编码 | 把引擎 UTF-8 字节偏移无损映射到 JS UTF-16 下标并在文本叶子节点安全包裹 `<mark>` |
