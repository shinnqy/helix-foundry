# 第 2 章：启动入口、配置与可运行骨架

**上一章留下的问题**：我们已经看清了 Helix Foundry 的四层架构和 `main → load → run` 的入口位置，但学习目录 `$LEARN` 目前还是空的——既没有一个能用 `foundry -config` 启动的二进制，也没有健康检查接口，更没有统一托管未来所有 API 服务与后台 worker、并在收到 `SIGINT`/`SIGTERM` 时按依赖顺序优雅停机的骨架。

## 由外往里改：本章在全局中的位置

```text
命令行启动: foundry -config foundry.yaml  （或离线命令: foundry init-secrets）
    │
    ▼
cmd/foundry/main.go   ──► main() 解析子命令与 -config 参数
    │
    ▼
cmd/foundry/config.go ──► load() 叠加三层配置：默认值 < YAML 文件 < HELIX_* 环境变量
    │
    ▼
cmd/foundry/run.go    ──► run() 监听中断信号、绑定健康端口、构造探针
                              │
                              ▼
                          serve() 启动 /healthz /readyz /metrics + errgroup 并发托管组件 + 逆序优雅停机
```

## 本章任务卡

| 维度 | 说明 |
| --- | --- |
| **要解决什么** | 从空目录建出后续 10 章持续演进的唯一入口二进制 `cmd/foundry`，解决分层配置覆盖、健康/就绪探针隔离以及多组件并发启停与逆序关闭问题 |
| **要实现什么** | 动手实现 3 个函数：`cmd/foundry/main.go` 的 `main`（固定提交）、`cmd/foundry/run.go` 的 `run`（本章实现）与 `serve`（固定提交） |
| **要调用什么** | `koanf` 分层配置（`config.go`）、`pkg/log` 结构化日志、`golang.org/x/sync/errgroup`、`prometheus/client_golang` |
| **为什么这样做** | 把生命周期骨架先钉稳，后面第 3 章加 REST/gRPC 前端、第 4 章加同步 worker 时，只需往 `serve(..., parts)` 的切片里追加组件，启停与探活逻辑一行不改 |

在同一个学习目录执行准备命令，查看本章需要动手填写的位置：

```bash
step support 02 "$LEARN"
step files 02
```

## 2.1 从命令参数走进分层配置：`main`

为什么 `cmd/foundry` 的 `main` 不能直接一上来就读 YAML 配置文件？因为生产容器编排（`docker compose`）里第一步执行的是**无网络初始化容器** `foundry init-secrets`——它负责离线生成 `site-token`、`mysql-password`、`s3-secret`、`connector-key`，此时根本还没有配置文件和数据库密码。所以 `main` 必须在调用 `load(*path)` **之前**拦截 `init-secrets` 子命令。

打开 `backend/cmd/foundry/main.go`，实现 `main`：

<details>
<summary>cmd/foundry/main.go · main（动手实现，固定提交）</summary>

<!-- implement: backend/cmd/foundry/main.go -->

```go
func main() {
	flags := flag.NewFlagSet("foundry", flag.ContinueOnError)
	path := flags.String("config", "", "path to the configuration YAML")
	if err := flags.Parse(os.Args[1:]); err != nil {
		os.Exit(2)
	}
	if args := flags.Args(); len(args) > 0 {
		if args[0] != "init-secrets" {
			fmt.Fprintf(os.Stderr, "foundry: unknown command %q\n", args[0])
			os.Exit(2)
		}
		logger := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("command", "init-secrets")
		if err := runInitSecrets(args[1:], os.Getenv, logger); err != nil {
			fmt.Fprintln(os.Stderr, "init-secrets:", err)
			os.Exit(1)
		}
		return
	}
	cfg, err := load(*path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(1)
	}
	if err := run(context.Background(), cfg); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}
```

</details>

**逐行看 `main`：**
1. **`flag.NewFlagSet("foundry", flag.ContinueOnError)` + 退出码区分 `2` 与 `1`**：参数解析失败或遇到未知子命令统一返回 Unix 约定的用法错误码 `2`；运行期配置错误或启动失败返回 `1`，方便外层脚本与容器监控准确区分“命令写错了”还是“环境故障”。
2. **`init-secrets` 抢在 `load(*path)` 之前执行**：保证密钥初始化阶段完全不依赖 YAML 配置与网络，且日志直接用 `slog.NewTextHandler(os.Stderr, nil)` 独立输出到标准错误。
3. **跟读 `backend/cmd/foundry/config.go` 中的 `load`**：它使用 `koanf` 按**默认值 < YAML 文件 < `HELIX_` 环境变量**三层叠加，并将双下划线 `__` 拆为嵌套键（例如 `HELIX_LOCAL__LISTEN__HEALTH` 对应 `local.listen.health`）。本章的 `Config` 只保留日志与健康监听地址，外部存储和数据库的字段会在真正接入它们的那一章才加入。

## 2.2 从 `run` 到可逆序停止的多组件托管：`run` 与 `serve`

进程起来之后，怎么把“操作系统退出信号”、“端口监听”、“探针状态”和“未来十几个并发组件” cleanly 地串在一起？

先在 `backend/cmd/foundry/run.go` 实现本章阶段的 `run`：建立监听 `SIGINT`/`SIGTERM` 的根上下文，初始化结构化日志，提前 `net.Listen` 抢占健康端口（端口被占就立刻失败，不白白拉起后面的资源），再把空组件列表 `nil` 交给 `serve`。

<details>
<summary>cmd/foundry/run.go · run（动手实现，本章实现）</summary>

<!-- stage: backend/cmd/foundry/run.go -->

```go
func run(parent context.Context, cfg *Config) error {
	ctx, stop := signal.NotifyContext(parent, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	logger := log.New(cfg.Log.Format, cfg.Log.Level)
	slog.SetDefault(logger)
	ctx = log.Into(ctx, logger)

	healthLn, err := net.Listen("tcp", cfg.Local.Listen.Health)
	if err != nil {
		return fmt.Errorf("health listen %s: %w", cfg.Local.Listen.Health, err)
	}
	probes := newProbes(func(context.Context) error { return nil }, logger)
	return serve(ctx, logger, probes, healthLn, nil)
}
```

</details>

**逐行看 `run`（本章最小版）：**
- **`slog.SetDefault(logger)` + `ctx = log.Into(ctx, logger)`**：同时设置全局默认 logger 与上下文 logger，保证那些没显式传 logger 的库（例如后续的 gRPC 拦截器）也能按同一格式和日志级别输出。
- **`newProbes(func(context.Context) error { return nil }, logger)`**：今天还没有数据库，就绪检查直接返回 `nil`；到第 3 章接上 MySQL 后，这里会自然替换成 `db.PingContext`。

接下来在同一文件实现生产级的 `serve`——它是整个单进程后端的“总调度室”，从第 2 章一直用到第 12 章原封不动！

<details>
<summary>cmd/foundry/run.go · serve（动手实现，固定提交）</summary>

<!-- implement: backend/cmd/foundry/run.go -->

```go
func serve(ctx context.Context, logger *slog.Logger, probes *probes, healthLn net.Listener, parts []component) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", probes.LivenessHandler())
	mux.HandleFunc("/readyz", probes.ReadinessHandler())
	mux.Handle("/metrics", promhttp.Handler())
	healthSrv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	eg, egCtx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		if err := healthSrv.Serve(healthLn); !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("health: %w", err)
		}
		return nil
	})
	for _, p := range parts {
		eg.Go(func() error {
			logger.Info("started", "part", p.Name())
			if err := p.Start(egCtx); err != nil && !errors.Is(err, context.Canceled) {
				return fmt.Errorf("%s: %w", p.Name(), err)
			}
			return nil
		})
	}
	probes.markReady()
	logger.Info("foundry ready")

	<-egCtx.Done()
	logger.Info("foundry shutdown", "reason", egCtx.Err())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	for i := len(parts) - 1; i >= 0; i-- {
		if err := parts[i].Stop(shutdownCtx); err != nil {
			logger.Error("stop", "part", parts[i].Name(), "err", err)
		}
	}
	_ = healthSrv.Shutdown(shutdownCtx)
	if err := eg.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
```

</details>

**逐行看 `serve`（三个生产级关键细节）：**
1. **健康探针与监控指标独立成监听端口**：`/healthz`（存活）、`/readyz`（就绪）和 `/metrics`（Prometheus 指标）只挂在专用的 `healthLn` 上，绝不与面向外部调用方的业务 API 共用端口；且显式配置 `ReadHeaderTimeout: 10 * time.Second` 防慢头攻击（Slowloris）。
2. **`errgroup.WithContext(ctx)` 实现“任一组件异常即联动全局停机”**：任何一个 goroutine 返回非 `context.Canceled` 错误，都会自动取消 `egCtx`，触发整个进程的清理流程，不会出现“半死不活的僵尸进程”。
3. **`for i := len(parts) - 1; i >= 0; i--` 逆序优雅停机 + 独立 `shutdownCtx`**：
   - 为什么要新建 `context.WithTimeout(context.Background(), shutdownGrace)` 而不是复用 `egCtx`？因为此时 `egCtx` **已经取消了**！用已取消的 context 去调 `Stop` 会瞬间超时，在途任务根本来不及把状态写回数据库。
   - 为什么要**逆序**关闭？后面我们会把对外 API 前端放在 `parts[0]`、后台 worker 放在后面；逆序关闭就能保证后台 worker 先优雅收尾退还租约，前端服务最后停止！

## 2.3 从自己的工程验收

### 第一步：验证环境变量覆盖配置并启动进程

在终端一执行（用 `HELIX_LOCAL__LISTEN__HEALTH` 覆盖 YAML 里的默认健康端口，亲眼确认环境变量层生效）：

```bash
export HELIX_LOCAL__LISTEN__HEALTH=127.0.0.1:18083
go -C "$LEARN/backend" build -o "$LAB/foundry" ./cmd/foundry
"$LAB/foundry" -config "$LEARN/backend/cmd/foundry/foundry.yaml"
```

预期终端一打印 `foundry ready` 且进程稳稳驻留前台。

### 第二步：验证探针响应、优雅退出与源码核对

在终端二执行：

```bash
curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:18083/readyz
curl -fsS http://127.0.0.1:18083/healthz
step check 02 "$LEARN"
```

预期观察：
- `/readyz` 返回状态码 **`200`**，`/healthz` 返回存活响应；
- 回到终端一按 **`Ctrl+C`**，应立刻看到 `foundry shutdown` 日志并在毫秒级正常退出（退出码 0），再次 `curl http://127.0.0.1:18083/readyz` 应报连接被拒绝（确认端口已彻底释放）；
- `step check 02 "$LEARN"` 输出全部文件匹配。

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| `curl http://127.0.0.1:18083/readyz` 连不上 | 环境变量名少写了一个下划线（注意是双下划线 `HELIX_LOCAL__LISTEN__HEALTH`） | 检查终端一 `echo $HELIX_LOCAL__LISTEN__HEALTH` |
| 按 `Ctrl+C` 后进程直接报 `context canceled` 退出码非 0 | `serve()` 末尾忘记过滤 `!errors.Is(err, context.Canceled)` | 检查 `eg.Wait()` 与每个 `eg.Go` 的错误过滤 |
| `step check 02` 报告文件差异 | 误在生产函数里留了额外调试代码或中文注释 | 运行 `step diff 02` 对照期望差异 |

**新的症状出现了**：现在 `cmd/foundry` 已经能稳稳启动、探活和优雅停机了，但它还是个“空壳”——既没有连上 MySQL，也没有对外暴露任何业务 API，管理员拿到 Acme 的 PostgreSQL 账号后根本没地方“测试连接”或“保存连接”。第 3 章，我们把第一条 REST 请求送进 `cmd/foundry`，打通 **PostgreSQL 多源发现、SSRF 拨号护栏与加密凭证落库**！

[上一章 · 全局地图](01-the-big-picture.md)

[下一章 · 多源数据接入与 PostgreSQL 连接器](03-connectors-and-sync.md)
