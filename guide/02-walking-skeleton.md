# 第 2 章：启动入口、配置与可运行骨架

从空目录出发，先让以后一直使用的 `foundry -config` 可以启动、报告就绪并正常退出。这个进程以后要接数据库、服务和 worker；今天先确定它们将由谁启动和停止。

在同一个学习目录执行 `step support 02 "$LEARN"`，用 `step files 02` 查看编辑位置。

## 2.1 从命令参数走进配置

程序有两个入口。`init-secrets` 写出安装密钥后结束，常规启动读取 YAML 并调用 `run`。按这个顺序在 `cmd/foundry/main.go` 写 `main`；遇到 `load(*path)` 时，才打开同目录的 `config.go`。`load` 先取默认值，再读文件，最后叠加 `HELIX_` 环境变量。给 `local.listen.health` 指定不同的环境值，就能亲眼看见哪一层生效。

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

本章的 `Config` 只取日志和健康监听地址。`koanf` 将 `HELIX_LOCAL__LISTEN__HEALTH` 拆成三个键，读者可以在学习目录直接打开 `backend/cmd/foundry/config.go` 看这个最小版本。外部系统的配置会随使用者进入进程。

## 2.2 从 `run` 到可停止的监听器

先建立能接收 SIGINT、SIGTERM 的上下文，再打开监听器。这里给 `newProbes` 的检查函数立即返回；到下一章，真正需要检查的资源是 MySQL 连接池。`serve` 的最后一个参数是组件列表，本章传空，下一章放第一个业务服务。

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

再写 `serve`。先注册 `/healthz`、`/readyz` 和 `/metrics`，让各组件共享退出上下文。每个组件在自己的 goroutine 执行 `Start`，停机时逆序调用 `Stop`。以后业务 API 放在列表头，因而在 worker 之后停止。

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

## 2.3 从自己的工程验收

```bash
export HELIX_LOCAL__LISTEN__HEALTH=127.0.0.1:18083
go -C "$LEARN/backend" build -o "$LAB/foundry" ./cmd/foundry
"$LAB/foundry" -config "$LEARN/backend/cmd/foundry/foundry.yaml"
```

另一终端运行下列命令。`/readyz` 只返回状态码，HTTP 200 表示就绪。回到第一终端按 Ctrl+C，等待命令退出，再检查相同端口已关闭。

```bash
curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:18083/readyz
curl -fsS http://127.0.0.1:18083/healthz
step check 02 "$LEARN"
```

现在进程可以承载业务，但它还没有接收连接器请求的服务。下一步把第一条 REST 请求送进它。

[上一章 · 全局地图](01-the-big-picture.md)

[下一章 · 多源数据接入与 PostgreSQL 连接器](03-connectors-and-sync.md)
