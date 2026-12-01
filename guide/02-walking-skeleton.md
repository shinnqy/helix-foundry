# 第 2 章：从入口写起，打通单机启动与 MySQL 租约队列底座

**上一章留下的问题**：学习目录 `$LEARN` 还是空的。一个同时要对外提供 gRPC/REST/MCP/HTTP Ask 接口、又要在后台跑 10 个异步 Worker 的企业级后端，进程入口怎么写？数据库怎么安全打开？多实例并发认领任务怎么做到不重跑、不死锁、不丢任务？停机时怎么保证正在执行的同步和加载不被粗暴腰斩？

**本章的做法**：先用 `steps.py support 02 "$LEARN"` 把后端同包编译框架铺好（此时第 2～11 章的 60 个核心函数全部被挖空成 `panic("implement ...")` 桩，但整个 `backend/` 已经能直接 `go build ./...` 编译通过！），然后由外往里亲手填回最外层的 **6 个核心入口与调度函数**。

```text
你在这里（第 2 章要填回的 6 个函数）：
backend/cmd/foundry/main.go        → main()            CLI 分发：init-secrets vs 启动服务
backend/cmd/foundry/run.go         → run()             迁移、建默认工作区/桶、探测 AI、装配前端与 Worker
                                   → openDB()          MySQL 连接池与三项关键驱动开关
                                   → serve()           errgroup 并发启动、就绪探针、逆序优雅停机
backend/store/store.go             → claimLease[T]()   MySQL FOR UPDATE SKIP LOCKED 泛型租约认领引擎
backend/server/tasks/worker.go     → Tick()            所有后台 Worker 共用的定时轮询循环
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 打通单机二进制启动全流程，以及全部后台 Worker 共享的 MySQL 租约任务调度底座 |
| **要实现什么** | `foundry-main`、`foundry-run`、`foundry-openDB`、`foundry-serve`、`store-claimLease`、`tasks-Tick`（6 个生产函数） |
| **要调用什么** | `flag.NewFlagSet`、`signal.NotifyContext`、`gomysql.ParseDSN`（`ClientFoundRows`）、`errgroup.WithContext`、`FOR UPDATE SKIP LOCKED`、`time.NewTicker` |
| **为什么这样做** | 不引入 Kafka/RabbitMQ 也能靠 MySQL 8 的 `active_key` + `FOR UPDATE SKIP LOCKED` + 租约续约实现极度稳健的分布式队列；把入口和底座一次写实，后面 9 章都在这个骨架里逐块填血肉 |

## 2.1 准备本章工作区

在终端运行：

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 02 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 02 | grep "^edit"
```

你会看到本章要编辑的 4 个 Go 文件：
- `backend/cmd/foundry/main.go`
- `backend/cmd/foundry/run.go`
- `backend/server/tasks/worker.go`
- `backend/store/store.go`

## 2.2 第一层：命令行双模式入口（`cmd/foundry/main.go`）

`foundry` 单机二进制承担两个职责：
1. 容器编排首步执行的离线命令 `foundry init-secrets`（无网络、原子一次性写出 `site-token`/`s3-secret`/`mysql-password`/`connector-key`，绝不覆盖已有密钥）；
2. 默认主模式 `foundry --config foundry.yaml`，加载分层配置并启动整个服务。

把 `backend/cmd/foundry/main.go` 里的 `main` 替换为：

<!-- implement: foundry-main -->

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

**逐行看 `main()`：**
- 用 `flag.NewFlagSet("foundry", flag.ContinueOnError)` 而不是全局 `flag.CommandLine`：避免第三方包往全局 flag 里偷偷注册奇怪参数，且解析出错显式以退出码 `2`（Unix 参数错误惯例）退出，业务错误以 `1` 退出。
- `init-secrets` 故意在 `load(*path)` **之前**拦截执行：因为 `init-secrets` 运行在 `network_mode: none` 的初始化容器里，此时既没有配置文件也没有 MySQL 密码，必须完全离线运行。

## 2.3 第二层：主启动编排 `run`、`openDB` 与逆序停机 `serve`

现在打开 `backend/cmd/foundry/run.go`，先看 `run` 如何按严格依赖顺序完成“连库 → 迁移 → 初始化种子 → 建桶 → 探测 AI → 装配前端与 Worker → 监听健康端口 → 托管运行”：

<!-- implement: foundry-run -->

```go
func run(parent context.Context, cfg *Config) error {
	ctx, stop := signal.NotifyContext(parent, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	logger := log.New(cfg.Log.Format, cfg.Log.Level)
	// Code that logs with no logger of its own, such as each call's
	// grpc.unary line, logs in the same format and level.
	slog.SetDefault(logger)
	ctx = log.Into(ctx, logger)
	fcfg := cfg.foundry()

	db, err := openDB(ctx, cfg.DB.DSN)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	logger.Info("running db migrations")
	if err := local.Migrate(ctx, db); err != nil {
		return err
	}
	dir := directory.NewStore(db)
	if err := dir.SeedOwner(ctx); err != nil {
		return err
	}
	directorySvc := directory.NewService(dir, cfg.Local.HelixURL, helixgateway.NewHTTPClient(directory.QueryTimeout))
	switch seeded, err := directorySvc.SeedWorkspace(ctx); {
	case err != nil:
		return err
	case seeded != nil:
		logger.Info("created the owner's first workspace", "workspace", seeded.GetId(), "name", seeded.GetDisplayName())
	}
	awsCfg := local.AWSConfig(cfg.AWS.Region, cfg.Local.S3)
	if err := local.CreateBucket(ctx, s3.NewFromConfig(awsCfg), fcfg.Foundry.Sync.DataBucket); err != nil {
		return err
	}
	detector, err := newDetector(fcfg, logger, os.Getenv)
	if err != nil {
		return err
	}
	if detector != nil {
		detector.Detect(ctx)
	}

	st := store.NewMySQL(db, local.Workspaces{})
	probes := newProbes(db.PingContext, logger)
	f, err := newFront(ctx, cfg, logger, probes, directorySvc, dir, st, awsCfg, detector)
	if err != nil {
		return err
	}
	dbs := local.Databases{Directory: dir, HelixURL: cfg.Local.HelixURL}
	parts, err := buildWorkers(fcfg, logger, probes, st, awsCfg, dbs, f.sessions)
	if err != nil {
		_ = f.Stop(ctx)
		return err
	}
	healthLn, err := net.Listen("tcp", cfg.Local.Listen.Health)
	if err != nil {
		_ = f.Stop(ctx)
		return fmt.Errorf("health listen %s: %w", cfg.Local.Listen.Health, err)
	}
	return serve(ctx, logger, probes, healthLn, append([]component{f}, parts...))
}
```

**逐行看 `run()`：**
- **`local.Migrate` 顺序**：先执行单机目录的迁移（`local/directory/migrations`），再执行 Foundry 业务表迁移（`store/migrations`），这样托管版和单机版共用一套 `store/`，不会互相打架。
- **`SeedOwner` 与 `SeedWorkspace`**：首次启动自动创建本地唯一 Owner 和默认工作区（`My workspace`），实现零配置开箱即用。
- **`append([]component{f}, parts...)`**：故意把对外前端 `f` 放在切片**索引 0**，后面依次是 `foundry-read` 和各个 Worker——紧接着在 `serve()` 里逆序关闭时，Worker 就会先停、前端最后停！
- **失败清理**：`buildWorkers` 或 `net.Listen` 失败时主动 `_ = f.Stop(ctx)`，防止前面已经建好的前端监听器和内部 `bufconn` 泄漏。

紧接着实现 `openDB`（依然在 `backend/cmd/foundry/run.go`）：

<!-- implement: foundry-openDB -->

```go
func openDB(ctx context.Context, dsn string) (*sql.DB, error) {
	mc, err := gomysql.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse db.dsn: %w", err)
	}
	// Times scan as time.Time; parameters are interpolated, so statements
	// run on the text protocol; and an UPDATE reports the rows it matched,
	// so a guarded write that changes nothing is not taken for a missing
	// row.
	mc.ParseTime, mc.InterpolateParams, mc.ClientFoundRows = true, true, true
	connector, err := gomysql.NewConnector(mc)
	if err != nil {
		return nil, fmt.Errorf("configure mysql: %w", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)
	// The database may still be starting: wait for it a while.
	for attempt := 1; ; attempt++ {
		pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err = db.PingContext(pingCtx)
		cancel()
		if err == nil || attempt == 30 || ctx.Err() != nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	return db, nil
}
```

**逐行看 `openDB()`（避开一个极隐蔽的 MySQL 大坑）：**
- **`mc.ClientFoundRows = true`**：默认情况下，MySQL 对 `UPDATE ... SET lease_until=? WHERE id=? AND lease_owner=?` 返回的是**值发生变化的行数**！如果续约在同一毫秒内重复执行，`lease_until` 值没变，MySQL 返回 `RowsAffected() == 0`——你的 Worker 就会误以为租约被抢走而把正常任务自杀掉！打开 `ClientFoundRows` 后，只要 `WHERE` 命中了该行，返回值就一定是 `1`。
- **启动等待循环（最多 30 次 × 1 秒）**：容器编排里 MySQL 刚拉起时可能还差几秒才就绪，每次 `PingContext` 单独套 `10s` 超时，避免单次半开连接把启动永远卡死。

再实现 `serve`（`backend/cmd/foundry/run.go`）：

<!-- implement: foundry-serve -->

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

**逐行看 `serve()`：**
- **健康/指标监听独立隔离**：`/healthz`、`/readyz`、`/metrics` 挂在独立的 `healthLn`（`127.0.0.1:8083`），绝不暴露在面向外部 Agent 的 `8081` 端口上。
- **`shutdownCtx` 必须派生自 `context.Background()`**：此时 `egCtx` 已经被信号取消，若拿它去停 Worker，Worker 优雅把任务退回队列的 SQL 会瞬间被 cancel。
- **`for i := len(parts) - 1; i >= 0; i--` 逆序关闭**：先把所有后台 Worker 停干净（让在途同步/加载优雅退回队列），再停 `foundry-read`，最后停 `parts[0]` 前端！

## 2.4 第三层：全项目共享的 MySQL 租约认领引擎（`store/store.go`）

无论是连接器同步（`connector_syncs`）、文档读取（`foundry_document_reads`）、本体生成（`foundry_ontology_generations`）、图谱加载（`foundry_load_jobs`）还是问答（`foundry_questions`），全都复用 `backend/store/store.go` 里这一个 39 行的泛型函数 **`claimLease[T]`**！

同时记住配合它的表设计绝招：队列里有一个可空列 **`active_key TINYINT`**（活跃时 `1`，终态置 `NULL`），配合 `UNIQUE (resource_id, active_key)`——因为 SQL 里 `NULL != NULL`，MySQL 在数据库原子层面保证**同一资源同一时刻至多 1 条活跃任务**，而历史已完成任务可以有无限条！

把 `backend/store/store.go` 里的 `claimLease` 替换为：

<!-- implement: store-claimLease -->

```go
func claimLease[T any](ctx context.Context, root *sql.DB, what, table, workerID string, lease time.Duration,
	pick func(*sql.Tx) (T, string, error), claimed func(tx *sql.Tx, row T, now, leaseUntil time.Time) error) (_ T, err error) {
	var none T
	if root == nil {
		return none, fmt.Errorf("%s claim requires a root database connection", what)
	}
	tx, err := root.BeginTx(ctx, nil)
	if err != nil {
		return none, fmt.Errorf("begin %s claim: %w", what, err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	row, id, err := pick(tx)
	if err == ErrNotFound {
		_ = tx.Rollback()
		return none, nil
	}
	if err != nil {
		return none, fmt.Errorf("select %s claim: %w", what, err)
	}
	now := time.Now().UTC()
	leaseUntil := now.Add(lease)
	if _, err = tx.ExecContext(ctx, `
UPDATE `+table+`
SET status='running', attempts=attempts+1, lease_owner=?, lease_until=?, started_at=COALESCE(started_at, NOW(6))
WHERE id=?`, workerID, leaseUntil, id); err != nil {
		return none, fmt.Errorf("claim %s: %w", what, err)
	}
	if err = claimed(tx, row, now, leaseUntil); err != nil {
		return none, err
	}
	if err = tx.Commit(); err != nil {
		return none, fmt.Errorf("commit %s claim: %w", what, err)
	}
	return row, nil
}
```

**逐行看 `claimLease`：**
- **`pick(tx)` 使用 `FOR UPDATE SKIP LOCKED`**：多台机器上的 Worker 并发抢任务时，已被别的事务锁住的候选行直接跳过，零等待、绝不双跑；队列为空时返回 `ErrNotFound`，`claimLease` 安静回滚并返回 `(zero, nil)`。
- **`attempts = attempts + 1` 写在认领时而不是失败时**：防“有毒任务崩溃循环（Crash Loop）”！如果某份损坏文件每次跑到一半都把 Worker OOM 杀掉，根本来不及写失败日志；认领时递增 `attempts`，下次认领看到 `attempts > MaxAttempts` 就能直接识别出连续崩溃并永久标失败！
- **`COALESCE(started_at, NOW(6))`**：只在首次开始时记下时间，重试后保留最早开始时刻，方便精准统计 Wall Time。
- **`claimed` 回调在同一个事务内执行**：允许调用方在释放行锁前顺手补充读关联数据，并把内存里的 `row.LeaseOwner`/`row.LeaseUntil` 与刚写入的值同步。

## 2.5 第四层：Worker 通用节拍器（`server/tasks/worker.go`）

最后补上所有 Worker 共用的轮询循环 `Tick`（`backend/server/tasks/worker.go`）：

<!-- implement: tasks-Tick -->

```go
func Tick(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	fn(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fn(ctx)
		}
	}
}
```

**逐行看 `Tick`：**
- 进循环前先**立即执行一次 `fn(ctx)`**：进程刚启动时不白等一个完整 `interval`（比如 30 秒或 5 分钟），立刻开始消费积压任务。

### 走一遍：两台 Worker 同时抢一条同步任务

1. 用户点击同步 Acme Postgres，`INSERT INTO connector_syncs (..., status='queued', active_key=1)` 成功。若此时用户手快再点一次，唯一索引 `(connector_id, active_key)` 直接拒掉第二次插入。
2. Worker A 和 Worker B 的 `Tick` 在同一毫秒触发 `ClaimConnectorSync` → `claimLease`：
   - Worker A 的 `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1` 锁住了这条记录，改写 `status='running', attempts=1, lease_owner='worker-A', lease_until=now+5m` 并提交；
   - Worker B 执行同一条 SQL，因为该行已被 A 锁住，`SKIP LOCKED` 直接跳过它返回 `sql.ErrNoRows` → `ErrNotFound` → 返回 `(nil, nil)`，零阻塞！
3. 如果 Worker A 跑到一半断电，`5m` 后 `lease_until < NOW(6)`，Worker B 立刻自动接管，此时 `attempts` 变为 `2`！

## 2.6 本章验收

把上述 6 个函数写入 `$LEARN` 对应位置后，运行编译、单测和 `steps.py check`：

```bash
cd "$LEARN/backend"
go build ./...
go test ./server/tasks/... ./cmd/foundry -run 'TestRun|TestConfig|TestSecrets'
python3 "$UPSTREAM/guide/tools/steps.py" check 02 "$LEARN"
```

看到 `go build ./...` 零错误、测试通过、`chapter 02: ... files match`，第 2 章就验收通过！

**新的症状出现了**：现在入口、数据库和租约调度底座已经完全跑通，但 `secretbox`、`guard`、PostgreSQL 快照、`snapshot` 差分和 `syncer.readMode` 还是挖空的 `panic` 桩——连接器还接不了真实多源数据。第 3 章，我们把整条**多源数据接入、安全防线与增量同步流水线**彻底填实！
