# 第 2 章：从 11 个文件起步，写通双端口可运行骨架与 Worker 节拍器

**上一章留下的问题**：学习目录 `$LEARN` 还是空的。如果一上来就把整个 `backend/` 的 700 多个文件一次性铺出来，初学者根本不知道先看哪一个。我们反过来做——**第 2 章只引入 10 个最底层的配套文件**（`go.mod`、结构化日志 `pkg/log`、端点框架 `server/endpoint` 和后台任务基座 `server/tasks`），亲手写出一个**双端口、可直接运行并持续演进的单进程骨架 `cmd/foundry`**。

从第 3 章到第 10 章，**每一章写完核心算法后，都会直接把新能力接入今天这个 `cmd/foundry` 服务**，然后完全脱离原仓库、直接在 `$LEARN` 中启动你自己的 `foundry` 用 `curl` 和本地 Docker 数据库/图库现场实测验收；直到第 11 章全部子系统齐备后，再把这份演进中的 `main.go` 升级为真正的生产总装 `cmd/foundry`。

```text
本章工作区全貌（总共只有 11 个文件！）：
LICENSE / NOTICE / compose.yaml
backend/go.mod / backend/go.sum
backend/pkg/log/log.go                 结构化 slog 日志构造与 Context 传递（配套）
backend/server/endpoint/*.go           gRPC + HTTP 端点与健康/指标框架（配套）
backend/server/tasks/worker.go       → Tick()  【手写】所有后台 Worker 共用的定时轮询循环
backend/cmd/foundry/main.go          → main()  【手写】双端口可运行骨架（:8083 探活 + :8081 业务总线 + 优雅停机）
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 在仅有 11 个文件的极简工作区里，跑通后端最小可执行服务：`:8083` 探活与指标、`:8081` 业务 HTTP 总线、启动即执行的后台 `Tick` 循环，以及 `SIGINT/SIGTERM` 逆序优雅停机 |
| **要实现什么** | `tasks-Tick`（原项目真实函数）+ `backend/cmd/foundry/main.go`（双端口可演进骨架，第 3～10 章逐章接入新模块，第 11 章升级为生产总装） |
| **要调用什么** | `pkg/log.New`、`tasks.Worker`、`tasks.Tick`、`signal.NotifyContext`、`atomic.Bool`、`http.NewServeMux` |
| **为什么这样做** | 先用极小代码面跑通真实服务主循环，后面每章的新模块都能立刻挂上 `:8081` 或后台 Worker 现场运行验证，而不是写一堆互不相连的孤立函数 |

## 2.1 准备本章工作区（仅 10 个配套文件）

在终端运行：

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 02 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 02
```

你看到的是一屏就能看完的 **10 个配套文件** + **2 个要写的文件**：
- `edit backend/server/tasks/worker.go`（填回 `Tick` 函数）
- `edit backend/cmd/foundry/main.go`（新建双端口可运行骨架）

## 2.2 第一步：手写所有后台 Worker 共用的节拍器 `tasks.Tick`

打开 `backend/server/tasks/worker.go`，先顺手浏览一遍同文件里的 `Worker.Run`、`Worker.Stop` 和 `Guarded`：
- `Worker.Run` 负责拉起可选的 `/healthz` + `/readyz` + `/metrics` HTTP 监听，并建立 `runCtx`/`done` 握手通道；
- `Worker.Stop` 取消 `runCtx` 并阻塞等待 `<-w.done`（带超时），保证正在执行的单次任务有机会收尾；
- `Guarded` 给每一次轮询套上 `recover()` 防崩溃、单次超时和 Prometheus 指标记录。

现在把 `worker.go` 里被挖空的 `Tick` 填回为真实生产实现：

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
- **进 `for` 循环之前先立即调用一次 `fn(ctx)`**：后台 Worker 刚启动时如果积压了任务（或刚从崩溃重启），绝不傻等第一个完整周期（比如 30 秒或 5 分钟），启动即干活！
- **`defer ticker.Stop()`**：防止退出时底层 timer 泄漏。
- **`select` 同时监听 `ctx.Done()` 与 `ticker.C`**：一旦收到停机信号，立刻返回并触发 `Worker.Run` 里的 `defer close(w.done)`，通知主进程可以安全退出。

## 2.3 第二步：新建双端口可演进骨架 `backend/cmd/foundry/main.go`

创建 `backend/cmd/foundry/main.go`。它同时启动两个隔离端口（与生产 `cmd/foundry` 完全一致的分工）：
- **`-health-listen`（默认 `127.0.0.1:8083`）**：由 `tasks.Worker` 托管 `/healthz`、`/readyz`、`/metrics`；
- **`-listen`（默认 `127.0.0.1:8081`）**：业务 HTTP 路由总线，本章先挂一个 `GET /v1/status` 暴露服务就绪状态与已执行的 `ticks` 次数；同时在文件里留出 4 处清晰锚点（`// +guide:imports`、`// +guide:flags`、`// +guide:routes`、`// +guide:handlers`），供第 3～10 章把每一章的新模块直接挂上来！

<!-- write: backend/cmd/foundry/main.go -->

```go
// Command foundry is the evolving single-process Foundry binary built chapter
// by chapter in chapters 02-10, and upgraded to the full production assembly
// in chapter 11 once every subsystem and worker is ready.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc/health"

	"github.com/helixdb/helix-foundry/backend/pkg/log"
	"github.com/helixdb/helix-foundry/backend/server/tasks"
	// +guide:imports
)

type probes struct {
	ready atomic.Bool
	grpc  *health.Server
}

func (p *probes) LivenessHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}
}

func (p *probes) ReadinessHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if !p.ready.Load() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	}
}

func (p *probes) GRPCServer() *health.Server { return p.grpc }

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func main() {
	flags := flag.NewFlagSet("foundry", flag.ContinueOnError)
	apiListen := flags.String("listen", "127.0.0.1:8081", "address for Foundry business HTTP API")
	healthListen := flags.String("health-listen", "127.0.0.1:8083", "address for /healthz, /readyz and /metrics")
	dataDir := flags.String("data-dir", "", "directory for local snapshots and working files (defaults to temp dir)")
	interval := flags.Duration("tick", 2*time.Second, "background worker tick interval")
	// +guide:flags
	if err := flags.Parse(os.Args[1:]); err != nil {
		os.Exit(2)
	}

	if *dataDir == "" {
		dir, err := os.MkdirTemp("", "foundry-data-*")
		if err != nil {
			fmt.Fprintln(os.Stderr, "data-dir:", err)
			os.Exit(1)
		}
		defer func() { _ = os.RemoveAll(dir) }()
		*dataDir = dir
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger := log.New("text", "info")
	ctx = log.Into(ctx, logger)
	p := &probes{grpc: health.NewServer()}

	var ticks atomic.Int64
	onTick := func(context.Context) {
		n := ticks.Add(1)
		logger.Info("worker tick", "worker", "heartbeat", "count", n)
	}

	apiMux := http.NewServeMux()
	apiMux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":   "ready",
			"ticks":    ticks.Load(),
			"data_dir": *dataDir,
		})
	})
	// +guide:routes

	apiLn, err := net.Listen("tcp", *apiListen)
	if err != nil {
		fmt.Fprintf(os.Stderr, "api listen %s: %v\n", *apiListen, err)
		os.Exit(1)
	}
	apiSrv := &http.Server{Handler: apiMux, ReadHeaderTimeout: 10 * time.Second}

	var w tasks.Worker
	errCh := make(chan error, 2)
	go func() {
		if err := apiSrv.Serve(apiLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("api http: %w", err)
		}
	}()
	go func() {
		errCh <- w.Run(ctx, "foundry-worker", *healthListen, p, logger, func(runCtx context.Context) error {
			p.ready.Store(true)
			logger.Info("foundry ready", "api", *apiListen, "health", *healthListen, "data_dir", *dataDir)
			tasks.Tick(runCtx, *interval, func(tickCtx context.Context) {
				onTick(tickCtx)
			})
			return nil
		})
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		if err != nil {
			fmt.Fprintln(os.Stderr, "fatal:", err)
			os.Exit(1)
		}
		return
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Reverse order: stop background worker first, then business API listener.
	if err := w.Stop(shutdownCtx); err != nil {
		logger.Error("worker stop failed", "err", err)
		os.Exit(1)
	}
	if err := apiSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("api shutdown failed", "err", err)
		os.Exit(1)
	}
	logger.Info("foundry stopped cleanly")
}

// +guide:handlers
```

**逐行看这个双端口骨架埋下的 4 个生产设计伏笔：**
1. **业务端口（`:8081`）与健康端口（`:8083`）物理隔离**：`/healthz`、`/readyz`、`/metrics` 永远不暴露在对外业务端口上。
2. **`/healthz` 与 `/readyz` 分离**：就绪前 `/readyz` 返回 `503 Service Unavailable`，所有组件拉起后才把 `p.ready` 置 `true` 返回 `200`。
3. **逆序停机**：收到 `SIGINT`/`SIGTERM` 时，用派生自 `context.Background()` 的 `shutdownCtx` **先停后台 Worker（`w.Stop`），再关对外 HTTP（`apiSrv.Shutdown`）**。
4. **演进锚点**：`onTick`、`apiMux` 和 4 处 `// +guide:*` 锚点让后面每一章都能把新写的子系统无缝接进这个进程里。

## 2.4 本章验收（脱离原项目，在 `$LEARN` 中独立实跑）

### 第一步：启动你自己写的 `foundry` 并实测探活、首轮零延迟 Tick 与优雅停机

在 `$LEARN/backend` 编译并运行（完全不依赖 `$UPSTREAM`）：

```bash
cd "$LEARN/backend"
go build -o /tmp/foundry ./cmd/foundry
/tmp/foundry -tick 10s
```

注意观察终端第一行输出：**尽管 `-tick 10s`，启动第 0 毫秒立刻就打印了 `worker tick count=1`**（证明 `tasks.Tick` 在进 ticker 前立即执行了首轮任务，不白等 10 秒！）。

另开一个终端用 `curl` 实测双端口：

```bash
curl -i http://127.0.0.1:8083/healthz
curl -i http://127.0.0.1:8083/readyz
curl -s http://127.0.0.1:8083/metrics | head -n 5
curl -s http://127.0.0.1:8081/v1/status
```

**预期输出：**
- `/healthz` 返回 `200 OK` + `ok`
- `/readyz` 返回 `200 OK` + `ready`
- `/metrics` 输出 Prometheus 文本指标
- `/v1/status` 返回 `{"data_dir":"...","status":"ready","ticks":1}`

回到第一个终端按 `Ctrl+C`（发送 `SIGINT`），观察依次打印 `shutdown signal received` → `foundry stopped cleanly`，退出码为 `0`（`echo $?` 输出 `0`）。

**如果结果不对：**
| 现象 | 最可能的原因 |
| --- | --- |
| 启动后等了 10 秒才打印第一条 `worker tick` | `tasks.Tick` 忘了在 `for` 循环之前先调用一次 `fn(ctx)` |
| `Ctrl+C` 后进程卡死或超时报错 | `shutdownCtx` 错用了已取消的 `ctx`，应派生自 `context.Background()` |

### 第二步：单测与代码基准核对

```bash
cd "$LEARN/backend"
go build ./...
go test -v ./server/... ./pkg/log/...
python3 "$UPSTREAM/guide/tools/steps.py" check 02 "$LEARN"
```

看到 `chapter 02: 11 files match`，第 2 章验收通过！

**新的症状出现了**：现在你自己的 `cmd/foundry` 双端口骨架已经跑起来了，但 `:8081` 上只有 `/v1/status`，完全接不了外部数据库——密码怎么加密防跨行复制？恶意内网地址怎么防 SSRF？PostgreSQL 多表同步怎么保证跨表一致快照？数据变了怎么算出顺序无关摘要和精准增量 Delta？第 3 章，我们写出连接器与快照核心逻辑，并**直接挂到今天这个 `cmd/foundry` 的 `:8081` 端口上**，连上真实本地 Docker PostgreSQL 现场实测！
