# 第 2 章：从 11 个文件起步，写通最小可运行骨架与 Worker 节拍器

**上一章留下的问题**：学习目录 `$LEARN` 还是空的。如果一上来就把整个 `backend/` 的 700 多个文件一次性铺出来，初学者根本不知道先看哪一个。我们反过来做——**第 2 章只引入 10 个最底层的配套文件**（`go.mod`、结构化日志 `pkg/log`、端点框架 `server/endpoint` 和后台任务基座 `server/tasks`），再亲手写通一个**可直接运行、带健康探针与优雅停机的最小单进程骨架**。

从第 3 章开始，每学一个子系统，再按 Go 包依赖图（DAG）只引入该章需要的包，直到第 11 章所有子系统齐备后，把本章这个最小 `main.go` 升级为真正的全功能生产入口 `cmd/foundry`。

```text
本章工作区全貌（总共只有 11 个文件！）：
LICENSE / NOTICE / compose.yaml
backend/go.mod / backend/go.sum
backend/pkg/log/log.go                 结构化 slog 日志构造与 Context 传递（配套）
backend/server/endpoint/*.go           gRPC + HTTP 端点与健康/指标框架（配套）
backend/server/tasks/worker.go       → Tick()  【手写】所有后台 Worker 共用的定时轮询循环
backend/cmd/foundry/main.go          → main()  【手写】最小可运行骨架（探针 + 节拍循环 + 优雅停机）
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 在仅有 11 个文件的极简工作区里，跑通后端最小可执行程序：启动结构化日志、`/healthz` 与 `/readyz` 探针、后台 `Tick` 循环以及 `SIGINT/SIGTERM` 优雅停机 |
| **要实现什么** | `tasks-Tick`（原项目真实函数）+ `backend/cmd/foundry/main.go`（最小可运行骨架，第 11 章总装时升级为完整生产入口） |
| **要调用什么** | `pkg/log.New`、`tasks.Worker`、`tasks.Tick`、`signal.NotifyContext`、`atomic.Bool` |
| **为什么这样做** | 先用极小代码面吃透“健康探针 + 后台节拍 Worker + 逆序优雅停机”这套全项目通用生命周期，后面每章按真实 Go 包依赖逐层叠加，任何时候目录都干净可读、每章都能直接 `go build ./...` |

## 2.1 准备本章工作区（仅 10 个配套文件）

在终端运行：

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 02 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 02
```

这次你看到的不再是铺天盖地的几百个文件，而是一屏就能看完的 **10 个配套文件** + **2 个要写的文件**：
- `edit backend/server/tasks/worker.go`（填回 `Tick` 函数）
- `edit backend/cmd/foundry/main.go`（新建最小可运行入口）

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

## 2.3 第二步：新建最小可运行入口 `backend/cmd/foundry/main.go`

接下来创建 `backend/cmd/foundry/main.go`，把刚写好的 `tasks.Tick`、`tasks.Worker`、`pkg/log` 和 `endpoint.Health` 串成一个**立刻就能 `go run` 跑起来的 Walking Skeleton**：

<!-- write: backend/cmd/foundry/main.go -->

```go
// Command foundry is the walking-skeleton entry point introduced in chapter 02.
// In chapter 11, once every subsystem and worker is ready, this file is
// upgraded to the full single-process Foundry binary.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc/health"

	"github.com/helixdb/helix-foundry/backend/pkg/log"
	"github.com/helixdb/helix-foundry/backend/server/tasks"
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

func main() {
	flags := flag.NewFlagSet("foundry", flag.ContinueOnError)
	healthListen := flags.String("health-listen", "127.0.0.1:8083", "address for /healthz, /readyz and /metrics")
	interval := flags.Duration("tick", 2*time.Second, "heartbeat worker tick interval")
	if err := flags.Parse(os.Args[1:]); err != nil {
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger := log.New("text", "info")
	ctx = log.Into(ctx, logger)
	p := &probes{grpc: health.NewServer()}

	var w tasks.Worker
	errCh := make(chan error, 1)
	go func() {
		errCh <- w.Run(ctx, "heartbeat", *healthListen, p, logger, func(runCtx context.Context) error {
			p.ready.Store(true)
			logger.Info("foundry walking skeleton ready", "health", *healthListen)
			tasks.Tick(runCtx, *interval, func(context.Context) {
				logger.Info("worker tick", "worker", "heartbeat")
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
	if err := w.Stop(shutdownCtx); err != nil {
		logger.Error("worker stop failed", "err", err)
		os.Exit(1)
	}
	logger.Info("foundry stopped cleanly")
}
```

**逐行看这个最小骨架埋下的 4 个生产设计伏笔（第 11 章会原样放大到整个系统）：**
1. **`flag.NewFlagSet("foundry", flag.ContinueOnError)`**：不污染全局 `flag.CommandLine`，参数错误显式退出码 `2`，业务错误退出码 `1`。
2. **`/healthz`（存活）与 `/readyz`（就绪）分离**：初始化完成前 `/readyz` 返回 `503 Service Unavailable`，就绪后把 `atomic.Bool` 置 `true` 才返回 `200`，并且监听在 `127.0.0.1:8083`（与对外业务端口隔离）。
3. **`signal.NotifyContext` 统一传播停机信号**：按下 `Ctrl+C`（`SIGINT`）或容器发 `SIGTERM` 时，`ctx` 被取消，驱动 `tasks.Tick` 立刻退出循环。
4. **`shutdownCtx` 必须从 `context.Background()` 派生**：此时外层 `ctx` 已经被取消，如果拿已取消的 `ctx` 去调 `w.Stop(...)`，HTTP 服务器和后台任务根本来不及优雅收尾！

### 走一遍：亲手跑起来并用 `curl` 探活

在 `$LEARN/backend` 里直接运行你刚写完的骨架：

```bash
cd "$LEARN/backend"
go run ./cmd/foundry -tick 1s
```

另开一个终端探测它：

```bash
curl -i http://127.0.0.1:8083/healthz
curl -i http://127.0.0.1:8083/readyz
```

然后在第一个终端按下 `Ctrl+C`，观察日志依次打印 `shutdown signal received` → `foundry stopped cleanly`，零报错退出！

## 2.4 本章验收

运行编译、单测和 `steps.py check`：

```bash
cd "$LEARN/backend"
go build ./...
go test ./server/... ./pkg/log/...
python3 "$UPSTREAM/guide/tools/steps.py" check 02 "$LEARN"
```

看到 `go build ./...` 零错误、`server/endpoint` 测试通过、`chapter 02: 11 files match`，第 2 章就验收通过！

> **为什么第 2 章只有 11 个文件？** 因为我们把 MySQL 状态机（`store`）、多源连接器（`connector`）、文档解析（`document`）、本体引擎（`ontologyagent`）与各后台 Worker 拆开，后面每一章只按 Go 包真实依赖引入本章需要的那一层；等到第 11 章所有子系统齐备时，再把今天这个 `cmd/foundry/main.go` 升级成真正装配 8 个 Worker + API + FoundryRead 的生产总装入口。

**新的症状出现了**：现在最小进程和 Worker 节拍器已经跑起来了，但还完全连不上任何外部业务数据——用户填入的数据库密码怎么防跨行复制？恶意内网地址怎么防 SSRF 和 DNS Rebinding？PostgreSQL 多表同步怎么保证跨表快照一致？每次同步怎么算出顺序无关的内容摘要与增量 Delta？第 3 章，我们引入数据接入层，把**凭证密封、SSRF 防护、PostgreSQL 快照与不可变快照差分**亲手写实！
