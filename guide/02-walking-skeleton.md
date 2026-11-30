# 第 2 章：从入口写起，先让骨架跑通

**上一章留下的问题**：目录里只有 `go.mod` 和 `docker-compose.yaml`。一个同时要对外提供 API、又要在后台跑多个异步 Worker 的系统，入口怎么写？任务怎么排队、认领、防并发冲突、防 Worker 崩溃卡死？

**本章的做法**：跳过复杂业务细节，先写进程入口 `cmd/foundry`、核心数据库表与**通用租约队列 `claimLease`**，再挂上**假连接器**和**假 Ontology Agent**，让“新建数据源 → 触发同步 → 生成本体 → 加载图谱 → 提出问题”整条链路先跑通。

```text
你在这里：
cmd/foundry/main.go → run.go (DB 迁移 + API + Workers)
                         ├─ HTTP API：创建 Connector / Ontology / Load / Question
                         ├─ store.claimLease (MySQL FOR UPDATE SKIP LOCKED 租约引擎)
                         ├─ SyncWorker     → 假 Connector（先写死 2 张 Acme 表）
                         ├─ OntologyWorker → 假 Agent（先返回固定 ontology.toml）
                         ├─ GraphWorker    → 假 Agent（先打印加载日志）
                         └─ AskWorker      → 假 Agent（先返回固定带引用回答）
```

## 本章任务卡

| | |
|---|---|
| **要解决什么** | 搭建可扩展的控制面骨架，解决多 Worker 并发争抢、单资源防重入、崩溃恢复与优雅停机 |
| **要实现什么** | `cmd/foundry/{main,run}.go`、核心表 DDL、`store.claimLease[T]`、通用 `tasks.Worker` 循环、4 个骨架 Worker 与最小 HTTP API |
| **要调用什么** | `database/sql` + `go-sql-driver/mysql`、`FOR UPDATE SKIP LOCKED`、`signal.NotifyContext`、`errgroup`、`context.WithoutCancel` |
| **为什么这样做** | Helix Foundry 的 7 个后台 Worker 全部共享同一套“MySQL 队列 + `active_key` 唯一约束 + 租约续约”模式。第 2 章把底座定死，后面 9 章只需往里填真实的业务逻辑，调度骨架几乎不用改 |

## 2.1 先想清楚：为什么必须用 MySQL 做任务队列，而不是直接 `go func()`？

初学者写异步任务常写成在 HTTP Handler 里 `go syncData()`。这在生产环境会立刻踩三个坑：

1. **进程重启任务丢失**：容器滚动升级时，内存里的 goroutine 瞬间蒸发。
2. **同一个数据源被同时同步两次**：用户连点两次“同步”，或者定时调度刚好撞上手动点击，两个任务同时写同一张表的快照和游标，直接把状态写乱。
3. **Worker 突然 OOM 崩溃**：任务状态永远卡在 `running`，再也没人管。

本项目用极简、不引入额外消息中间件（无需 Kafka/RabbitMQ）的办法一次性解决这三个问题——**全部靠 MySQL 8 的两个特性**：

1. **可空 `active_key TINYINT` + 唯一索引**：任务处于 `queued` 或 `running` 时 `active_key = 1`；一旦变成 `succeeded` 或 `failed`，把 `active_key = NULL`。因为 SQL 中 `NULL != NULL`，`UNIQUE (connector_id, active_key)` 就能**在数据库原子层面保证：同一个连接器同一时刻最多只有 1 个活着的同步任务**，同时历史完成的任务可以有无限条！
2. **`FOR UPDATE SKIP LOCKED` + `lease_until` 租约**：Worker 认领任务时只挑 `queued` 到期的，或者 `running` 但 `lease_until < NOW(6)`（说明上一个 Worker 挂了）的行。多实例并发认领时，被别人锁住的行会被直接跳过，绝不阻塞、绝不双跑。

## 2.2 第一层：进程入口与组件生命周期

参考本项目的 `backend/cmd/foundry/main.go` 和 `run.go`，我们先把所有运行期部件抽象成统一的 `component` 接口：不管是 HTTP API 还是后台 Worker，都遵循 `Start` / `Stop`。

安装基础依赖：

```bash
go get github.com/go-sql-driver/mysql golang.org/x/sync/errgroup github.com/oklog/ulid/v2
```

文件：`cmd/foundry/main.go`

<!-- file: cmd/foundry/main.go -->

```go
package main

import (
	"context"
	"fmt"
	"os"
)

func main() {
	dsn := envOr("FOUNDRY_DB_DSN", "foundry:foundry@tcp(127.0.0.1:3306)/foundry")
	listen := envOr("FOUNDRY_LISTEN", "127.0.0.1:8081")
	if err := run(context.Background(), dsn, listen); err != nil {
		fmt.Fprintf(os.Stderr, "foundry: %v\n", err)
		os.Exit(1)
	}
}

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
```

现在写 `cmd/foundry/run.go`，特别注意两点在本项目源码里极其关键的细节：**`ClientFoundRows = true`** 和 **逆序关闭组件**。

文件：`cmd/foundry/run.go`

<!-- file: cmd/foundry/run.go -->

```go
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	gomysql "github.com/go-sql-driver/mysql"
	"golang.org/x/sync/errgroup"

	"example.com/my-foundry/store"
	"example.com/my-foundry/workers"
)

const shutdownGrace = 30 * time.Second

// component 是进程里所有常驻部件的统一契约（API 前端与每个后台 Worker）。
type component interface {
	Name() string
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

func run(parent context.Context, dsn, listen string) error {
	ctx, stop := signal.NotifyContext(parent, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	db, err := openDB(ctx, dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	st := store.NewMySQL(db)
	if err := st.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	// parts[0] 是对外 HTTP API，后面依次是各后台 Worker。
	parts := []component{
		newFront(listen, st, logger),
		workers.NewSyncWorker(st, logger),
		workers.NewOntologyWorker(st, logger),
		workers.NewGraphWorker(st, logger),
		workers.NewAskWorker(st, logger),
	}
	return serve(ctx, logger, parts)
}

func openDB(ctx context.Context, dsn string) (*sql.DB, error) {
	mc, err := gomysql.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	// 三项关键参数，照搬 backend/cmd/foundry/run.go:191：
	// 1. ParseTime: DATETIME 自动扫描为 time.Time
	// 2. InterpolateParams: 走文本协议，减少一次 prepare 往返
	// 3. ClientFoundRows: UPDATE 返回“匹配行数”而非“值变化行数”！
	mc.ParseTime = true
	mc.InterpolateParams = true
	mc.ClientFoundRows = true
	mc.MultiStatements = true

	conn, err := gomysql.NewConnector(mc)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(conn)
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)

	for attempt := 1; attempt <= 30; attempt++ {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err = db.PingContext(pingCtx)
		cancel()
		if err == nil || ctx.Err() != nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	return db, nil
}

func serve(ctx context.Context, logger *slog.Logger, parts []component) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	g, gCtx := errgroup.WithContext(runCtx)
	for _, p := range parts {
		g.Go(func() error {
			logger.Info("starting component", "name", p.Name())
			if err := p.Start(gCtx); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, http.ErrServerClosed) {
				return fmt.Errorf("%s: %w", p.Name(), err)
			}
			return nil
		})
	}

	// 等到外部信号或任一组件异常退出，然后逆序停机：先停 Worker，最后停前端 API。
	<-gCtx.Done()
	logger.Info("shutting down components")
	stopCtx, stopCancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer stopCancel()
	for _, p := range slices.Backward(parts) {
		if err := p.Stop(stopCtx); err != nil {
			logger.Warn("stop component failed", "name", p.Name(), "err", err)
		}
	}
	return g.Wait()
}
```

**逐行看 `run.go`：**
- **`mc.ClientFoundRows = true`（极其容易忽略的大坑）**：默认情况下，MySQL 执行 `UPDATE connector_syncs SET lease_until = ? WHERE id = ? AND lease_owner = ?` 时，如果新的 `lease_until` 凑巧和旧值在同一毫秒，MySQL 返回 `RowsAffected() == 0`！如果你靠 `RowsAffected() == 0` 判断“租约被别人抢走了”，就会误杀正常任务。开启 `ClientFoundRows` 后，只要 `WHERE` 匹配到行，`RowsAffected()` 就一定是 `1`。
- **`slices.Backward(parts)` 逆序停机**：先把所有 Worker 停下来（让它们把正在跑的同步/加载优雅退回队列或收尾），最后再停 HTTP 前端；在真实项目中，`foundry-read` 服务也在前排，保证 Worker 在收尾期间仍能调用内部服务。
- **`stopCtx` 派生自 `context.Background()`**：此时外部 `ctx` 已经被 `SIGINT` 取消了，如果拿它去调 `Stop(ctx)`，里面的收尾 SQL 会在 0 毫秒内直接报 `context canceled`！

## 2.3 第二层：数据库表与泛型租约队列 `claimLease`

先建 5 张最小骨架表，它们和本项目 `backend/store/migrations/` 里的核心表一一对应：
- `connectors` & `connector_syncs`（多源接入与同步队列）
- `ontologies` & `ontology_generations` & `ontology_versions`（本体建模队列与不可变版本）
- `foundry_loads` & `foundry_load_jobs`（知识图谱加载实例与串行写队列）
- `foundry_questions`（业务提问队列）

文件：`store/schema.go`

<!-- file: store/schema.go -->

```go
package store

const initialSchema = `
CREATE TABLE IF NOT EXISTS connectors (
	id            CHAR(26) PRIMARY KEY,
	kind          VARCHAR(32) NOT NULL,
	name          VARCHAR(128) NOT NULL,
	config        JSON NOT NULL,
	change_cursor JSON NULL,
	created_at    DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
);

CREATE TABLE IF NOT EXISTS connector_syncs (
	id              CHAR(26) PRIMARY KEY,
	connector_id    CHAR(26) NOT NULL,
	status          ENUM('queued','running','succeeded','failed') NOT NULL DEFAULT 'queued',
	active_key      TINYINT NULL,
	attempts        INT NOT NULL DEFAULT 0,
	next_attempt_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
	lease_owner     VARCHAR(128) NULL,
	lease_until     DATETIME(6) NULL,
	started_at      DATETIME(6) NULL,
	finished_at     DATETIME(6) NULL,
	rows_synced     BIGINT NOT NULL DEFAULT 0,
	error           TEXT NULL,
	created_at      DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
	UNIQUE KEY connector_syncs_one_active (connector_id, active_key),
	KEY connector_syncs_claim_idx (status, next_attempt_at, lease_until)
);

CREATE TABLE IF NOT EXISTS ontologies (
	id                 CHAR(26) PRIMARY KEY,
	name               VARCHAR(128) NOT NULL,
	current_version_id CHAR(26) NULL,
	current_load_id    CHAR(26) NULL,
	created_at         DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
);

CREATE TABLE IF NOT EXISTS ontology_generations (
	id              CHAR(26) PRIMARY KEY,
	ontology_id     CHAR(26) NOT NULL,
	goal            TEXT NOT NULL,
	status          ENUM('queued','running','needs_input','succeeded','failed') NOT NULL DEFAULT 'queued',
	active_key      TINYINT NULL,
	attempts        INT NOT NULL DEFAULT 0,
	next_attempt_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
	lease_owner     VARCHAR(128) NULL,
	lease_until     DATETIME(6) NULL,
	started_at      DATETIME(6) NULL,
	finished_at     DATETIME(6) NULL,
	result_version_id CHAR(26) NULL,
	error           TEXT NULL,
	created_at      DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
	UNIQUE KEY ontology_gen_one_active (ontology_id, active_key)
);

CREATE TABLE IF NOT EXISTS ontology_versions (
	id            CHAR(26) PRIMARY KEY,
	ontology_id   CHAR(26) NOT NULL,
	version       INT NOT NULL,
	format        VARCHAR(32) NOT NULL,
	ontology_toml MEDIUMTEXT NOT NULL,
	mappings_toml MEDIUMTEXT NOT NULL,
	created_at    DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
	UNIQUE KEY ontology_versions_num (ontology_id, version)
);

CREATE TABLE IF NOT EXISTS foundry_load_jobs (
	id              CHAR(26) PRIMARY KEY,
	ontology_id     CHAR(26) NOT NULL,
	version_id      CHAR(26) NOT NULL,
	kind            ENUM('load','extract','apply','resend','delete') NOT NULL DEFAULT 'load',
	status          ENUM('queued','running','succeeded','failed') NOT NULL DEFAULT 'queued',
	active_key      TINYINT NULL,
	attempts        INT NOT NULL DEFAULT 0,
	next_attempt_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
	lease_owner     VARCHAR(128) NULL,
	lease_until     DATETIME(6) NULL,
	started_at      DATETIME(6) NULL,
	finished_at     DATETIME(6) NULL,
	error           TEXT NULL,
	created_at      DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
	UNIQUE KEY foundry_load_jobs_one_active (ontology_id, active_key)
);

CREATE TABLE IF NOT EXISTS foundry_questions (
	id              CHAR(26) PRIMARY KEY,
	ontology_id     CHAR(26) NOT NULL,
	load_id         CHAR(26) NOT NULL,
	question        TEXT NOT NULL,
	status          ENUM('queued','running','answered','cannot_answer','failed') NOT NULL DEFAULT 'queued',
	attempts        INT NOT NULL DEFAULT 0,
	next_attempt_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
	lease_owner     VARCHAR(128) NULL,
	lease_until     DATETIME(6) NULL,
	started_at      DATETIME(6) NULL,
	finished_at     DATETIME(6) NULL,
	answer_json     MEDIUMTEXT NULL,
	error           TEXT NULL,
	created_at      DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
);
`
```

现在写出全项目最核心的并发原语：**泛型租约认领函数 `claimLease[T]`**，逻辑直接对应 `backend/store/store.go:617`！

文件：`store/store.go`

<!-- file: store/store.go -->

```go
package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/oklog/ulid/v2"
)

var (
	ErrNotFound = errors.New("store: not found")
	ErrConflict = errors.New("store: conflict")
)

type Store struct {
	db *sql.DB
}

func NewMySQL(db *sql.DB) *Store { return &Store{db: db} }

func (s *Store) Migrate(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, initialSchema)
	return err
}

func NewID() string {
	return ulid.MustNew(ulid.Timestamp(time.Now().UTC()), rand.Reader).String()
}

// claimLease 在独立事务里为 workerID 认领一条到期（或租约过期）的任务。
// pick 用 FOR UPDATE SKIP LOCKED 选出一条候选行并返回 (row, id, err)。
func claimLease[T any](
	ctx context.Context,
	root *sql.DB,
	what, table, workerID string,
	lease time.Duration,
	pick func(*sql.Tx) (T, string, error),
) (_ T, err error) {
	var none T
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
	if errors.Is(err, ErrNotFound) {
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
		SET status='running', attempts=attempts+1, lease_owner=?, lease_until=?,
		    started_at=COALESCE(started_at, NOW(6))
		WHERE id=?`, workerID, leaseUntil, id); err != nil {
		return none, fmt.Errorf("claim %s: %w", what, err)
	}
	if err = tx.Commit(); err != nil {
		return none, fmt.Errorf("commit %s claim: %w", what, err)
	}
	return row, nil
}
```

**逐行看 `claimLease`：**
- **`attempts = attempts + 1` 写在认领时，而不是失败时**：如果一个有毒的 PDF 或损坏的表格每次跑到一半就把 Worker OOM 杀掉，根本来不及执行 `Finish` 写失败记录。把 `attempts` 放在认领时递增，下次认领看到 `attempts > MaxAttempts` 就能直接识别出“崩溃循环”，不再执行而是直接标记永久失败！
- **`COALESCE(started_at, NOW(6))`**：第一次开始时记下时间，崩溃重试后保留最早的 `started_at`，这样后面就能算出任务总耗时（Wall Time）。
- **没有任务时返回 `(zero, nil)`**：把“队列为空”与“数据库故障”分开，Worker 轮询循环写起来最干净。

接下来补上四个队列的入队、认领、续约和完成方法：

文件：`store/jobs.go`

<!-- file: store/jobs.go -->

```go
package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type Job struct {
	ID         string
	TargetID   string // connector_id 或 ontology_id
	Payload    string // goal / version_id / question
	Extra      string // load_id 等补充字段
	Attempts   int
}

func (s *Store) CreateConnector(ctx context.Context, kind, name, cfgJSON string) (string, error) {
	id := NewID()
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO connectors (id, kind, name, config) VALUES (?, ?, ?, ?)`,
		id, kind, name, cfgJSON)
	return id, err
}

func (s *Store) QueueSync(ctx context.Context, connectorID string) (string, error) {
	id := NewID()
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO connector_syncs (id, connector_id, status, active_key) VALUES (?, ?, 'queued', 1)`,
		id, connectorID)
	return id, err
}

func (s *Store) ClaimSync(ctx context.Context, workerID string, lease time.Duration) (*Job, error) {
	return claimLease(ctx, s.db, "sync", "connector_syncs", workerID, lease, func(tx *sql.Tx) (*Job, string, error) {
		var j Job
		err := tx.QueryRowContext(ctx, `
			SELECT id, connector_id, attempts
			FROM connector_syncs
			WHERE (status='queued' AND next_attempt_at <= NOW(6))
			   OR (status='running' AND lease_until < NOW(6))
			ORDER BY next_attempt_at, id
			LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&j.ID, &j.TargetID, &j.Attempts)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", ErrNotFound
		}
		j.Attempts++ // 本次认领后会 +1，提前对齐内存里的计数
		return &j, j.ID, err
	})
}

func (s *Store) RenewLease(ctx context.Context, table, id, owner string, lease time.Duration) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE `+table+` SET lease_until=?
		WHERE id=? AND status='running' AND lease_owner=?`,
		time.Now().UTC().Add(lease), id, owner)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) FinishSync(ctx context.Context, id, owner, status string, rows int64, errMsg string) error {
	// 注意 active_key=NULL：终态释放唯一锁，允许该连接器开启下一次同步。
	res, err := s.db.ExecContext(ctx, `
		UPDATE connector_syncs
		SET status=?, active_key=NULL, rows_synced=?, error=?,
		    lease_owner=NULL, lease_until=NULL, finished_at=NOW(6)
		WHERE id=? AND status='running' AND lease_owner=?`,
		status, rows, nullStr(errMsg), id, owner)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// RequeueSync 用于优雅停机：把任务放回队列且不消耗重试次数。
func (s *Store) RequeueSync(ctx context.Context, id, owner string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE connector_syncs
		SET status='queued', attempts=GREATEST(attempts-1, 0),
		    lease_owner=NULL, lease_until=NULL, next_attempt_at=NOW(6)
		WHERE id=? AND status='running' AND lease_owner=?`, id, owner)
	return err
}

func (s *Store) CreateOntology(ctx context.Context, name string) (string, error) {
	id := NewID()
	_, err := s.db.ExecContext(ctx, `INSERT INTO ontologies (id, name) VALUES (?, ?)`, id, name)
	return id, err
}

func (s *Store) QueueGeneration(ctx context.Context, ontologyID, goal string) (string, error) {
	id := NewID()
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO ontology_generations (id, ontology_id, goal, status, active_key) VALUES (?, ?, ?, 'queued', 1)`,
		id, ontologyID, goal)
	return id, err
}

func (s *Store) ClaimGeneration(ctx context.Context, workerID string, lease time.Duration) (*Job, error) {
	return claimLease(ctx, s.db, "generation", "ontology_generations", workerID, lease, func(tx *sql.Tx) (*Job, string, error) {
		var j Job
		err := tx.QueryRowContext(ctx, `
			SELECT id, ontology_id, goal, attempts
			FROM ontology_generations
			WHERE (status='queued' AND next_attempt_at <= NOW(6))
			   OR (status='running' AND lease_until < NOW(6))
			ORDER BY next_attempt_at, id
			LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&j.ID, &j.TargetID, &j.Payload, &j.Attempts)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", ErrNotFound
		}
		j.Attempts++
		return &j, j.ID, err
	})
}

func (s *Store) FinishGenerationWithVersion(ctx context.Context, genID, owner, ontID, ontTOML, mapTOML string) (string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	// 先锁住 ontologies 行，再算 MAX(version)+1，防止并发生成产出重复版本号。
	var dummy string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM ontologies WHERE id=? FOR UPDATE`, ontID).Scan(&dummy); err != nil {
		return "", err
	}
	var nextVer int
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) + 1 FROM ontology_versions WHERE ontology_id=?`, ontID).Scan(&nextVer); err != nil {
		return "", err
	}
	verID := NewID()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO ontology_versions (id, ontology_id, version, format, ontology_toml, mappings_toml)
		VALUES (?, ?, ?, 'agent_bundle', ?, ?)`, verID, ontID, nextVer, ontTOML, mapTOML); err != nil {
		return "", err
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE ontology_generations
		SET status='succeeded', active_key=NULL, result_version_id=?,
		    lease_owner=NULL, lease_until=NULL, finished_at=NOW(6)
		WHERE id=? AND status='running' AND lease_owner=?`, verID, genID, owner)
	if err != nil {
		return "", err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return "", ErrNotFound
	}
	// 首个版本自动成为 current_version_id（等价于 COALESCE）。
	if _, err := tx.ExecContext(ctx, `
		UPDATE ontologies SET current_version_id=COALESCE(current_version_id, ?) WHERE id=?`, verID, ontID); err != nil {
		return "", err
	}
	return verID, tx.Commit()
}

func (s *Store) QueueLoadJob(ctx context.Context, ontologyID, versionID string) (string, error) {
	id := NewID()
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO foundry_load_jobs (id, ontology_id, version_id, kind, status, active_key) VALUES (?, ?, ?, 'load', 'queued', 1)`,
		id, ontologyID, versionID)
	return id, err
}

func (s *Store) ClaimLoadJob(ctx context.Context, workerID string, lease time.Duration) (*Job, error) {
	return claimLease(ctx, s.db, "load", "foundry_load_jobs", workerID, lease, func(tx *sql.Tx) (*Job, string, error) {
		var j Job
		err := tx.QueryRowContext(ctx, `
			SELECT id, ontology_id, version_id, attempts
			FROM foundry_load_jobs
			WHERE (status='queued' AND next_attempt_at <= NOW(6))
			   OR (status='running' AND lease_until < NOW(6))
			ORDER BY next_attempt_at, id
			LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&j.ID, &j.TargetID, &j.Payload, &j.Attempts)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", ErrNotFound
		}
		j.Attempts++
		return &j, j.ID, err
	})
}

func (s *Store) FinishLoadJob(ctx context.Context, jobID, owner, ontID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `
		UPDATE foundry_load_jobs
		SET status='succeeded', active_key=NULL, lease_owner=NULL, lease_until=NULL, finished_at=NOW(6)
		WHERE id=? AND status='running' AND lease_owner=?`, jobID, owner)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	// Load ID 就是创建它的 load job ID（见 backend/workers/foundry-graph-worker）。
	if _, err := tx.ExecContext(ctx, `UPDATE ontologies SET current_load_id=? WHERE id=?`, jobID, ontID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) QueueQuestion(ctx context.Context, ontologyID, loadID, question string) (string, error) {
	id := NewID()
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO foundry_questions (id, ontology_id, load_id, question, status) VALUES (?, ?, ?, ?, 'queued')`,
		id, ontologyID, loadID, question)
	return id, err
}

func (s *Store) ClaimQuestion(ctx context.Context, workerID string, lease time.Duration) (*Job, error) {
	return claimLease(ctx, s.db, "question", "foundry_questions", workerID, lease, func(tx *sql.Tx) (*Job, string, error) {
		var j Job
		err := tx.QueryRowContext(ctx, `
			SELECT id, ontology_id, question, load_id, attempts
			FROM foundry_questions
			WHERE (status='queued' AND next_attempt_at <= NOW(6))
			   OR (status='running' AND lease_until < NOW(6))
			ORDER BY next_attempt_at, id
			LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&j.ID, &j.TargetID, &j.Payload, &j.Extra, &j.Attempts)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", ErrNotFound
		}
		j.Attempts++
		return &j, j.ID, err
	})
}

func (s *Store) FinishQuestion(ctx context.Context, id, owner, answerJSON string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE foundry_questions
		SET status='answered', answer_json=?, lease_owner=NULL, lease_until=NULL, finished_at=NOW(6)
		WHERE id=? AND status='running' AND lease_owner=?`, answerJSON, id, owner)
	return err
}

func (s *Store) GetQuestion(ctx context.Context, id string) (status, answer string, err error) {
	var ans sql.NullString
	err = s.db.QueryRowContext(ctx, `SELECT status, answer_json FROM foundry_questions WHERE id=?`, id).Scan(&status, &ans)
	return status, ans.String, err
}

func nullStr(s string) sql.NullString {
	return sql.NullString{String: s, Valid: s != ""}
}
```

## 2.4 第三层：通用 Worker 续约骨架 + 四个假 Worker

每个 Worker 的运行套路完全一致：
1. 定时轮询 `Claim*`。
2. 领到任务后，派生 `runCtx`，开一个后台 goroutine 每隔 `lease / 3` 调一次 `RenewLease`；一旦返回 `ErrNotFound`（租约被抢或任务被取消），立刻 `cancel()` 终止当前工作。
3. 执行核心业务（本章先用假实现）。
4. 停掉续约 goroutine，用 **`context.WithoutCancel(ctx)`** 持久化终态（或优雅停机时退回队列）。

文件：`workers/base.go`

<!-- file: workers/base.go -->

```go
package workers

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"example.com/my-foundry/store"
)

type loopWorker struct {
	name     string
	table    string
	owner    string
	interval time.Duration
	lease    time.Duration
	st       *store.Store
	logger   *slog.Logger
	claim    func(ctx context.Context, owner string, lease time.Duration) (*store.Job, error)
	handle   func(ctx context.Context, j *store.Job) error
	stopCh   chan struct{}
	doneCh   chan struct{}
}

func (w *loopWorker) Name() string { return w.name }

func (w *loopWorker) Start(ctx context.Context) error {
	defer close(w.doneCh)
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	for {
		w.tick(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-w.stopCh:
			return nil
		case <-ticker.C:
		}
	}
}

func (w *loopWorker) Stop(ctx context.Context) error {
	close(w.stopCh)
	select {
	case <-w.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *loopWorker) tick(ctx context.Context) {
	j, err := w.claim(ctx, w.owner, w.lease)
	if err != nil {
		w.logger.Warn("claim failed", "worker", w.name, "err", err)
		return
	}
	if j == nil {
		return
	}
	// 为本次执行开启独立的续约心跳：每 lease/3 续一次。
	runCtx, cancel := context.WithCancel(ctx)
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		t := time.NewTicker(w.lease / 3)
		defer t.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-t.C:
				if err := w.st.RenewLease(runCtx, w.table, j.ID, w.owner, w.lease); errors.Is(err, store.ErrNotFound) {
					w.logger.Warn("lease lost, cancelling attempt", "worker", w.name, "job", j.ID)
					cancel()
					return
				}
			}
		}
	}()

	err = w.handle(runCtx, j)
	cancel()
	<-renewDone
	if err != nil {
		w.logger.Warn("job failed", "worker", w.name, "job", j.ID, "err", err)
	}
}
```

现在写出 4 个骨架 Worker（先用假逻辑，后面章节逐个换真）：

文件：`workers/stubs.go`

<!-- file: workers/stubs.go -->

```go
package workers

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"example.com/my-foundry/store"
)

func newLoop(name, table string, st *store.Store, logger *slog.Logger,
	claim func(context.Context, string, time.Duration) (*store.Job, error),
	handle func(context.Context, *store.Job) error,
) *loopWorker {
	return &loopWorker{
		name: name, table: table, owner: name + "-" + store.NewID()[:8],
		interval: 500 * time.Millisecond, lease: 30 * time.Second,
		st: st, logger: logger, claim: claim, handle: handle,
		stopCh: make(chan struct{}), doneCh: make(chan struct{}),
	}
}

func NewSyncWorker(st *store.Store, logger *slog.Logger) *loopWorker {
	var w *loopWorker
	w = newLoop("foundry-sync-worker", "connector_syncs", st, logger, st.ClaimSync, func(ctx context.Context, j *store.Job) error {
		logger.Info("[STUB] syncing connector", "connector", j.TargetID)
		finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return st.FinishSync(finishCtx, j.ID, w.owner, "succeeded", 40, "")
	})
	return w
}

func NewOntologyWorker(st *store.Store, logger *slog.Logger) *loopWorker {
	var w *loopWorker
	w = newLoop("foundry-ontology-worker", "ontology_generations", st, logger, st.ClaimGeneration, func(ctx context.Context, j *store.Job) error {
		logger.Info("[STUB] drafting ontology", "ontology", j.TargetID, "goal", j.Payload)
		ontTOML := "[types.Account]\ndescription = \"Customer\"\nkey = [\"account_id\"]\n"
		mapTOML := "[mappings.accounts]\nrow_key = [\"account_id\"]\n"
		finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		verID, err := st.FinishGenerationWithVersion(finishCtx, j.ID, w.owner, j.TargetID, ontTOML, mapTOML)
		if err == nil {
			logger.Info("[STUB] drafted ontology version", "version_id", verID)
		}
		return err
	})
	return w
}

func NewGraphWorker(st *store.Store, logger *slog.Logger) *loopWorker {
	var w *loopWorker
	w = newLoop("foundry-graph-worker", "foundry_load_jobs", st, logger, st.ClaimLoadJob, func(ctx context.Context, j *store.Job) error {
		logger.Info("[STUB] loading version into HelixDB", "ontology", j.TargetID, "version", j.Payload, "load", j.ID)
		finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return st.FinishLoadJob(finishCtx, j.ID, w.owner, j.TargetID)
	})
	return w
}

func NewAskWorker(st *store.Store, logger *slog.Logger) *loopWorker {
	var w *loopWorker
	w = newLoop("foundry-ask-worker", "foundry_questions", st, logger, st.ClaimQuestion, func(ctx context.Context, j *store.Job) error {
		logger.Info("[STUB] answering question", "load", j.Extra, "question", j.Payload)
		ans, _ := json.Marshal(map[string]any{
			"status": "answered",
			"answer": map[string]any{"blocks": []map[string]any{{"para": "[STUB] Northwind has 1 overdue invoice [c1]."}}},
		})
		finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return st.FinishQuestion(finishCtx, j.ID, w.owner, string(ans))
	})
	return w
}
```

## 2.5 第四层：最小 HTTP API 入口

最后把 5 个触发接口挂上 `http.ServeMux`，组成 `front` 组件（真实项目使用 gRPC + `grpc-gateway` 经由 `bufconn` 暴露 REST，我们保持相同的 URL 形态）。

文件：`cmd/foundry/front.go`

<!-- file: cmd/foundry/front.go -->

```go
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"

	"example.com/my-foundry/store"
)

type front struct {
	srv    *http.Server
	st     *store.Store
	logger *slog.Logger
}

func newFront(addr string, st *store.Store, logger *slog.Logger) *front {
	f := &front{st: st, logger: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/connectors", f.createConnector)
	mux.HandleFunc("POST /v1/connectors/{id}/sync", f.triggerSync)
	mux.HandleFunc("POST /v1/ontologies", f.createOntology)
	mux.HandleFunc("POST /v1/ontologies/{id}/generations", f.queueGeneration)
	mux.HandleFunc("POST /v1/ontologies/{id}/loads", f.queueLoad)
	mux.HandleFunc("POST /v1/ontologies/{id}/questions", f.askQuestion)
	mux.HandleFunc("GET /v1/questions/{id}", f.getQuestion)
	f.srv = &http.Server{Addr: addr, Handler: mux}
	return f
}

func (f *front) Name() string                      { return "front" }
func (f *front) Start(_ context.Context) error     { return f.srv.ListenAndServe() }
func (f *front) Stop(ctx context.Context) error    { return f.srv.Shutdown(ctx) }

func (f *front) createConnector(w http.ResponseWriter, r *http.Request) {
	var in struct{ Kind, Name string; Config json.RawMessage }
	_ = json.NewDecoder(r.Body).Decode(&in)
	if len(in.Config) == 0 {
		in.Config = json.RawMessage(`{}`)
	}
	id, err := f.st.CreateConnector(r.Context(), in.Kind, in.Name, string(in.Config))
	writeJSON(w, err, map[string]string{"id": id})
}

func (f *front) triggerSync(w http.ResponseWriter, r *http.Request) {
	id, err := f.st.QueueSync(r.Context(), r.PathValue("id"))
	writeJSON(w, err, map[string]string{"sync_id": id})
}

func (f *front) createOntology(w http.ResponseWriter, r *http.Request) {
	var in struct{ Name string }
	_ = json.NewDecoder(r.Body).Decode(&in)
	id, err := f.st.CreateOntology(r.Context(), in.Name)
	writeJSON(w, err, map[string]string{"id": id})
}

func (f *front) queueGeneration(w http.ResponseWriter, r *http.Request) {
	var in struct{ Goal string }
	_ = json.NewDecoder(r.Body).Decode(&in)
	id, err := f.st.QueueGeneration(r.Context(), r.PathValue("id"), in.Goal)
	writeJSON(w, err, map[string]string{"generation_id": id})
}

func (f *front) queueLoad(w http.ResponseWriter, r *http.Request) {
	var in struct{ VersionID string `json:"version_id"` }
	_ = json.NewDecoder(r.Body).Decode(&in)
	id, err := f.st.QueueLoadJob(r.Context(), r.PathValue("id"), in.VersionID)
	writeJSON(w, err, map[string]string{"load_id": id})
}

func (f *front) askQuestion(w http.ResponseWriter, r *http.Request) {
	var in struct{ LoadID, Question string }
	_ = json.NewDecoder(r.Body).Decode(&in)
	id, err := f.st.QueueQuestion(r.Context(), r.PathValue("id"), in.LoadID, in.Question)
	writeJSON(w, err, map[string]string{"question_id": id})
}

func (f *front) getQuestion(w http.ResponseWriter, r *http.Request) {
	st, ans, err := f.st.GetQuestion(r.Context(), r.PathValue("id"))
	writeJSON(w, err, map[string]any{"status": st, "answer": json.RawMessage(ans)})
}

func writeJSON(w http.ResponseWriter, err error, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	_ = json.NewEncoder(w).Encode(v)
}
```

### 检查点：四步闭环跑通

启动服务：

```bash
go run ./cmd/foundry
```

在另一个终端按顺序走一遍完整闭环（把 `<CID>`、`<OID>`、`<VID>`、`<LID>`、`<QID>` 替换成上一步返回的 ID）：

```bash
# 1. 创建数据源并同步
curl -s -X POST localhost:8081/v1/connectors -d '{"kind":"postgres","name":"acme"}'
curl -s -X POST localhost:8081/v1/connectors/<CID>/sync

# 2. 创建本体并生成 v1 草案（日志会打印 version_id）
curl -s -X POST localhost:8081/v1/ontologies -d '{"name":"Acme Ops"}'
curl -s -X POST localhost:8081/v1/ontologies/<OID>/generations -d '{"goal":"Track renewals and overdue invoices"}'

# 3. 加载到图谱并提问
curl -s -X POST localhost:8081/v1/ontologies/<OID>/loads -d '{"version_id":"<VID>"}'
curl -s -X POST localhost:8081/v1/ontologies/<OID>/questions -d '{"load_id":"<LID>","question":"Who has overdue invoices?"}'
curl -s localhost:8081/v1/questions/<QID>
```

你会看到 `[STUB] Northwind has 1 overdue invoice [c1].` 顺利返回。而且如果你连发两次 `POST /sync` 且第一条还在跑，MySQL 的 `UNIQUE (connector_id, active_key)` 会立刻拒绝并发重入。

**新的症状出现了**：`SyncWorker` 打印了一行假日志就说同步了 40 行，实际上根本没连上 Acme 的 PostgreSQL，更没有凭证加密、SSRF 防护、快照落盘和增量同步。第 3 章，我们把最外层的“多源数据接入与同步”彻底做真！
