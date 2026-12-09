// Package store is Foundry's MySQL store: its connectors and syncs,
// documents and document sets, ontologies, loads and graph jobs, questions,
// People enrichment, event sources, model providers and the emails it sends.
//
// Its host owns the workspaces Foundry's rows belong to. The store reads
// and locks them through Workspaces, inside its own statements and
// transactions, and the host runs the store in a transaction of its own
// (InTx) for a write Foundry's must commit with, such as a workspace's
// deletion (CancelWorkspaceFoundryWork).
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/helixdb/helix-foundry/backend/store/model"
)

// ErrNotFound means the row is absent, or a guarded write's guard did not hold.
var ErrNotFound = errors.New("store: not found")

// ErrLimitExceeded means a write would pass a cap, such as a workspace's
// number of event sources.
var ErrLimitExceeded = errors.New("store: limit exceeded")

// ErrConflict means a uniqueness constraint rejected the write. For an
// idempotency key that is the expected answer, not a failure.
var ErrConflict = errors.New("store: conflict")

// ErrInvalidPageToken is a page token no list handed out: the caller's
// mistake, unlike every other error a list returns.
var ErrInvalidPageToken = errors.New("store: invalid page token")

// Executor is the query surface shared by *sql.DB and *sql.Tx, so the same
// statements run directly or inside a transaction.
type Executor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Workspaces is the host's table of workspaces, which the store locks and
// joins but does not own. Lock and Deleting run on the executor they are
// given, so inside a transaction they are part of it.
type Workspaces interface {
	// Table names the table in the store's statements. They read three of
	// its columns: id, deleted_at (set once a workspace is deleted) and
	// status ('deleting' while it is being deleted, 'deleted' after).
	Table() string
	// Lock locks a live workspace's row until q's transaction ends:
	// ErrNotFound when it is deleted or absent.
	Lock(ctx context.Context, q Executor, id string) error
	// Deleting reports whether a workspace is deleted or being deleted:
	// ErrNotFound when it is absent.
	Deleting(ctx context.Context, q Executor, id string) (bool, error)
}

type Store interface {
	CreateConnector(ctx context.Context, c *model.Connector) error
	GetConnector(ctx context.Context, workspaceID, id string) (*model.Connector, error)
	ListConnectors(ctx context.Context, workspaceID string) ([]*model.Connector, error)
	QueueDueConnectorSyncs(ctx context.Context, limit int) (_ int, err error)
	UpdateConnectorCursor(ctx context.Context, connectorID string, cursor json.RawMessage, syncID, workerID string) error
	ListStrandedConnectorCursors(ctx context.Context, kinds []string, limit int) ([]*model.Connector, error)
	ClearConnectorCursor(ctx context.Context, connectorID string, cursor json.RawMessage) error
	EnqueueConnectorSync(ctx context.Context, sync *model.ConnectorSync) error
	GetActiveConnectorSync(ctx context.Context, workspaceID, connectorID string) (*model.ConnectorSync, error)
	GetConnectorSync(ctx context.Context, workspaceID, id string) (*model.ConnectorSync, error)
	ListConnectorSyncs(ctx context.Context, workspaceID, connectorID string, limit int) ([]*model.ConnectorSync, error)
	ClaimConnectorSync(ctx context.Context, workerID string, lease time.Duration) (*model.ConnectorSync, error)
	RenewConnectorSyncLease(ctx context.Context, id, workerID string, lease time.Duration) error
	RequeueConnectorSync(ctx context.Context, id, workerID string) error
	FinishConnectorSync(ctx context.Context, id, workerID string, outcome model.ConnectorSyncOutcome) error
	UpsertConnectorTable(ctx context.Context, t *model.ConnectorTable, batch *model.ConnectorChangeBatch, workerID string) error
	TouchConnectorTable(ctx context.Context, connectorID, table, syncID string, reconciled bool, workerID string) error
	PruneConnectorTables(ctx context.Context, workspaceID, connectorID string, keep []string, syncID, workerID string) ([]string, error)
	ListReplacedSnapshots(ctx context.Context, before time.Time, limit int) ([]*model.ReplacedSnapshot, error)
	DeleteReplacedSnapshot(ctx context.Context, id string) error
	ListConnectorChangeBatches(ctx context.Context, workspaceID, syncID string) ([]*model.ConnectorChangeBatch, error)
	ListExpiredChangeBatches(ctx context.Context, before time.Time, limit int) ([]*model.ConnectorChangeBatch, error)
	DeleteConnectorChangeBatch(ctx context.Context, id string) error
	ListConnectorTables(ctx context.Context, workspaceID, connectorID string) ([]*model.ConnectorTable, error)
	WorkspaceDeleting(ctx context.Context, id string) (bool, error)
}

// mysqlDB is the MySQL Store. db is the pool, or the transaction inside
// WithTx; root opens transactions and is nil on a transaction's copy.
type mysqlDB struct {
	db         Executor
	root       *sql.DB
	workspaces Workspaces
}

// NewMySQL is the store on db, whose host's workspaces are workspaces.
func NewMySQL(db *sql.DB, workspaces Workspaces) Store {
	return &mysqlDB{db: db, root: db, workspaces: workspaces}
}

// InTx is the store inside tx, a transaction its host began on the same
// database, for a write of the host that Foundry's must commit with. Its
// WithTx is refused, as a nested transaction.
func InTx(tx Executor, workspaces Workspaces) Store {
	return &mysqlDB{db: tx, workspaces: workspaces}
}

var _ Store = (*mysqlDB)(nil)

// claimLease leases one due row of table to workerID, in a transaction of
// its own on root. pick selects the row FOR UPDATE SKIP LOCKED and returns it
// with its id; ErrNotFound (none due) makes claimLease return T's zero and no
// error. The row is then set running, with one more attempt, leased to
// workerID until now+lease; claimed sets the same on the returned value, and
// may read more in the transaction, before it commits. what names the row in
// errors.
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

// WorkspaceDeleting reports whether a workspace is deleted or being deleted:
// ErrNotFound when it is absent.
func (s *mysqlDB) WorkspaceDeleting(ctx context.Context, id string) (bool, error) {
	return s.workspaces.Deleting(ctx, s.db, id)
}
