package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/helixdb/helix-foundry/backend/pkg/id"
	"github.com/helixdb/helix-foundry/backend/store/model"
	"time"
)

// utcPtr passes a time to MySQL in UTC, keeping nil as NULL.
func utcPtr(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC()
}

const connectorColumns = `id, workspace_id, kind, name, config, secret_ciphertext, secret_key_id,
       secret_hint, created_by_user_id, created_at, updated_at, sync_every_seconds, next_sync_at, schedule_paused, change_cursor`

// CreateConnector stores PostgreSQL settings, the sealed credential and the sync schedule.
func (s *mysqlDB) CreateConnector(ctx context.Context, c *model.Connector) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO connectors
  (id, workspace_id, kind, name, config, secret_ciphertext, secret_key_id, secret_hint, created_by_user_id,
   sync_every_seconds, next_sync_at)
VALUES (?, ?, ?, ?, CAST(? AS JSON), ?, ?, ?, ?, ?, ?)`,
		c.ID, c.WorkspaceID, c.Kind, c.Name, string(c.Config), c.SecretCiphertext, c.SecretKeyID,
		c.SecretHint, c.CreatedByUserID, c.SyncEverySeconds, utcPtr(c.NextSyncAt),
	)
	return err
}

func (s *mysqlDB) GetConnector(ctx context.Context, workspaceID, id string) (*model.Connector, error) {
	return scanConnector(s.db.QueryRowContext(ctx, "SELECT "+connectorColumns+`
FROM connectors WHERE id=? AND workspace_id=? AND deleted_at IS NULL`, id, workspaceID))
}

func (s *mysqlDB) ListConnectors(ctx context.Context, workspaceID string) ([]*model.Connector, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT "+connectorColumns+`
FROM connectors WHERE workspace_id=? AND deleted_at IS NULL ORDER BY created_at, id`, workspaceID)
	if err != nil {
		return nil, err
	}
	return scanAll(rows, scanConnector)
}

func (s *mysqlDB) QueueDueConnectorSyncs(ctx context.Context, limit int) (_ int, err error) {
	if s.root == nil {
		return 0, fmt.Errorf("queue connector syncs requires a root database connection")
	}
	tx, err := s.root.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin queue connector syncs: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	rows, err := tx.QueryContext(ctx, `SELECT id, workspace_id, kind FROM connectors
WHERE next_sync_at <= NOW(6) AND deleted_at IS NULL
ORDER BY next_sync_at, id LIMIT ? FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, fmt.Errorf("select due connectors: %w", err)
	}
	type due struct{ id, workspaceID, kind string }
	var connectors []due
	for rows.Next() {
		var d due
		if err := rows.Scan(&d.id, &d.workspaceID, &d.kind); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan due connector: %w", err)
		}
		connectors = append(connectors, d)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("select due connectors: %w", err)
	}
	queued := 0
	for _, c := range connectors {
		res, err := tx.ExecContext(ctx, `
INSERT IGNORE INTO connector_syncs (id, connector_id, workspace_id, status, active_key, origin, mode)
VALUES (?, ?, ?, 'queued', 1, ?, 'changes')`, id.New(), c.id, c.workspaceID, string(model.ConnectorSyncSchedule))
		if err != nil {
			return 0, fmt.Errorf("queue sync of connector %s: %w", c.id, err)
		}
		n, _ := res.RowsAffected()
		if n == 1 {
			queued++
		}
		if _, err := tx.ExecContext(ctx, `UPDATE connectors SET next_sync_at=NULL WHERE id=?`, c.id); err != nil {
			return 0, fmt.Errorf("unschedule connector %s: %w", c.id, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit queue connector syncs: %w", err)
	}
	return queued, nil
}

// UpdateConnectorCursor saves the next position while workerID owns the sync.
func (s *mysqlDB) UpdateConnectorCursor(ctx context.Context, connectorID string, cursor json.RawMessage, syncID, workerID string) error {
	return s.withConnectorSyncLease(ctx, syncID, workerID, func(tx *sql.Tx) error {
		var value any
		if cursor != nil {
			value = string(cursor)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE connectors SET change_cursor=CAST(? AS JSON) WHERE id=?`,
			value, connectorID); err != nil {
			return fmt.Errorf("update connector %s cursor: %w", connectorID, err)
		}
		return nil
	})
}

// ListStrandedConnectorCursors lists connectors of kinds whose change cursor
// holds something on the source, such as a replication slot, that no sync
// will read again: deleted in the last 30 days, in a deleted workspace, or
// with a paused schedule. A connector with a live sync is left to that sync.
func (s *mysqlDB) ListStrandedConnectorCursors(ctx context.Context, kinds []string, limit int) ([]*model.Connector, error) {
	if len(kinds) == 0 {
		return nil, nil
	}
	args := make([]any, 0, len(kinds)+1)
	for _, k := range kinds {
		args = append(args, k)
	}
	rows, err := s.db.QueryContext(ctx, "SELECT "+connectorColumns+`
FROM connectors c
WHERE c.change_cursor IS NOT NULL AND c.kind IN (`+idPlaceholders(len(kinds))+`)
  AND (c.deleted_at > NOW(6) - INTERVAL 30 DAY
       OR c.deleted_at IS NULL AND (c.schedule_paused IS NOT NULL OR c.workspace_id IN (
         SELECT w.id FROM `+s.workspaces.Table()+` w WHERE w.deleted_at IS NOT NULL OR w.status IN ('deleting', 'deleted'))))
  AND NOT EXISTS (SELECT 1 FROM connector_syncs s WHERE s.connector_id = c.id AND s.active_key = 1)
ORDER BY c.id LIMIT ?`, append(args, limit)...)
	if err != nil {
		return nil, fmt.Errorf("list stranded connector cursors: %w", err)
	}
	defer rows.Close()
	var out []*model.Connector
	for rows.Next() {
		c, err := scanConnector(rows)
		if err != nil {
			return nil, fmt.Errorf("scan stranded connector: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// ClearConnectorCursor forgets cursor once what it held on the source is
// released. A cursor a sync has since replaced, or one a live sync is
// reading, stays.
func (s *mysqlDB) ClearConnectorCursor(ctx context.Context, connectorID string, cursor json.RawMessage) error {
	_, err := s.db.ExecContext(ctx, `UPDATE connectors SET change_cursor=NULL
WHERE id=? AND change_cursor = CAST(? AS JSON)
  AND NOT EXISTS (SELECT 1 FROM connector_syncs s WHERE s.connector_id = ? AND s.active_key = 1)`,
		connectorID, string(cursor), connectorID)
	if err != nil {
		return fmt.Errorf("clear connector %s cursor: %w", connectorID, err)
	}
	return nil
}

func scanConnector(scanner rowScanner) (*model.Connector, error) {
	var c model.Connector
	var config string
	var createdBy, paused, cursor sql.NullString
	var every sql.NullInt64
	var next sql.NullTime
	if err := scanner.Scan(
		&c.ID, &c.WorkspaceID, &c.Kind, &c.Name, &config, &c.SecretCiphertext, &c.SecretKeyID,
		&c.SecretHint, &createdBy, &c.CreatedAt, &c.UpdatedAt, &every, &next, &paused, &cursor,
	); err != nil {
		if err == sql.ErrNoRows {
			return nil, ErrNotFound
		}
		return nil, err
	}
	c.Config = []byte(config)
	if createdBy.Valid {
		c.CreatedByUserID = &createdBy.String
	}
	if every.Valid {
		seconds := int(every.Int64)
		c.SyncEverySeconds = &seconds
	}
	if next.Valid {
		c.NextSyncAt = &next.Time
	}
	if paused.Valid {
		c.SchedulePaused = &paused.String
	}
	if cursor.Valid {
		c.ChangeCursor = json.RawMessage(cursor.String)
	}
	return &c, nil
}
