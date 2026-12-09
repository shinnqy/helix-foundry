package store

import (
	"context"
	"database/sql"
	"errors"
	"github.com/helixdb/helix-foundry/backend/store/model"
)

const connectorColumns = `id, workspace_id, kind, name, config, secret_ciphertext, secret_key_id,
       secret_hint, created_by_user_id, created_at, updated_at`

func (s *mysqlDB) CreateConnector(ctx context.Context, c *model.Connector) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO connectors
  (id, workspace_id, kind, name, config, secret_ciphertext, secret_key_id, secret_hint, created_by_user_id)
VALUES (?, ?, ?, ?, CAST(? AS JSON), ?, ?, ?, ?)`,
		c.ID, c.WorkspaceID, c.Kind, c.Name, string(c.Config), c.SecretCiphertext, c.SecretKeyID, c.SecretHint, c.CreatedByUserID)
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

func scanConnector(scanner rowScanner) (*model.Connector, error) {
	var c model.Connector
	if err := scanner.Scan(&c.ID, &c.WorkspaceID, &c.Kind, &c.Name, &c.Config, &c.SecretCiphertext,
		&c.SecretKeyID, &c.SecretHint, &c.CreatedByUserID, &c.CreatedAt, &c.UpdatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &c, nil
}
