package api

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	foundrymodel "github.com/helixdb/helix-foundry/backend/store/model"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/helixdb/helix-foundry/backend/connector"
	foundryv1 "github.com/helixdb/helix-foundry/backend/pb/gen/go/helix/foundry/v1"
	"github.com/helixdb/helix-foundry/backend/pkg/id"
	"github.com/helixdb/helix-foundry/backend/pkg/log"
	"github.com/helixdb/helix-foundry/backend/pkg/secretbox"
	foundryplan "github.com/helixdb/helix-foundry/backend/plan"
	foundrystore "github.com/helixdb/helix-foundry/backend/store"
)

const maxConnectorNameLength = 120

func (s *Service) ListConnectorKinds(ctx context.Context, req *foundryv1.ListConnectorKindsRequest) (*foundryv1.ListConnectorKindsResponse, error) {
	catalog, _, err := s.connectors(req.GetWorkspaceId())
	if err != nil {
		return nil, err
	}
	plan, err := s.workspacePlan(ctx, req.GetWorkspaceId())
	if err != nil {
		return nil, err
	}
	out := &foundryv1.ListConnectorKindsResponse{}
	for _, kind := range catalog.Kinds() {
		out.Kinds = append(out.Kinds, &foundryv1.ConnectorKind{Kind: kind.Name(), DisplayName: kind.DisplayName(), Available: plan.Includes(kind.Name())})
	}
	return out, nil
}

func (s *Service) TestConnector(ctx context.Context, req *foundryv1.TestConnectorRequest) (*foundryv1.TestConnectorResponse, error) {
	catalog, _, err := s.connectors(req.GetWorkspaceId())
	if err != nil {
		return nil, err
	}
	kind, src, _, err := sourceFromProto(catalog, req.GetConfig())
	if err != nil {
		return nil, err
	}
	settings, discovery, err := s.testSource(ctx, req.GetWorkspaceId(), kind, src)
	if err != nil {
		return nil, err
	}
	cfg, err := configToProto(kind.Name(), settings)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read connector settings: %v", err)
	}
	return &foundryv1.TestConnectorResponse{Discovery: discoveryToProto(discovery), Config: cfg}, nil
}

func (s *Service) CreateConnector(ctx context.Context, req *foundryv1.CreateConnectorRequest) (*foundryv1.ConnectorResponse, error) {
	catalog, keyring, err := s.connectors(req.GetWorkspaceId())
	if err != nil {
		return nil, err
	}
	name, err := connectorName(req.GetName())
	if err != nil {
		return nil, err
	}
	kind, src, _, err := sourceFromProto(catalog, req.GetConfig())
	if err != nil {
		return nil, err
	}
	settings, discovery, err := s.testSource(ctx, req.GetWorkspaceId(), kind, src)
	if err != nil {
		return nil, err
	}
	c := &foundrymodel.Connector{
		ID: id.New(), WorkspaceID: req.GetWorkspaceId(), Kind: kind.Name(), Name: name,
		Config: settings, SecretHint: kind.Hint(src.Secret),
	}
	if userID := actor(ctx).UserID; userID != "" {
		c.CreatedByUserID = &userID
	}
	c.SecretCiphertext, c.SecretKeyID, err = keyring.Seal([]byte(src.Secret), connector.SecretContext(c.ID))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "seal connector credential: %v", err)
	}
	now := time.Now()
	c.NextSyncAt = &now
	if err := s.deps.DB.CreateConnector(ctx, c); err != nil {
		return nil, status.Errorf(codes.Internal, "create connector: %v", err)
	}
	stored, err := s.deps.DB.GetConnector(ctx, c.WorkspaceID, c.ID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read created connector: %v", err)
	}
	return s.connectorResponse(ctx, stored, &discovery)
}

func (s *Service) ListConnectors(ctx context.Context, req *foundryv1.ListConnectorsRequest) (*foundryv1.ListConnectorsResponse, error) {
	rows, err := s.deps.DB.ListConnectors(ctx, req.GetWorkspaceId())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list connectors: %v", err)
	}
	resp := &foundryv1.ListConnectorsResponse{}
	for _, row := range rows {
		connector, err := s.connectorToProto(ctx, row)
		if err != nil {
			return nil, err
		}
		resp.Connectors = append(resp.Connectors, connector)
	}
	return resp, nil
}

func (s *Service) GetConnector(ctx context.Context, req *foundryv1.GetConnectorRequest) (*foundryv1.ConnectorResponse, error) {
	c, err := s.loadConnector(ctx, req.GetWorkspaceId(), req.GetId())
	if err != nil {
		return nil, err
	}
	return s.connectorResponse(ctx, c, nil)
}

func (s *Service) connectors(workspaceID string) (*connector.Catalog, *secretbox.Keyring, error) {
	if workspaceID == "" {
		return nil, nil, status.Error(codes.InvalidArgument, "workspace_id is required")
	}
	if s.deps.ConnectorCatalog == nil || s.deps.ConnectorKeys == nil {
		return nil, nil, status.Error(codes.Unavailable, "foundry connectors are not configured")
	}
	return s.deps.ConnectorCatalog, s.deps.ConnectorKeys, nil
}

func (s *Service) loadConnector(ctx context.Context, workspaceID, connectorID string) (*foundrymodel.Connector, error) {
	if workspaceID == "" || connectorID == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_id and id are required")
	}
	c, err := s.deps.DB.GetConnector(ctx, workspaceID, connectorID)
	if errors.Is(err, foundrystore.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "connector not found")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get connector: %v", err)
	}
	return c, nil
}

func (s *Service) testSource(ctx context.Context, workspaceID string, kind connector.Kind, src connector.Source) (json.RawMessage, connector.Discovery, error) {
	if err := s.requireKind(ctx, workspaceID, kind); err != nil {
		return nil, connector.Discovery{}, err
	}
	settings, err := kind.Prepare(src)
	if err != nil {
		return nil, connector.Discovery{}, connectorError(ctx, err)
	}
	if err := s.requireLogCapture(ctx, workspaceID, settings); err != nil {
		return nil, connector.Discovery{}, err
	}
	discovery, err := kind.Discover(ctx, connector.Source{
		Settings: settings, Secret: src.Secret, WorkspaceID: workspaceID,
	})
	if err != nil {
		return nil, connector.Discovery{}, connectorError(ctx, err)
	}
	if discovery.Settings != nil {
		settings = discovery.Settings
	}
	return settings, discovery, nil
}

func connectorError(ctx context.Context, err error) error {
	var invalidErr *connector.InvalidError
	var refusedErr *connector.RefusedError
	switch {
	case errors.As(err, &invalidErr):
		return status.Error(codes.InvalidArgument, invalidErr.Message)
	case errors.As(err, &refusedErr):
		log.From(ctx).Info("connector refused", "err", err)
		return status.Error(codes.FailedPrecondition, refusedErr.Message)
	}
	return status.Errorf(codes.Internal, "test connector: %v", err)
}

func connectorName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" || len(name) > maxConnectorNameLength {
		return "", status.Errorf(codes.InvalidArgument, "name must be 1 to %d characters", maxConnectorNameLength)
	}
	return name, nil
}

func sourceFromProto(catalog *connector.Catalog, cfg *foundryv1.ConnectorConfig) (connector.Kind, connector.Source, bool, error) {
	pg := cfg.GetPostgres()
	if pg == nil {
		return nil, connector.Source{}, false, status.Error(codes.InvalidArgument, "a PostgreSQL configuration is required")
	}
	kind, err := catalog.Kind("postgres")
	if err != nil {
		return nil, connector.Source{}, false, err
	}
	settings, err := json.Marshal(databaseSettings(pg))
	return kind, connector.Source{Settings: settings, Secret: pg.GetPassword()}, false, err
}

func databaseSettings(c *foundryv1.DatabaseConnectorConfig) connector.DatabaseSettings {
	d := connector.DatabaseSettings{
		Host: c.GetHost(), Port: int(c.GetPort()), Database: c.GetDatabase(), User: c.GetUser(),
		Schema: c.GetSchema(), Tables: c.GetTables(), DisableTLS: c.GetDisableTls(), CA: c.GetCa(),
		CursorColumns: c.GetCursorColumns(),
	}
	if cdc := c.GetCdc(); cdc != nil {
		d.CDC = &connector.DatabaseCDC{Enabled: cdc.GetEnabled(), Publication: cdc.GetPublication(), ServerID: cdc.GetServerId()}
	}
	return d
}

func configToProto(kind string, settings json.RawMessage) (*foundryv1.ConnectorConfig, error) {
	var database connector.DatabaseSettings
	if err := json.Unmarshal(settings, &database); err != nil {
		return nil, err
	}
	d := &foundryv1.DatabaseConnectorConfig{
		Host: database.Host, Port: int32(database.Port), Database: database.Database, User: database.User,
		Schema: database.Schema, Tables: database.Tables, DisableTls: database.DisableTLS, Ca: database.CA, CursorColumns: database.CursorColumns,
	}
	if database.CDC != nil {
		d.Cdc = &foundryv1.DatabaseCDCConfig{Enabled: database.CDC.Enabled, Publication: database.CDC.Publication, ServerId: database.CDC.ServerID}
	}
	return &foundryv1.ConnectorConfig{Kind: &foundryv1.ConnectorConfig_Postgres{Postgres: d}}, nil
}

func (s *Service) connectorBase(ctx context.Context, c *foundrymodel.Connector) (*foundryv1.Connector, error) {
	cfg, err := configToProto(c.Kind, c.Config)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read connector %s settings: %v", c.ID, err)
	}
	return &foundryv1.Connector{
		Id: c.ID, WorkspaceId: c.WorkspaceID, Kind: c.Kind, Name: c.Name, Config: cfg, SecretHint: c.SecretHint,
		CreatedAt: timestamppb.New(c.CreatedAt), UpdatedAt: timestamppb.New(c.UpdatedAt),
	}, nil
}

func (s *Service) connectorToProto(ctx context.Context, c *foundrymodel.Connector) (*foundryv1.Connector, error) {
	out, err := s.connectorBase(ctx, c)
	if err != nil {
		return nil, err
	}
	plan := s.planOrFree(ctx, c.WorkspaceID)
	src := connector.Source{Settings: c.Config, WorkspaceID: c.WorkspaceID, ConnectorID: c.ID}
	var reader connector.ChangeReader
	var floor time.Duration
	if catalog := s.deps.ConnectorCatalog; catalog != nil {
		if kind, err := catalog.Kind(c.Kind); err == nil {
			reader, _ = kind.(connector.ChangeReader)
			if f, ok := kind.(connector.IntervalFloor); ok {
				floor = f.MinInterval(src)
			}
		}
	}
	out.Schedule, out.CdcStatus = scheduleToProto(c, plan, floor), cdcStatusToProto(c.ChangeCursor)
	tables, err := s.deps.DB.ListConnectorTables(ctx, c.WorkspaceID, c.ID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list connector %s tables: %v", c.ID, err)
	}
	for _, capture := range plan.Sync.Capture {
		src.Captures = append(src.Captures, connector.Capture(capture))
	}
	for _, t := range tables {
		pt, err := syncedTableToProto(t)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "read connector %s table %s: %v", c.ID, t.TableName, err)
		}
		pt.Capture = string(connector.CaptureFull)
		// As in the syncer: a keyless table can't be merged by key, so it is always read in full.
		if reader != nil && len(pt.GetPrimaryKey()) > 0 {
			if capture := reader.Capture(src, t.TableName); plan.Sync.Allows(foundryplan.Capture(capture)) {
				pt.Capture = string(capture)
			}
		}
		out.Tables = append(out.Tables, pt)
	}
	syncs, err := s.deps.DB.ListConnectorSyncs(ctx, c.WorkspaceID, c.ID, 1)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list connector %s syncs: %v", c.ID, err)
	}
	if len(syncs) > 0 {
		if out.LastSync, err = s.syncWithChanges(ctx, syncs[0]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Service) planOrFree(ctx context.Context, workspaceID string) *foundryplan.Plan {
	plan, err := s.workspacePlan(ctx, workspaceID)
	if err != nil {
		return s.foundryCatalog().Free()
	}
	return plan
}

func scheduleToProto(c *foundrymodel.Connector, plan *foundryplan.Plan, floor time.Duration) *foundryv1.ConnectorSchedule {
	out := &foundryv1.ConnectorSchedule{EffectiveEverySeconds: int64(max(plan.Sync.Every, floor) / time.Second)}
	switch choice := c.SyncEverySeconds; {
	case choice == nil:
	case *choice == 0:
		out.EverySeconds, out.EffectiveEverySeconds = -1, 0
	default:
		out.EverySeconds = int64(*choice)
		out.EffectiveEverySeconds = int64(max(time.Duration(*choice)*time.Second, plan.Sync.Shortest, floor) / time.Second)
	}
	if c.NextSyncAt != nil {
		out.NextSyncAt = timestamppb.New(*c.NextSyncAt)
	}
	if c.SchedulePaused != nil {
		out.PausedReason = *c.SchedulePaused
	}
	return out
}

func cdcStatusToProto(cursor json.RawMessage) *foundryv1.ConnectorCDCStatus {
	var c struct {
		CDC *struct {
			Position      string     `json:"position"`
			RetainedBytes int64      `json:"retained_bytes"`
			LastResetAt   *time.Time `json:"last_reset_at"`
			LastReset     string     `json:"last_reset"`
		} `json:"cdc"`
	}
	if len(cursor) == 0 || json.Unmarshal(cursor, &c) != nil || c.CDC == nil {
		return nil
	}
	out := &foundryv1.ConnectorCDCStatus{Position: c.CDC.Position, RetainedBytes: c.CDC.RetainedBytes, LastReset: c.CDC.LastReset}
	if c.CDC.LastResetAt != nil {
		out.LastResetAt = timestamppb.New(*c.CDC.LastResetAt)
	}
	return out
}

func (s *Service) connectorResponse(ctx context.Context, c *foundrymodel.Connector, d *connector.Discovery) (*foundryv1.ConnectorResponse, error) {
	pc, err := s.connectorToProto(ctx, c)
	if err != nil {
		return nil, err
	}
	resp := &foundryv1.ConnectorResponse{Connector: pc}
	if d != nil {
		resp.Discovery = discoveryToProto(*d)
	}
	return resp, nil
}

func discoveryToProto(d connector.Discovery) *foundryv1.ConnectorDiscovery {
	out := &foundryv1.ConnectorDiscovery{MaxBytes: d.MaxBytes, Warnings: d.Warnings}
	for _, u := range d.Unavailable {
		if u.Reason == "" {
			out.Unavailable = append(out.Unavailable, u.Name)
			continue
		}
		out.Unavailable = append(out.Unavailable, u.Name+": "+u.Reason)
	}
	for _, t := range d.Tables {
		pt := &foundryv1.ConnectorTable{Name: t.Name, PrimaryKey: t.PrimaryKey}
		for _, c := range t.Columns {
			pt.Columns = append(pt.Columns, &foundryv1.ConnectorColumn{Name: c.Name, Type: c.Type, Nullable: c.Nullable})
		}
		for _, fk := range t.ForeignKeys {
			pt.ForeignKeys = append(pt.ForeignKeys, &foundryv1.ConnectorForeignKey{
				Column: fk.Column, ReferencedTable: fk.ReferencedTable, ReferencedColumn: fk.ReferencedColumn,
			})
		}
		out.Tables = append(out.Tables, pt)
	}
	return out
}
