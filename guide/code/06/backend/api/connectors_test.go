package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	foundrystore "github.com/helixdb/helix-foundry/backend/store"
	foundrymodel "github.com/helixdb/helix-foundry/backend/store/model"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"

	"github.com/helixdb/helix-foundry/backend/connector"
	foundryv1 "github.com/helixdb/helix-foundry/backend/pb/gen/go/helix/foundry/v1"
	"github.com/helixdb/helix-foundry/backend/pkg/secretbox"
	"github.com/helixdb/helix-foundry/backend/ports"
)

// connectorStore keeps connectors in memory, scoped by workspace like the MySQL provider.
type connectorStore struct {
	foundrystore.Unimplemented
	rows    map[string]*foundrymodel.Connector
	syncs   []*foundrymodel.ConnectorSync
	tables  []*foundrymodel.ConnectorTable
	batches []*foundrymodel.ConnectorChangeBatch
}

func (s *connectorStore) ListConnectorChangeBatches(_ context.Context, workspaceID, syncID string) ([]*foundrymodel.ConnectorChangeBatch, error) {
	var out []*foundrymodel.ConnectorChangeBatch
	for _, b := range s.batches {
		if b.WorkspaceID == workspaceID && b.SyncID == syncID {
			out = append(out, b)
		}
	}
	return out, nil
}

func (s *connectorStore) EnqueueConnectorSync(_ context.Context, sync *foundrymodel.ConnectorSync) error {
	for _, existing := range s.syncs {
		if existing.ConnectorID == sync.ConnectorID && (existing.Status == foundrymodel.ConnectorSyncQueued || existing.Status == foundrymodel.ConnectorSyncRunning) {
			return foundrystore.ErrConflict
		}
	}
	copied := *sync
	copied.Status, copied.CreatedAt, copied.NextAttemptAt = foundrymodel.ConnectorSyncQueued, time.Now(), time.Now()
	s.syncs = append(s.syncs, &copied)
	return nil
}

func (s *connectorStore) GetConnectorSync(_ context.Context, workspaceID, id string) (*foundrymodel.ConnectorSync, error) {
	for _, sync := range s.syncs {
		if sync.ID == id && sync.WorkspaceID == workspaceID {
			return sync, nil
		}
	}
	return nil, foundrystore.ErrNotFound
}

func (s *connectorStore) GetActiveConnectorSync(_ context.Context, workspaceID, connectorID string) (*foundrymodel.ConnectorSync, error) {
	for _, sync := range s.syncs {
		if sync.ConnectorID == connectorID && sync.WorkspaceID == workspaceID &&
			(sync.Status == foundrymodel.ConnectorSyncQueued || sync.Status == foundrymodel.ConnectorSyncRunning) {
			return sync, nil
		}
	}
	return nil, foundrystore.ErrNotFound
}

func (s *connectorStore) ListConnectorSyncs(_ context.Context, workspaceID, connectorID string, limit int) ([]*foundrymodel.ConnectorSync, error) {
	var out []*foundrymodel.ConnectorSync
	for i := len(s.syncs) - 1; i >= 0 && len(out) < limit; i-- {
		if s.syncs[i].ConnectorID == connectorID && s.syncs[i].WorkspaceID == workspaceID {
			out = append(out, s.syncs[i])
		}
	}
	return out, nil
}

func (s *connectorStore) ListConnectorTables(_ context.Context, workspaceID, connectorID string) ([]*foundrymodel.ConnectorTable, error) {
	var out []*foundrymodel.ConnectorTable
	for _, t := range s.tables {
		if t.ConnectorID == connectorID && t.WorkspaceID == workspaceID {
			out = append(out, t)
		}
	}
	return out, nil
}

func (s *connectorStore) DeleteConnector(_ context.Context, workspaceID, id string) error {
	c, ok := s.rows[id]
	if !ok || c.WorkspaceID != workspaceID {
		return foundrystore.ErrNotFound
	}
	delete(s.rows, id)
	return nil
}

func (s *connectorStore) CreateConnector(_ context.Context, c *foundrymodel.Connector) error {
	copied := *c
	copied.CreatedAt, copied.UpdatedAt = time.Now(), time.Now()
	s.rows[c.ID] = &copied
	return nil
}

func (s *connectorStore) GetConnector(_ context.Context, workspaceID, id string) (*foundrymodel.Connector, error) {
	c, ok := s.rows[id]
	if !ok || c.WorkspaceID != workspaceID {
		return nil, foundrystore.ErrNotFound
	}
	copied := *c
	return &copied, nil
}

func (s *connectorStore) UpdateConnector(_ context.Context, workspaceID, id string, u foundrymodel.ConnectorUpdate) error {
	c, ok := s.rows[id]
	if !ok || c.WorkspaceID != workspaceID {
		return foundrystore.ErrNotFound
	}
	if u.Name != nil {
		c.Name = *u.Name
	}
	if u.Config != nil {
		c.Config, c.SecretCiphertext, c.SecretKeyID, c.SecretHint = u.Config, u.SecretCiphertext, u.SecretKeyID, u.SecretHint
	}
	if u.Schedule != nil {
		c.SyncEverySeconds, c.NextSyncAt, c.SchedulePaused = u.Schedule.SyncEverySeconds, u.Schedule.NextSyncAt, nil
	}
	return nil
}

// stripeStub answers every Stripe probe with 200, or 401 when reject is set,
// and records the keys it was called with.
type stripeStub struct {
	mu     sync.Mutex
	reject bool
	keys   []string
}

func newStripeStub(t *testing.T) (*stripeStub, string) {
	t.Helper()
	stub := &stripeStub{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stub.mu.Lock()
		defer stub.mu.Unlock()
		stub.keys = append(stub.keys, r.Header.Get("Authorization"))
		if stub.reject {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"data":[]}`))
	}))
	t.Cleanup(server.Close)
	return stub, server.URL
}

func connectorService(t *testing.T, stripeURL string, plans ports.Plans) (*Service, *connectorStore, *secretbox.Keyring) {
	t.Helper()
	keyring, err := secretbox.NewKeyring("k1", map[string][]byte{"k1": bytes.Repeat([]byte{7}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	endpoints := connector.DefaultEndpoints()
	endpoints.Stripe = stripeURL
	var kinds []connector.Kind
	for _, k := range connector.NewCatalog(endpoints, connector.Guard{AllowPrivate: true}, connector.S3Options{}, connector.EventsOptions{}).Kinds() {
		if k.Name() == "mysql" {
			k = offlineKind{k}
		}
		kinds = append(kinds, k)
	}
	store := &connectorStore{rows: map[string]*foundrymodel.Connector{}}
	return &Service{deps: &runtimeDeps{
		DB: store, Plans: plans, ConnectorKeys: keyring, ConnectorCatalog: connector.NewCatalogOf(kinds...),
	}}, store, keyring
}

// offlineKind discovers one orders table without dialing, so the RPC tests need no database.
type offlineKind struct{ connector.Kind }

func (offlineKind) Discover(context.Context, connector.Source) (connector.Discovery, error) {
	return connector.Discovery{Tables: []connector.Table{{Name: "orders", PrimaryKey: []string{"id"}}}}, nil
}

func (k offlineKind) Target(settings json.RawMessage) (string, error) {
	return target(k.Kind, settings)
}

// target is the wrapped kind's Target, which embedding the Kind interface hides.
func target(k connector.Kind, settings json.RawMessage) (string, error) {
	if t, ok := k.(connector.Targeted); ok {
		return t.Target(settings)
	}
	return "", nil
}

func stripeConfig(key string) *foundryv1.ConnectorConfig {
	return &foundryv1.ConnectorConfig{Kind: &foundryv1.ConnectorConfig_Stripe{Stripe: &foundryv1.StripeConnectorConfig{ApiKey: key}}}
}

func mysqlConfig(password string) *foundryv1.ConnectorConfig {
	return &foundryv1.ConnectorConfig{Kind: &foundryv1.ConnectorConfig_Mysql{Mysql: &foundryv1.DatabaseConnectorConfig{
		Host: "127.0.0.1", Port: 3307, Database: "helix_provision_test", User: "helix", Password: password, DisableTls: true,
	}}}
}

var (
	freePlan = &stubFoundryPlans{}
	proPlan  = &stubFoundryPlans{status: held("pro")}
)

// releasingKind is a kind that holds something on its source, recording the
// settings, credential and cursor each Release ran with; err fails it.
type releasingKind struct {
	connector.Kind
	err      error
	released []string
}

func (k *releasingKind) Release(_ context.Context, src connector.Source, cursor json.RawMessage) error {
	if k.err != nil {
		return k.err
	}
	var s connector.DatabaseSettings
	_ = json.Unmarshal(src.Settings, &s) // written by Prepare
	k.released = append(k.released, s.Database+"|"+src.Secret+"|"+string(cursor))
	return nil
}

func (k *releasingKind) Target(settings json.RawMessage) (string, error) {
	return target(k.Kind, settings)
}

func foundryReason(err error) string {
	for _, d := range status.Convert(err).Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}
	return ""
}

// Key-only kinds store no settings, and the config rebuilt from them names the
// kind without the key.

// An API source's description and text field reach the kind only when the
// request carries them, so an update that leaves one out stores nothing over
// it; "" is carried, and clears it.

// Granola's one setting, transcripts, is stored only when on, so a
// connector made before it existed reads as off.

// Slack's one setting, history_days, is stored with its default applied,
// so a connector made without one reads back as keeping 90 days.

// Google's settings store the user in lower case and its days of past
// events, 90 unless chosen; the config rebuilt from them carries no key.

// A source's reason follows the object's name; SaaS objects have none.

// Databuddy's settings store its websites and days of history, 90 unless
// chosen; the config rebuilt from them carries no key.
