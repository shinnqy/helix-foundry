package syncer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/helixdb/helix-foundry/backend/connector"
	"github.com/helixdb/helix-foundry/backend/pkg/id"
	"github.com/helixdb/helix-foundry/backend/pkg/log"
	"github.com/helixdb/helix-foundry/backend/pkg/secretbox"
	foundryplan "github.com/helixdb/helix-foundry/backend/plan"
	"github.com/helixdb/helix-foundry/backend/snapshot"
	foundrystore "github.com/helixdb/helix-foundry/backend/store"
	"github.com/helixdb/helix-foundry/backend/store/model"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Failure is why a sync stopped. Message is written for the customer; Err
// holds the detail for the log. A permanent failure cannot be fixed by retrying.
type Failure struct {
	Message   string
	Permanent bool
	// PlanRequired is a kind the workspace's plan no longer includes; buying
	// the plan again fixes it, so the schedule checks back daily.
	PlanRequired bool
	Err          error
}

func (f *Failure) Error() string {
	if f.Err == nil {
		return f.Message
	}
	return f.Message + ": " + f.Err.Error()
}

func (f *Failure) Unwrap() error { return f.Err }

type store interface {
	WorkspaceDeleting(ctx context.Context, id string) (bool, error)
	GetConnector(ctx context.Context, workspaceID, id string) (*model.Connector, error)
	ListConnectorTables(ctx context.Context, workspaceID, connectorID string) ([]*model.ConnectorTable, error)
	UpsertConnectorTable(ctx context.Context, t *model.ConnectorTable, batch *model.ConnectorChangeBatch, workerID string) error
	TouchConnectorTable(ctx context.Context, connectorID, table, syncID string, reconciled bool, workerID string) error
	PruneConnectorTables(ctx context.Context, workspaceID, connectorID string, keep []string, syncID, workerID string) ([]string, error)
	UpdateConnectorCursor(ctx context.Context, connectorID string, cursor json.RawMessage, syncID, workerID string) error
	ClearConnectorCursor(ctx context.Context, connectorID string, cursor json.RawMessage) error
	ListConnectorChangeBatches(ctx context.Context, workspaceID, syncID string) ([]*model.ConnectorChangeBatch, error)
}

type planReader interface {
	Status(ctx context.Context, workspaceID string) (foundryplan.Status, error)
}

// Syncer copies a connector's tables into snapshots.
type Syncer struct {
	DB      store
	Catalog *connector.Catalog
	Keys    *secretbox.Keyring
	// Plans is nil when the deployment sells no Foundry plan; every workspace is then Free.
	Plans       planReader
	PlanCatalog *foundryplan.Catalog
	Snapshots   snapshot.Store
	MaxRows     int64
	// MaxBytes caps a table's snapshot, uncompressed.
	MaxBytes int64
	TempDir  string
	Now      func() time.Time
}

// sourceSnapshots counts the full reads of a connector.SnapshotKind that
// finished (readTables).
var sourceSnapshots = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "helix_foundry_sync_source_snapshots_total",
	Help: "Finished full reads of two or more tables by a kind that reads them at one snapshot of its source, by kind and outcome: " +
		"one (every table at it), unavailable (the source took no snapshot; every table at a moment of its own) " +
		"or resumed (a retry kept the tables an earlier attempt wrote and read the rest a table at a time).",
}, []string{"kind", "outcome"})

// Result is what a sync did, for the worker to schedule the next one.
type Result struct {
	Rows int64
	// StoredRows are the rows the connector's tables held as the sync began,
	// once it read them; 0 when it stopped before. An event source's
	// spacing grows with them when its sync fails, since a sync that failed
	// part way wrote fewer rows than the merge it may have run read.
	StoredRows int64
	// Plan is the plan the sync ran under; nil when it stopped before reading it.
	Plan *foundryplan.Plan
	// Mode is how the sync read: changes when it followed its tables' changes.
	Mode model.ConnectorSyncMode
	// Changed are the tables whose content the sync changed.
	Changed []string
	// SyncEverySeconds is the connector's own interval: nil the plan's, 0 manual only.
	SyncEverySeconds *int
	// MinEvery is the kind's own floor on the interval under these settings; 0 when it has none.
	MinEvery time.Duration
}

func (s *Syncer) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// releaseTimeout bounds giving back what a failed first read took, which dials the source.
const releaseTimeout = 30 * time.Second

// Run opens the stored credential and synchronizes one PostgreSQL connector.
func (s *Syncer) Run(ctx context.Context, sync *model.ConnectorSync) (res Result, err error) {
	deleting, err := s.DB.WorkspaceDeleting(ctx, sync.WorkspaceID)
	if errors.Is(err, foundrystore.ErrNotFound) || err == nil && deleting {
		return res, &Failure{Message: "the workspace was deleted", Permanent: true}
	}
	if err != nil {
		return res, retryable(fmt.Errorf("load workspace: %w", err))
	}
	c, err := s.DB.GetConnector(ctx, sync.WorkspaceID, sync.ConnectorID)
	if errors.Is(err, foundrystore.ErrNotFound) {
		return res, &Failure{Message: "the connector was deleted", Permanent: true}
	}
	if err != nil {
		return res, retryable(fmt.Errorf("load connector: %w", err))
	}
	res.SyncEverySeconds = c.SyncEverySeconds
	kind, err := s.Catalog.Kind(c.Kind)
	if err != nil {
		return res, &Failure{Message: "this connector kind is no longer supported", Permanent: true, Err: err}
	}
	if floor, ok := kind.(connector.IntervalFloor); ok {
		res.MinEvery = floor.MinInterval(connector.Source{Settings: c.Config, WorkspaceID: c.WorkspaceID, ConnectorID: c.ID})
	}
	plan, err := s.plan(ctx, c.WorkspaceID, kind)
	if err != nil {
		return res, err
	}
	res.Plan = plan
	credentials := s.credentials()
	src, err := credentials.Source(ctx, c)
	if err != nil {
		return res, retryable(err)
	}
	src.ForSync = true
	// A first full read whose Start took a slot, and that then fails for good,
	// stores no cursor: no later sync or release tick would know to drop it.
	if releaser, ok := kind.(connector.Releaser); ok && c.ChangeCursor == nil {
		defer func() {
			var failure *Failure
			if !errors.As(err, &failure) || !failure.Permanent {
				return
			}
			releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
			defer cancel()
			if rerr := releaser.Release(releaseCtx, src, nil); rerr != nil {
				log.From(ctx).Warn("release after a failed first read failed", "connector", c.ID, "err", rerr)
			}
		}()
	}
	for _, capture := range plan.Sync.Capture {
		src.Captures = append(src.Captures, connector.Capture(capture))
	}
	return s.read(ctx, sync, c, kind, plan, &src, res)
}

// read discovers tables, publishes snapshots or changes, and saves the cursor under the sync's lease.
func (s *Syncer) read(ctx context.Context, sync *model.ConnectorSync, c *model.Connector, kind connector.Kind,
	plan *foundryplan.Plan, src *connector.Source, res Result) (Result, error) {
	discovery, err := kind.Discover(ctx, *src)
	if err != nil {
		return res, classify(err)
	}
	// Discovery may correct a setting, such as a bucket's region, for this
	// sync only: the next test or edit stores it.
	if discovery.Settings != nil {
		src.Settings = discovery.Settings
	}
	stored, err := s.DB.ListConnectorTables(ctx, c.WorkspaceID, c.ID)
	if err != nil {
		return res, retryable(fmt.Errorf("list connector tables: %w", err))
	}
	previous := map[string]*model.ConnectorTable{}
	for _, t := range stored {
		previous[t.TableName] = t
		res.StoredRows += t.RowCount
	}
	choice := tableChoice(c.Config)
	for _, u := range discovery.Unavailable {
		if _, wasSynced := previous[u.Name]; slices.Contains(choice, u.Name) || len(choice) == 0 && wasSynced {
			reason := u.Reason
			if reason == "" {
				reason = "the connection cannot read it"
			}
			return res, &Failure{Message: fmt.Sprintf("table %s can't be synced: %s", u.Name, reason), Permanent: true}
		}
	}
	tables := selected(discovery, choice)
	r := &run{s: s, sync: sync, kind: kind, src: *src, previous: previous}
	// An earlier attempt's changes still owe their refreshes, though this
	// attempt keeps those tables or finds nothing new in them.
	if sync.Attempts > 1 {
		batches, err := s.DB.ListConnectorChangeBatches(ctx, c.WorkspaceID, sync.ID)
		if err != nil {
			return res, retryable(fmt.Errorf("list earlier attempts' changes: %w", err))
		}
		for _, b := range batches {
			if b.Kind != model.ConnectorDropBatch && !slices.Contains(r.earlier, b.TableName) {
				r.earlier = append(r.earlier, b.TableName)
			}
		}
	}
	res.Mode = model.ConnectorSyncFull
	if err := r.readTables(ctx, *src, tables, nil); err != nil {
		return r.result(res), err
	}
	var cursor json.RawMessage
	if _, err := s.DB.PruneConnectorTables(ctx, c.WorkspaceID, c.ID, r.synced, sync.ID, leaseOwner(sync)); err != nil {
		return r.result(res), published(err, "drop unselected tables")
	}
	// A connector that stops following changes gives back what it held, such as a replication slot.
	if cursor == nil && c.ChangeCursor != nil {
		if releaser, ok := kind.(connector.Releaser); ok {
			if err := releaser.Release(ctx, *src, c.ChangeCursor); err != nil {
				return r.result(res), classify(err)
			}
		}
	}
	if err := s.DB.UpdateConnectorCursor(ctx, c.ID, cursor, sync.ID, leaseOwner(sync)); err != nil {
		return r.result(res), published(err, "store the change cursor")
	}
	return r.result(res), nil
}

func (s *Syncer) credentials() Credentials {
	return Credentials{Keys: s.Keys}
}

// accountFailure is why a signed-in connector's sync stopped when its
// credential failed. A broken account fails for good, in its reason's words;
// one the broker found broken is recorded so at the generation the sync
// asked with, so the schedule, Sync now and every retry refuse it until
// someone signs it in again. If the connector was signed in again since the
// sync asked, nothing breaks, and the sync retries with the new account. A
// broker that can't be reached, or none, is a refusal that is retried, never
// a permanent failure, which would pause the connector for good.
// Release gives back what a connector's change cursor holds on its source,
// such as a replication slot, then forgets the cursor. The sync worker calls
// it for connectors no sync will read again.
func (s *Syncer) Release(ctx context.Context, c *model.Connector) error {
	kind, err := s.Catalog.Kind(c.Kind)
	if err != nil {
		return err
	}
	if releaser, ok := kind.(connector.Releaser); ok {
		secret, err := s.Keys.Open(c.SecretCiphertext, c.SecretKeyID, connector.SecretContext(c.ID))
		if err != nil {
			return fmt.Errorf("open connector %s credential: %w", c.ID, err)
		}
		src := connector.Source{Settings: c.Config, Secret: string(secret), WorkspaceID: c.WorkspaceID, ConnectorID: c.ID}
		if err := releaser.Release(ctx, src, c.ChangeCursor); err != nil {
			return fmt.Errorf("release connector %s: %w", c.ID, err)
		}
	}
	return s.DB.ClearConnectorCursor(ctx, c.ID, c.ChangeCursor)
}

// ReleaserKinds are the catalog's kinds that hold something on their source between syncs.
func (s *Syncer) ReleaserKinds() []string {
	var kinds []string
	for _, k := range s.Catalog.Kinds() {
		if _, ok := k.(connector.Releaser); ok {
			kinds = append(kinds, k.Name())
		}
	}
	return kinds
}

// plan reads the workspace's plan and refuses a kind it doesn't include. An
// Autumn outage runs a kind Free includes on Free's rules, so it never stops
// a Free connector, and retries any other.
func (s *Syncer) plan(ctx context.Context, workspaceID string, kind connector.Kind) (*foundryplan.Plan, error) {
	free := s.PlanCatalog.Free()
	plan := free
	if s.Plans != nil {
		status, err := s.Plans.Status(ctx, workspaceID)
		switch {
		case err != nil && free.Includes(kind.Name()):
		case err != nil:
			return nil, retryable(fmt.Errorf("read foundry plan: %w", err))
		default:
			plan = status.Plan
		}
	}
	if plan.Includes(kind.Name()) {
		return plan, nil
	}
	needed := "a plan this installation does not sell"
	if lowest := s.PlanCatalog.LowestWith(kind.Name()); lowest != nil {
		needed = "Foundry " + lowest.DisplayName
	}
	return nil, &Failure{Message: "this connector needs " + needed, Permanent: true, PlanRequired: true}
}

// run is one attempt's state: what it read, and the tables it wrote.
type run struct {
	s        *Syncer
	sync     *model.ConnectorSync
	kind     connector.Kind
	src      connector.Source
	previous map[string]*model.ConnectorTable
	rows     int64
	synced   []string
	changed  []string
	// earlier are the tables an earlier attempt of this sync changed.
	earlier []string
}

func (r *run) result(res Result) Result {
	res.Rows, res.Changed = r.rows, slices.Clone(r.changed)
	for _, t := range r.earlier {
		if !slices.Contains(res.Changed, t) {
			res.Changed = append(res.Changed, t)
		}
	}
	return res
}

// done reports a table this sync already wrote on an earlier attempt, which
// is not read again. A followed table is always read again: this attempt's
// cursor is later than the one the earlier attempt read up to, so skipping
// it would lose the changes in between. A table of a read at one snapshot
// of its source is kept too, though it shows the earlier attempt's moment
// rather than the rest's (readTables).
func (r *run) done(table string, followed bool) bool {
	if p := r.previous[table]; !followed && p != nil && p.SyncID == r.sync.ID {
		r.keep(p)
		return true
	}
	return false
}

// keep counts a table whose snapshot stays as it is.
func (r *run) keep(p *model.ConnectorTable) {
	r.rows += p.RowCount
	r.synced = append(r.synced, p.TableName)
}

// readTables publishes the selected tables, resuming a partial attempt.
func (r *run) readTables(ctx context.Context, src connector.Source, tables []connector.Table, followed map[string]bool) (err error) {
	for _, table := range tables {
		if !r.done(table.Name, followed[table.Name]) {
			if err := r.fullTable(ctx, src, table); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *run) limitFailure(table string, err error) error {
	switch {
	case errors.Is(err, snapshot.ErrRowLimit):
		return &Failure{Message: fmt.Sprintf("table %s has more than %d rows; choose fewer tables", table, r.s.MaxRows), Permanent: true, Err: err}
	case errors.Is(err, snapshot.ErrByteLimit):
		return &Failure{Message: fmt.Sprintf("table %s holds more than %s, the most one table may hold", table, connector.FormatBytes(r.s.MaxBytes)),
			Permanent: true, Err: err}
	}
	return nil
}

// readFailure distinguishes output limits from connector errors.
func (r *run) readFailure(table string, err error) error {
	if limit := r.limitFailure(table, err); limit != nil {
		return limit
	}
	if err != nil {
		return classify(err)
	}
	return nil
}

// fullTable reads one table into a temporary snapshot and publishes it.
func (r *run) fullTable(ctx context.Context, src connector.Source, table connector.Table) error {
	s := r.s
	w, err := snapshot.NewWriter(s.TempDir, s.MaxRows, s.MaxBytes)
	if err != nil {
		return retryable(err)
	}
	defer func() { _ = w.Close() }() // best-effort: removes the temp file
	written, err := r.kind.Sync(ctx, src, table, w)
	if err := r.readFailure(table.Name, err); err != nil {
		return err
	}
	return r.publishFull(ctx, table, written, w)
}

// publishFull records the rows, schema and digest of a full table read.
func (r *run) publishFull(ctx context.Context, table, written connector.Table, w *snapshot.Writer) error {
	s := r.s
	pairs, err := w.Hash(written.PrimaryKey)
	if err != nil {
		return retryable(fmt.Errorf("hash table %s: %w", table.Name, err))
	}
	digest := snapshot.Digest(pairs, len(written.PrimaryKey) > 0)
	// The kind's own columns win; a source known only from its rows has the writer's.
	columns := written.Columns
	if len(columns) == 0 {
		for _, name := range w.Columns() {
			columns = append(columns, connector.Column{Name: name})
		}
	}
	reconciled := s.now()
	row := &model.ConnectorTable{
		ID: id.New(), ConnectorID: r.sync.ConnectorID, WorkspaceID: r.sync.WorkspaceID, TableName: table.Name,
		Columns: jsonArray(columns), PrimaryKey: jsonArray(written.PrimaryKey), ForeignKeys: jsonArray(written.ForeignKeys),
		RowCount: w.Rows(), SyncID: r.sync.ID, SyncedAt: reconciled, ContentDigest: digest, ReconciledAt: &reconciled,
	}
	batch := r.batch(table.Name, model.ConnectorReplaceBatch)
	batch.Inserts = w.Rows()
	return r.publish(ctx, row, w, batch)
}

func (r *run) batch(table string, kind model.ConnectorChangeKind) *model.ConnectorChangeBatch {
	return &model.ConnectorChangeBatch{ID: id.New(), WorkspaceID: r.sync.WorkspaceID, ConnectorID: r.sync.ConnectorID,
		TableName: table, SyncID: r.sync.ID, Kind: kind}
}

// publish uploads a table's new snapshot and its batch file, then points
// connector_tables at them with the batch recorded in the same write. A nil
// batch is a snapshot whose rows moved without changing.
func (r *run) publish(ctx context.Context, row *model.ConnectorTable, w *snapshot.Writer, batch *model.ConnectorChangeBatch) error {
	s := r.s
	row.S3Key = snapshot.Key(r.sync.WorkspaceID, r.sync.ConnectorID, row.TableName, id.New())
	if err := w.Upload(ctx, s.Snapshots, row.S3Key); err != nil {
		return retryable(err)
	}
	if err := s.DB.UpsertConnectorTable(ctx, row, batch, leaseOwner(r.sync)); err != nil {
		_ = s.Snapshots.Delete(ctx, row.S3Key) // best-effort: nothing points at it
		return published(err, "record table "+row.TableName)
	}
	r.rows += row.RowCount
	r.synced = append(r.synced, row.TableName)
	if batch != nil {
		r.changed = append(r.changed, row.TableName)
	}
	return nil
}

func leaseOwner(sync *model.ConnectorSync) string {
	if sync.LeaseOwner == nil {
		return ""
	}
	return *sync.LeaseOwner
}

func retryable(err error) error {
	return &Failure{Message: "the sync failed; Helix will retry", Err: err}
}

// published classifies a failed connector_tables write; a lost lease means
// another attempt owns the sync now, and this one's result is dropped.
func published(err error, what string) error {
	if errors.Is(err, foundrystore.ErrNotFound) {
		return retryable(fmt.Errorf("%s: lease lost", what))
	}
	return retryable(fmt.Errorf("%s: %w", what, err))
}

// tableChoice is the settings' chosen tables; none means every table.
func tableChoice(settings json.RawMessage) []string {
	var choice struct {
		Tables []string `json:"tables"`
	}
	_ = json.Unmarshal(settings, &choice) // settings without a choice sync every table
	return choice.Tables
}

// selected is the discovered tables, narrowed to the choice when there is one.
func selected(d connector.Discovery, choice []string) []connector.Table {
	if len(choice) == 0 {
		return d.Tables
	}
	var out []connector.Table
	for _, t := range d.Tables {
		if slices.Contains(choice, t.Name) {
			out = append(out, t)
		}
	}
	return out
}

// classify gives a connector error its customer message. A refusal can be a
// blip or a revoked key, so it is retried until attempts run out.
func classify(err error) error {
	var invalidErr *connector.InvalidError
	var refusedErr *connector.RefusedError
	switch {
	case errors.As(err, &invalidErr):
		return &Failure{Message: invalidErr.Message, Permanent: true, Err: err}
	case errors.As(err, &refusedErr):
		return &Failure{Message: refusedErr.Message, Err: err}
	case errors.Is(err, context.DeadlineExceeded):
		return &Failure{Message: "the sync took too long; Helix will retry", Err: err}
	}
	return retryable(err)
}

// jsonArray encodes a slice, nil as []. The connector package's plain structs cannot fail to encode.
func jsonArray[T any](items []T) json.RawMessage {
	if items == nil {
		items = []T{}
	}
	b, err := json.Marshal(items)
	if err != nil {
		panic(err)
	}
	return b
}
