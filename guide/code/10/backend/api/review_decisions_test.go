package api

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	foundrystore "github.com/helixdb/helix-foundry/backend/store"
	foundrymodel "github.com/helixdb/helix-foundry/backend/store/model"

	"github.com/helixdb/helix-foundry/backend/ontologyagent"
	foundryv1 "github.com/helixdb/helix-foundry/backend/pb/gen/go/helix/foundry/v1"
	"github.com/helixdb/helix-foundry/backend/ports"
)

type decisionStore struct {
	foundrystore.Unimplemented
	ontology *foundrymodel.FoundryOntology
	load     *foundrymodel.FoundryLoad
	version  *foundrymodel.OntologyVersion
	rows     []*foundrymodel.FoundryReviewDecision
	saved    []*foundrymodel.FoundryReviewDecision
	saveErr  error
	deleted  string
	// releasedTo is the load SettleFoundryReleases or SettleFoundryValue
	// applied its decisions to, or SettleFoundryBoundResolve read its review
	// from, and resends the resend jobs they and
	// DeleteFoundryReviewDecision were handed; rejectedOn is the load
	// SettleFoundryReject read its review from; applied is what
	// ListFoundryDecisionsApplied answers.
	releasedTo string
	rejectedOn string
	resends    []*foundrymodel.FoundryGraphJob
	applied    map[string]foundrymodel.FoundryDecisionApplied
	// labels are what SaveFoundryReviewLabel kept, labelErr what it fails
	// with.
	labels   []*foundrymodel.FoundryReviewLabel
	labelErr error
	// firstApprover, when set, is who SettleFoundryReleases says approved
	// the statement first, as the store keeps them.
	firstApprover string
	// asking is the documents SettleFoundryResolve was handed besides its
	// own, and askingReviews what the read of a name's reviews answers.
	asking        []string
	askingReviews string
}

func (s *decisionStore) GetFoundryOntology(_ context.Context, ws, id string) (*foundrymodel.FoundryOntology, error) {
	if s.ontology.WorkspaceID != ws || s.ontology.ID != id {
		return nil, foundrystore.ErrNotFound
	}
	return s.ontology, nil
}
func (s *decisionStore) GetFoundryLoad(_ context.Context, o, id string) (*foundrymodel.FoundryLoad, error) {
	if s.load == nil || o != s.ontology.ID || id != s.load.ID {
		return nil, foundrystore.ErrNotFound
	}
	return s.load, nil
}
func (s *decisionStore) GetOntologyVersion(_ context.Context, o, id string) (*foundrymodel.OntologyVersion, error) {
	if o != s.ontology.ID || id != s.version.ID {
		return nil, foundrystore.ErrNotFound
	}
	return s.version, nil
}

// SettleFoundryBoundResolve saves d for the next load: the load it was read
// from is current here.
func (s *decisionStore) SettleFoundryBoundResolve(_ context.Context, ws, load string, d *foundrymodel.FoundryReviewDecision,
	_ *foundrymodel.FoundryGraphJob) (bool, error) {
	if ws != s.ontology.WorkspaceID {
		return false, foundrystore.ErrNotFound
	}
	if s.saveErr != nil {
		return false, s.saveErr
	}
	d.DecidedAt = time.Now()
	s.saved, s.releasedTo = append(s.saved, d), load
	return false, nil
}
func (s *decisionStore) SettleFoundryResolve(_ context.Context, ws, load string, d *foundrymodel.FoundryReviewDecision, docs []string,
	resend *foundrymodel.FoundryGraphJob) (bool, error) {
	if ws != s.ontology.WorkspaceID {
		return false, foundrystore.ErrNotFound
	}
	if s.saveErr != nil {
		return false, s.saveErr
	}
	d.DecidedAt = time.Now()
	d.Applied = &foundrymodel.FoundryDecisionApplied{Status: foundrymodel.FoundryReleasePending}
	s.saved, s.releasedTo, s.resends, s.asking = append(s.saved, d), load, append(s.resends, resend), docs
	return true, nil
}
func (s *decisionStore) SettleFoundryReleases(_ context.Context, ws, load string, ds []*foundrymodel.FoundryReviewDecision,
	resend *foundrymodel.FoundryGraphJob) (bool, error) {
	if ws != s.ontology.WorkspaceID {
		return false, foundrystore.ErrNotFound
	}
	if s.saveErr != nil {
		return false, s.saveErr
	}
	for _, d := range ds {
		d.DecidedAt = time.Now()
		d.Applied = &foundrymodel.FoundryDecisionApplied{Status: foundrymodel.FoundryReleasePending}
		if s.firstApprover != "" {
			d.DecidedByUserID, d.Drawn = s.firstApprover, nil
		}
	}
	s.saved, s.releasedTo, s.resends = append(s.saved, ds...), load, append(s.resends, resend)
	return true, nil
}
func (s *decisionStore) SettleFoundryValue(_ context.Context, ws, load string, d *foundrymodel.FoundryReviewDecision,
	resend *foundrymodel.FoundryGraphJob) (bool, error) {
	if ws != s.ontology.WorkspaceID {
		return false, foundrystore.ErrNotFound
	}
	if s.saveErr != nil {
		return false, s.saveErr
	}
	d.DecidedAt = time.Now()
	d.Applied = &foundrymodel.FoundryDecisionApplied{Status: foundrymodel.FoundryReleasePending}
	s.saved, s.releasedTo, s.resends = append(s.saved, d), load, append(s.resends, resend)
	return true, nil
}
func (s *decisionStore) SettleFoundryReject(_ context.Context, ws, load string, d *foundrymodel.FoundryReviewDecision) error {
	if ws != s.ontology.WorkspaceID {
		return foundrystore.ErrNotFound
	}
	if s.saveErr != nil {
		return s.saveErr
	}
	d.DecidedAt = time.Now()
	s.saved, s.rejectedOn = append(s.saved, d), load
	return nil
}
func (s *decisionStore) ListFoundryDecisionsApplied(_ context.Context, o string, ids []string) (map[string]foundrymodel.FoundryDecisionApplied, error) {
	if o != s.ontology.ID {
		panic("wrong ontology")
	}
	return s.applied, nil
}
func (s *decisionStore) ListFoundryShownDecisions(_ context.Context, o, after string, limit int) ([]*foundrymodel.FoundryReviewDecision, error) {
	if o != s.ontology.ID {
		panic("wrong ontology")
	}
	return s.rows, nil
}

// ListFoundryReviewDecisions lists the saved decisions alone: no withdraw.
func (s *decisionStore) ListFoundryReviewDecisions(_ context.Context, o, after string, docs []string, limit int) ([]*foundrymodel.FoundryReviewDecision, error) {
	if o != s.ontology.ID {
		panic("wrong ontology")
	}
	var saved []*foundrymodel.FoundryReviewDecision
	for _, d := range s.rows {
		if d.Kind != foundrymodel.FoundryReviewWithdraw {
			saved = append(saved, d)
		}
	}
	return saved, nil
}
func (s *decisionStore) DeleteFoundryReviewDecision(_ context.Context, ws, o, id string, resend *foundrymodel.FoundryGraphJob) error {
	if ws != s.ontology.WorkspaceID || o != s.ontology.ID {
		panic("wrong ontology")
	}
	if id == "missing" {
		return foundrystore.ErrNotFound
	}
	s.deleted, s.resends = id, append(s.resends, resend)
	return nil
}

// graphFunc is a ports.GraphReader of one function.
type graphFunc func(ctx context.Context, tenantID string, query []byte) (int, []byte, error)

func (f graphFunc) ReadQuery(ctx context.Context, tenantID string, query []byte) (int, []byte, error) {
	return f(ctx, tenantID, query)
}

// reviewer is user-a, who settles the reviews of workspace-a.
var reviewer = ports.Actor{Source: ports.SourceUser, UserID: "user-a"}

// reviewService has workspace-a's ontology o, loaded into tenant-a, whose
// graph answers review to the first read and finds customer-1 after.
func reviewService(t *testing.T, review string) (*Service, *decisionStore, *[]string) {
	t.Helper()
	queries := []string{}
	current := "load-1"
	def, _ := json.Marshal(ontologyagent.Definition{OntologyTOML: "[types.Customer]\nkey = [\"id\"]\nprops = { name = \"string\", amount = \"float\" }\n" +
		"[links.promised_to]\nfrom = \"Commitment\"\nto = \"Account\"\ncardinality = \"one\"\n" +
		"[links.partner_of]\nfrom = \"Account\"\nto = \"Account\"\n"})
	db := &decisionStore{ontology: &foundrymodel.FoundryOntology{ID: "o", WorkspaceID: "workspace-a", TenantID: "tenant-a", CurrentLoadID: &current}, load: &foundrymodel.FoundryLoad{ID: current, VersionID: "v", Status: foundrymodel.FoundryLoadReady}, version: &foundrymodel.OntologyVersion{ID: "v", Definition: def}}
	graph := graphFunc(func(ctx context.Context, tenantID string, query []byte) (int, []byte, error) {
		queries = append(queries, string(query))
		if tenantID != "tenant-a" {
			t.Errorf("wrong tenant: %s", tenantID)
		}
		if a, _ := ports.ActorFrom(ctx); a.UserID != reviewer.UserID {
			t.Errorf("read as %+v, not the reviewer", a)
		}
		response := review
		switch {
		case strings.Contains(string(query), `"properties":["doc_id","reason","entity_key"]`):
			response = cmp.Or(db.askingReviews, `{"items":[]}`)
		case len(queries) > 1:
			response = `{"items":[{"entity_key":"customer-1"}]}`
		}
		return 200, []byte(response), nil
	})
	return &Service{deps: &runtimeDeps{DB: db, Graph: graph}}, db, &queries
}

func resolveChoice(key string) *foundryv1.FoundryReviewChoice {
	return &foundryv1.FoundryReviewChoice{Choice: &foundryv1.FoundryReviewChoice_Resolve{Resolve: &foundryv1.FoundryResolveChoice{Target: &foundryv1.FoundryResolveChoice_EntityKey{EntityKey: key}}}}
}
func noneChoice() *foundryv1.FoundryReviewChoice {
	return &foundryv1.FoundryReviewChoice{Choice: &foundryv1.FoundryReviewChoice_Resolve{Resolve: &foundryv1.FoundryResolveChoice{Target: &foundryv1.FoundryResolveChoice_NotInData{NotInData: true}}}}
}
func propChoice(v *foundryv1.FoundryPropValue) *foundryv1.FoundryReviewChoice {
	return &foundryv1.FoundryReviewChoice{Choice: &foundryv1.FoundryReviewChoice_Prop{Prop: v}}
}
func propText(s string) *foundryv1.FoundryPropValue {
	return &foundryv1.FoundryPropValue{Value: &foundryv1.FoundryPropValue_Text{Text: s}}
}
func propInteger(n int64) *foundryv1.FoundryPropValue {
	return &foundryv1.FoundryPropValue{Value: &foundryv1.FoundryPropValue_Integer{Integer: n}}
}
func propNumber(f float64) *foundryv1.FoundryPropValue {
	return &foundryv1.FoundryPropValue{Value: &foundryv1.FoundryPropValue_Number{Number: f}}
}
func propBoolean(b bool) *foundryv1.FoundryPropValue {
	return &foundryv1.FoundryPropValue{Value: &foundryv1.FoundryPropValue_Boolean{Boolean: b}}
}
func propNull() *foundryv1.FoundryPropValue {
	return &foundryv1.FoundryPropValue{Value: &foundryv1.FoundryPropValue_Null{}}
}
func rejectChoice(hash string) *foundryv1.FoundryReviewChoice {
	return &foundryv1.FoundryReviewChoice{Choice: &foundryv1.FoundryReviewChoice_Reject{Reject: &foundryv1.FoundryRejectChoice{StatementHash: hash}}}
}

func releaseChoice(hash string) *foundryv1.FoundryReviewChoice {
	return &foundryv1.FoundryReviewChoice{Choice: &foundryv1.FoundryReviewChoice_Release{Release: &foundryv1.FoundryReleaseChoice{StatementHash: hash}}}
}

const testStatement = `{"subject":{"type":"Commitment","name":"support"},"object":{"type":"Account","name":"Acme"},"props":{}}`

var (
	testClaimKey = strings.Repeat("ab", 32)
	testRead     = foundrymodel.FoundryStatementHash("promised_to", testStatement)
)

// heldReview is a held claim of reason, as the load stores it, at a place.
func heldReview(reason, claimKey string) string {
	return heldStatement(reason, claimKey, testStatement)
}

// heldStatement is a held claim stating statement.
func heldStatement(reason, claimKey, statement string) string {
	stored, _ := json.Marshal(statement)
	return `{"items":[{"reason":"` + reason + `","doc_id":"doc-a","claim_key":"` + claimKey + `","section":2,"start":10,"end":25,"suggested_link":"promised_to","statement":` + string(stored) + `}]}`
}

func settleRequest(choice *foundryv1.FoundryReviewChoice) *foundryv1.SettleFoundryReviewRequest {
	return &foundryv1.SettleFoundryReviewRequest{WorkspaceId: "workspace-a", OntologyId: "o", ReviewId: "review-1", Decision: choice}
}

func TestSettleFoundryReview(t *testing.T) {
	for _, reason := range []string{"unresolved", "ambiguous", "collision", "identifier_conflict", "adjudicated", "legal_form", "part_name", "own_name"} {
		for _, choice := range []*foundryv1.FoundryReviewChoice{resolveChoice("customer-1"), noneChoice()} {
			t.Run(reason+choice.String(), func(t *testing.T) {
				review := `{"items":[{"reason":"` + reason + `","type":"Customer","doc_id":"doc-a","norm_name":"variant","entity_key":"previous-link","confidence":0.98}]}`
				s, db, queries := reviewService(t, review)
				out, err := s.SettleFoundryReview(ports.WithActor(context.Background(), reviewer), settleRequest(choice))
				if err != nil {
					t.Fatal(err)
				}
				if len(db.saved) != 1 || out.Decision.DocId == nil || *out.Decision.DocId != "doc-a" || out.Decision.GetType() != "Customer" || out.Decision.GetDecidedByUserId() != "user-a" {
					t.Fatalf("%+v saved %v", out, db.saved)
				}
				if (out.Decision.EntityKey == nil) != (choice.GetResolve().GetNotInData()) {
					t.Fatalf("bad choice: %+v", out.Decision)
				}
				if !choice.GetResolve().GetNotInData() && out.Decision.GetEntityKey() != choice.GetResolve().GetEntityKey() {
					t.Fatalf("kept the previous adjudicated target: %+v", out.Decision)
				}
				for _, q := range *queries {
					if !strings.Contains(q, `"request_type":"read"`) || !strings.Contains(q, `"foundry_load"`) || !strings.Contains(q, `"load-1"`) {
						t.Fatalf("unscoped read %s", q)
					}
				}
				// A name the load links to no one applies at once (contract
				// 4.22.0): to the load its review was read from, by a resend job
				// the person asked for. One it links already is the next load's:
				// the engine would say bound.
				asks := reason == "unresolved" || reason == "ambiguous" || reason == "collision" || reason == "identifier_conflict"
				if asks && (db.releasedTo != "load-1" || len(db.resends) != 1 || db.resends[0].RequestedByUserID == nil ||
					out.Decision.GetApplied().GetStatus() != "pending") {
					t.Fatalf("applied to %q by %+v: %+v", db.releasedTo, db.resends, out.Decision.GetApplied())
				}
				if !asks && (db.releasedTo != "load-1" || len(db.resends) != 0 || out.Decision.Applied != nil) {
					t.Fatalf("%s applied at once: %+v %+v", reason, db.resends, out.Decision.GetApplied())
				}
			})
		}
	}
	// A chosen entity is an alias of every document: the documents whose
	// reviews still ask about the name go again with it, each once; a linked
	// review, another reason and a review with no document don't. "Not in
	// data" carries nothing, and reads no other review.
	t.Run("an alias's documents", func(t *testing.T) {
		review := `{"items":[{"reason":"unresolved","type":"Customer","doc_id":"doc-a","norm_name":"variant"}]}`
		s, db, queries := reviewService(t, review)
		db.askingReviews = `{"items":[{"doc_id":"doc-b","reason":"unresolved"},{"doc_id":"doc-b","reason":"ambiguous"},` +
			`{"doc_id":"doc-c","reason":"collision","entity_key":null},{"doc_id":"doc-d","reason":"unresolved","entity_key":"x"},` +
			`{"doc_id":"doc-e","reason":"adjudicated"},{"reason":"unresolved"},{"doc_id":"doc-f","reason":"identifier_conflict"}]}`
		if _, err := s.SettleFoundryReview(ports.WithActor(context.Background(), reviewer), settleRequest(resolveChoice("customer-1"))); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(db.asking, []string{"doc-b", "doc-c", "doc-f"}) {
			t.Fatalf("asking %v", db.asking)
		}
		last := (*queries)[len(*queries)-1]
		for _, want := range []string{`"norm_name"`, `"variant"`, `"FoundryReview"`, `"load-1"`, `"Customer"`} {
			if !strings.Contains(last, want) {
				t.Fatalf("the read of the name's reviews lacks %s: %s", want, last)
			}
		}
		s, db, queries = reviewService(t, review)
		db.askingReviews = `{"items":[{"doc_id":"doc-b","reason":"unresolved"}]}`
		if _, err := s.SettleFoundryReview(ports.WithActor(context.Background(), reviewer), settleRequest(noneChoice())); err != nil {
			t.Fatal(err)
		}
		if len(db.asking) != 0 || len(*queries) != 1 {
			t.Fatalf("not in data: asking %v after %d reads", db.asking, len(*queries))
		}
	})
	for _, value := range []*foundryv1.FoundryPropValue{propText("Chosen"), propNull()} {
		s, db, _ := reviewService(t, `{"items":[{"reason":"prop_conflict","type":"Customer","entity_key":"customer-1","prop":"name"}]}`)
		out, err := s.SettleFoundryReview(ports.WithActor(context.Background(), reviewer), settleRequest(propChoice(value)))
		if err != nil {
			t.Fatal(err)
		}
		if len(db.saved) != 1 || out.Decision.Kind != "prop" || out.Decision.GetProp() != "name" || out.Decision.Value == nil {
			t.Fatalf("%+v", out)
		}
		if db.saved[0].DocumentIDs != nil {
			t.Fatalf("a review that quotes nothing records no documents: %v", db.saved[0].DocumentIDs)
		}
		// A value applies at once, as an approval does: to the load its
		// review was read from, by a resend job the person asked for, and
		// the answer says it waits.
		if db.releasedTo != "load-1" || len(db.resends) != 1 || db.resends[0].ID == "" || db.resends[0].RequestedByUserID == nil ||
			*db.resends[0].RequestedByUserID != reviewer.UserID {
			t.Fatalf("applied to %q by %+v", db.releasedTo, db.resends)
		}
		if a := out.Decision.GetApplied(); a.GetStatus() != "pending" || a.GetReason() != "" || a.GetAt() != nil {
			t.Fatalf("applied %+v", a)
		}
	}
	// The documents its quotes come from are recorded with it, once each:
	// a grantee covers the value only by covering them.
	quotes := `[{"value":"A","doc_id":"doc-a","quote":"A","span":{"section":0,"start":0,"end":1}},` +
		`{"value":"B","doc_id":"doc-b","quote":"B","span":{"section":1,"start":0,"end":1}},{"value":"A","doc_id":"doc-a"},{"value":"C"}]`
	values, _ := json.Marshal(quotes)
	s, db, _ := reviewService(t, `{"items":[{"reason":"prop_conflict","type":"Customer","entity_key":"customer-1","prop":"name","values":`+string(values)+`}]}`)
	if _, err := s.SettleFoundryReview(ports.WithActor(context.Background(), reviewer), settleRequest(propChoice(propText("A")))); err != nil {
		t.Fatal(err)
	}
	if got := db.saved[0].DocumentIDs; !slices.Equal(got, []string{"doc-a", "doc-b"}) {
		t.Fatalf("recorded %v", got)
	}
}

// A person's approval of a held claim names its document and its key, no type,
// and reads nothing of the load's entities. From contract 4.14.0 that takes a
// claim held as conflicting with what a link that holds one value holds:
// promised_to is one.

// A rejection of a held claim names the review as an approval does, bound to
// what the person read, and is only saved: no load is told, no job is
// handed over, and the answer says nothing of a load.

// The current load changed between the review's read and the settle: its
// reviews are no longer the ones to settle, and the card must be read again.

// A value the current load can't be settled with: its load changed since the
// review was read, or the ontology holds as many value decisions as a load
// can be sent, which the answer says with what to do about it.

// What a load did with a document's names comes back as the store keeps
// it, each refusal's reason only on a refusal, with the entities a carried
// name linked.

// A decision lists what became of it in the current load: nothing for one
// the load's list doesn't hold, pending for one a resend owes (carried over
// or settled there), the engine's reason for one it refused, and applied for
// a value the load was sent.

// An approval taken back from the current load (contract 4.16.0) is listed
// as a withdraw, the release as it was sent, with the engine's word on it as
// it came: pending while it waits, unconfirmed when its job failed.

// A conflict on a link that holds many values is a property that differs
// from the fact the graph holds, which no approval changes: the answer says
// which conflicts can be approved, and nothing is saved. A version whose
// TOML can't be read says so.

// A prop decision's value is checked as the engine parses it, and stored as
// the engine keeps it: one the engine refuses would fail every later load.

// A stored value is answered with every digit an integer has: listed as a
// double, one past 2^53 would come back as another number.
