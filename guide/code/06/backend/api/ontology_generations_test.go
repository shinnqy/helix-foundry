package api

import (
	"context"
	"log/slog"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	foundrymodel "github.com/helixdb/helix-foundry/backend/store/model"

	"google.golang.org/grpc"

	"github.com/helixdb/helix-foundry/backend/config"
	"github.com/helixdb/helix-foundry/backend/ontologygen"
	foundryreadv1 "github.com/helixdb/helix-foundry/backend/pb/gen/go/helix/foundryread/v1"
	foundrystore "github.com/helixdb/helix-foundry/backend/store"
)

// generationStore adds the generation queue and document sets to the ontology store.
type generationStore struct {
	*ontologyStore
	generations []*foundrymodel.OntologyGeneration
	// sets are the live document sets, oldest first.
	sets []*foundrymodel.FoundryDocumentSet
	// activeErr, when set, is what GetActiveOntologyGeneration returns.
	activeErr error
	// setsErr, when set, is what ListFoundryDocumentSets returns.
	setsErr error
	// perHour is the workspace cap the last enqueue was given.
	perHour int
	// enqueueErr, when set, is what EnqueueOntologyGeneration returns.
	enqueueErr error
	// titleErr, when set, is what SetOntologyGenerationTitle returns.
	titleErr error
	// files are the workspace's table files whose read succeeded, and text
	// the documents each set holds that are read as text.
	files []*foundrymodel.FoundryDocument
	text  map[string]int
}

func (s *generationStore) ListReadFoundryTableDocuments(_ context.Context, workspaceID string, setIDs []string) ([]*foundrymodel.FoundryDocument, error) {
	var out []*foundrymodel.FoundryDocument
	for _, f := range s.files {
		if f.WorkspaceID == workspaceID && slices.Contains(setIDs, f.SetID) {
			out = append(out, f)
		}
	}
	return out, nil
}

func (s *generationStore) CountReadableFoundryTextDocuments(_ context.Context, _ string, setIDs []string) (int, error) {
	n := 0
	for _, id := range setIDs {
		n += s.text[id]
	}
	return n, nil
}

func (s *generationStore) ListFoundryDocumentSets(_ context.Context, workspaceID string) ([]*foundrymodel.FoundryDocumentSet, error) {
	if s.setsErr != nil {
		return nil, s.setsErr
	}
	var out []*foundrymodel.FoundryDocumentSet
	for _, set := range s.sets {
		if set.WorkspaceID == workspaceID {
			out = append(out, set)
		}
	}
	return out, nil
}

func (s *generationStore) live(ontologyID string) *foundrymodel.OntologyGeneration {
	for _, g := range s.generations {
		if g.OntologyID == ontologyID && (g.Status == foundrymodel.OntologyGenerationQueued || g.Status == foundrymodel.OntologyGenerationRunning ||
			g.Status == foundrymodel.OntologyGenerationNeedsInput) {
			return g
		}
	}
	return nil
}

func (s *generationStore) GetActiveOntologyGeneration(_ context.Context, ontologyID string) (*foundrymodel.OntologyGeneration, error) {
	if s.activeErr != nil {
		return nil, s.activeErr
	}
	if g := s.live(ontologyID); g != nil {
		return g, nil
	}
	return nil, foundrystore.ErrNotFound
}

func (s *generationStore) EnqueueOntologyGeneration(_ context.Context, gen *foundrymodel.OntologyGeneration, perHour int) error {
	s.perHour = perHour
	if s.enqueueErr != nil {
		return s.enqueueErr
	}
	if s.live(gen.OntologyID) != nil {
		return foundrystore.ErrConflict
	}
	copied := *gen
	copied.Status, copied.CreatedAt, copied.NextAttemptAt = foundrymodel.OntologyGenerationQueued, time.Now(), time.Now()
	s.generations = append(s.generations, &copied)
	return nil
}

func (s *generationStore) SetOntologyGenerationTitle(_ context.Context, id, title string) error {
	if s.titleErr != nil {
		return s.titleErr
	}
	for _, g := range s.generations {
		if g.ID == id {
			g.Title = &title
			return nil
		}
	}
	return foundrystore.ErrNotFound
}

func (s *generationStore) GetOntologyGeneration(_ context.Context, ontologyID, id string) (*foundrymodel.OntologyGeneration, error) {
	for _, g := range s.generations {
		if g.ID == id && g.OntologyID == ontologyID {
			return g, nil
		}
	}
	return nil, foundrystore.ErrNotFound
}

func (s *generationStore) ListOntologyGenerations(_ context.Context, ontologyID string, limit int) ([]*foundrymodel.OntologyGeneration, error) {
	var out []*foundrymodel.OntologyGeneration
	for i := len(s.generations) - 1; i >= 0 && len(out) < limit; i-- {
		if s.generations[i].OntologyID == ontologyID {
			out = append(out, s.generations[i])
		}
	}
	return out, nil
}

// generationService has one Stripe connector with a synced customers table
// and allows maxTables tables per generation.
func generationService(t *testing.T, maxTables int) (*Service, *generationStore) {
	t.Helper()
	s, ontologies := ontologyService(t)
	store := &generationStore{ontologyStore: ontologies}
	cfg := &config.Config{}
	cfg.Foundry.Ontology.MaxTables = maxTables
	cfg.Foundry.Ontology.PerHour = 10
	s.deps.DB, s.deps.Cfg = store, cfg
	s.deps.GenerationTitles = ontologygen.NewTitler(nil, nil)
	return s, store
}

// titleWriter is foundry-read's Title, answering text, or err; calls counts
// the requests, last is the latest.
type titleWriter struct {
	foundryreadv1.FoundryReadClient
	text  string
	err   error
	calls atomic.Int32
	last  atomic.Pointer[foundryreadv1.TitleRequest]
}

func (w *titleWriter) Title(_ context.Context, in *foundryreadv1.TitleRequest, _ ...grpc.CallOption) (*foundryreadv1.TitleResponse, error) {
	w.calls.Add(1)
	w.last.Store(in)
	if w.err != nil {
		return nil, w.err
	}
	return &foundryreadv1.TitleResponse{Text: w.text}, nil
}

// titleModel titles through a foundry-read that answers text, or err.
func titleModel(text string, err error) (*ontologygen.Titler, *titleWriter) {
	w := &titleWriter{text: text, err: err}
	return ontologygen.NewTitler(w, slog.New(slog.DiscardHandler)), w
}

// load_when_ready asks for an ontology's first draft to be made current and
// loaded once stored, which writes its database: only a caller who may write
// it asks, only while the ontology has no current version, and never for the
// sample.

// An event source is read only when a generation picks it, with how its
// ontology reads it: structured, its events table among the tables, or
// extraction, its own document set among the sets.

// Clients read the title as proto JSON `title`; a generation queued before
// titles, or without a goal, has none.

// Each document says how ontologies read it and what reading it has come
// to, which the website shows without asking for anything else.
