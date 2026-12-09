package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	"golang.org/x/net/dns/dnsmessage"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"

	"github.com/helixdb/helix-foundry/backend/ai"
	"github.com/helixdb/helix-foundry/backend/config"
	"github.com/helixdb/helix-foundry/backend/ontologyagent"
	foundryv1 "github.com/helixdb/helix-foundry/backend/pb/gen/go/helix/foundry/v1"
	"github.com/helixdb/helix-foundry/backend/pkg/secretbox"
	foundryplan "github.com/helixdb/helix-foundry/backend/plan"
	"github.com/helixdb/helix-foundry/backend/ports"
	foundrystore "github.com/helixdb/helix-foundry/backend/store"
	foundrymodel "github.com/helixdb/helix-foundry/backend/store/model"
)

// ownKey is a workspace's own key: it must reach no response, error, log
// or row but the sealed column.
const ownKey = "sk-ant-api03-sentinel-own-key-4f2a"

// hostMode is where Foundry runs: hosted, or a standalone install.
type hostMode string

const (
	modeCloud hostMode = "cloud"
	modeLocal hostMode = "local"
)

// aiConfig is a cloud or local foundry.ai, Helix's Claude the default
// unless noDefault.
func aiConfig(mode hostMode, noDefault bool, kinds ...string) *config.Config {
	cfg := config.Defaults()
	cfg.Host.Local = mode == modeLocal
	if !noDefault {
		cfg.Foundry.AI.Default = config.AIDefault{Provider: "anthropic", APIKey: "sk-ant-helix-0123456789", Models: config.AIModels{
			Draft: "claude-opus-5-5", Ask: "claude-sonnet-5-5", Extract: "claude-haiku-5-5", Verify: "claude-sonnet-5-5",
		}}
	}
	if len(kinds) > 0 {
		cfg.Foundry.AI.Kinds = kinds
	}
	if mode == modeLocal {
		cfg.Foundry.AI.AllowPrivateHosts = true
	}
	return &cfg
}

func deployment(t testing.TB, cfg *config.Config) *ai.Deployment {
	t.Helper()
	d, err := ai.NewDeployment(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// hostedAI is hosted Foundry's foundry.ai: Helix's Claude, Claude offered.
func hostedAI(t testing.TB) *ai.Deployment { return deployment(t, aiConfig(modeCloud, false)) }

// aiStore keeps one workspace's AI setting in memory.
type aiStore struct {
	foundrystore.Unimplemented
	view     foundrymodel.FoundryAIView
	saved    []*foundrymodel.FoundryAIConfig
	perHour  []int
	defaults []string
	// full refuses every save as over the hourly cap.
	full bool
	// deleting refuses every write, as a workspace being deleted does.
	deleting bool
}

// aiPeople knows user-owner as ws-1's owner, who may manage its AI (a
// plain member and anyone else may not), and every user as Ada.
type aiPeople struct{}

func (aiPeople) MayManageAI(_ context.Context, ws, userID string) bool {
	return ws == "ws-1" && userID == "user-owner"
}

func (aiPeople) DisplayName(context.Context, string) (string, error) { return "Ada Lovelace", nil }

func (aiPeople) Member(context.Context, string, string) (ports.Member, error) {
	return ports.Member{}, nil
}

func (s *aiStore) GetFoundryAIView(context.Context, string) (foundrymodel.FoundryAIView, error) {
	return s.view, nil
}

func (s *aiStore) GetActiveFoundryAIConfig(context.Context, string) (*foundrymodel.FoundryAIConfig, error) {
	if s.view.Active == nil {
		return nil, foundrystore.ErrNotFound
	}
	return s.view.Active, nil
}

func (s *aiStore) CreateFoundryAIConfig(_ context.Context, c *foundrymodel.FoundryAIConfig, perHour int) error {
	s.perHour = append(s.perHour, perHour)
	if s.deleting {
		return foundrystore.ErrNotFound
	}
	if s.full {
		return foundrystore.ErrLimitExceeded
	}
	c.ProbeState, c.CreatedAt = foundrymodel.FoundryAIProbeQueued, time.Now()
	s.saved = append(s.saved, c)
	s.view.Pending = c
	return nil
}

func (s *aiStore) ActivateFoundryAIDefault(_ context.Context, _, userID string) error {
	if s.deleting {
		return foundrystore.ErrNotFound
	}
	s.defaults = append(s.defaults, userID)
	s.view = foundrymodel.FoundryAIView{}
	return nil
}

func ptr[T any](v T) *T { return &v }

// fakeDNS answers every name with a public address, 20.0.0.1, but those
// starting "inward.", which resolve to 10.0.0.5: a save's host check is
// tested without the network.
func fakeDNS(t *testing.T) *net.Resolver {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	go func() {
		buf := make([]byte, 512)
		for {
			n, from, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			var p dnsmessage.Parser
			h, err := p.Start(buf[:n])
			if err != nil {
				continue
			}
			q, err := p.Question()
			if err != nil {
				continue
			}
			b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: h.ID, Response: true, Authoritative: true})
			_ = b.StartQuestions()
			_ = b.Question(q)
			_ = b.StartAnswers()
			if q.Type == dnsmessage.TypeA {
				addr := [4]byte{20, 0, 0, 1}
				if strings.HasPrefix(q.Name.String(), "inward.") {
					addr = [4]byte{10, 0, 0, 5}
				}
				_ = b.AResource(dnsmessage.ResourceHeader{Name: q.Name, Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET, TTL: 60},
					dnsmessage.AResource{A: addr})
			}
			if out, err := b.Finish(); err == nil {
				_, _ = pc.WriteTo(out, from)
			}
		}
	}()
	return &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "udp", pc.LocalAddr().String())
	}}
}

func aiKeyring(t *testing.T) *secretbox.Keyring {
	t.Helper()
	k, err := secretbox.NewKeyring("k1", map[string][]byte{"k1": bytes.Repeat([]byte{7}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// aiService is the backend with cfg's foundry.ai, the workspace on plan.
func aiService(t *testing.T, cfg *config.Config, plan string) (*Service, *aiStore) {
	t.Helper()
	store := &aiStore{}
	s := &Service{deps: &runtimeDeps{Cfg: cfg, DB: store, People: aiPeople{}, AI: deployment(t, cfg), ConnectorKeys: aiKeyring(t), AIResolver: fakeDNS(t)}}
	if !cfg.Host.Local {
		onPlans(s, &stubFoundryPlans{status: held(plan)})
	}
	return s, store
}

// onPlans has s read workspaces' plans from plans, the billing system's stand-in.
func onPlans(s *Service, plans ports.Plans) {
	s.deps.Plans, s.deps.AIPlans = plans, ai.NewPlans(plans)
}

// countedPlans counts its reads of plans.
type countedPlans struct {
	*stubFoundryPlans
	reads int
}

func (c *countedPlans) Status(ctx context.Context, ws string) (foundryplan.Status, error) {
	c.reads++
	return c.stubFoundryPlans.Status(ctx, ws)
}

// owner is ws-1's owner, signed in to the site.
var owner = ports.Actor{Source: ports.SourceUser, UserID: "user-owner"}

func claudeChoice() *foundryv1.UpdateFoundryAIRequest_Provider {
	return &foundryv1.UpdateFoundryAIRequest_Provider{Provider: &foundryv1.FoundryAIProvider{
		Kind: &foundryv1.FoundryAIProvider_Anthropic{Anthropic: &foundryv1.FoundryAIAnthropic{}},
	}}
}

func reason(err error) string {
	for _, d := range status.Convert(err).Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}
	return ""
}

// savedClaude is an active Claude config of the workspace, sealed with key.
func savedClaude(t *testing.T, keys *secretbox.Keyring, id, key string) *foundrymodel.FoundryAIConfig {
	t.Helper()
	roles, _ := ai.Suggested(ai.KindAnthropic)
	raw, err := json.Marshal(ai.Settings{Provider: ai.Anthropic{}, Models: roles})
	if err != nil {
		t.Fatal(err)
	}
	c := &foundrymodel.FoundryAIConfig{ID: id, WorkspaceID: "ws-1", Kind: "anthropic", Settings: raw, ProbeState: foundrymodel.FoundryAIProbePassed,
		SecretHint: ptr("sk-ant…4f2a"), CreatedBy: "user-owner", CreatedAt: time.Now()}
	if c.Secret, err = ai.SealKey(keys, id, ontologyagent.NewModelKey(key)); err != nil {
		t.Fatal(err)
	}
	return c
}

// Prices travel as dollars per million tokens and are stored as whole
// nano-dollars per token.

// Model work is refused where its worker would refuse it: a local install
// with no default whose workspace chose none, or a hosted workspace's own key
// off Pro.

// noAIChosen is a store whose workspaces chose no AI provider.
type noAIChosen struct{ foundrystore.Store }

func (noAIChosen) GetActiveFoundryAIConfig(context.Context, string) (*foundrymodel.FoundryAIConfig, error) {
	return nil, foundrystore.ErrNotFound
}

// OpenAI and Azure OpenAI save as Claude does, under a Pro owner's key: an
// OpenAI key from OpenAI's suggestions, an Azure key for a resource's
// deployments, each priced as the model it runs.

// A custom OpenAI-compatible server saves as Claude does under a Pro owner,
// but its key is optional and its models are the owner's to name and price:
// at the server's rates, or free. Its base URL is stored in normal form, and
// a blank key keeps the stored one only for the same server.

// Amazon Bedrock saves as Claude does, under a Pro owner's Bedrock API key:
// a region (FIPS optional), and model IDs, inference profiles' included,
// priced as their model by the table, as another model, or at the owner's
// rates.

// Cohere saves as an owner's key for its account, with each model at the
// owner's own rates: Helix's price table has no Cohere rows, so nothing is
// suggested and a model priced by the table is refused.
