// Package config is Foundry's configuration: what its API, services and
// workers read. A host loads it from its own configuration under fixed keys
// (koanf tags, with HELIX_ environment overrides), so the same settings mean
// the same thing in every deployment:
//
//	foundry.*                Foundry           connectors, sync, ontologies, AI, documents, graph, read, ask, enrichment, events, notify, agent
//	billing.autumn.foundry.* Billing           the plan catalog and the checkout return page
//	backend.foundry_read.*   Read              where the API reaches foundry-read
//
// Host is set by the host itself, never loaded. Defaults is every setting's
// default, and Validate checks a process's settings before it starts.
package config

import (
	"encoding/base64"
	"fmt"
	"net/url"
	"regexp"
	"time"
)

type Config struct {
	Foundry Foundry
	Billing Billing
}

type Foundry struct {
	Connectors ConnectorsConfig `koanf:"connectors"`
	Sync       SyncConfig       `koanf:"sync"`
}

// ConnectorsConfig holds the AES-256 keys that seal connector
// credentials. An empty CurrentKey turns connectors off; the previous key is
// kept while rows sealed under it remain.
type ConnectorsConfig struct {
	CurrentKeyID  string `koanf:"current_key_id"`
	CurrentKey    string `koanf:"current_key"`
	PreviousKeyID string `koanf:"previous_key_id"`
	PreviousKey   string `koanf:"previous_key"`
	// AllowPrivateHosts lets database connectors dial loopback and private
	// addresses. Local installs only: hosted, it would open the host's own network to customers.
	AllowPrivateHosts bool `koanf:"allow_private_hosts"`
	// S3RoleARN is the foundry-connector role customers' S3 roles trust; the
	// backend and sync worker chain through it. Empty turns IAM role access
	// off, leaving access keys.
	S3RoleARN string `koanf:"s3_role_arn"`
	// SignInReturnTo are the site callbacks a connector sign-in may return
	// to, such as https://foundry.helix-db.com/connect/callback; each must
	// also be a redirect URI the broker (WorkOS) lists. Empty refuses every
	// sign-in.
	SignInReturnTo []string `koanf:"sign_in_return_to"`
	// GitHubAppInstallURL installs the GitHub App that signed-in GitHub
	// connectors read through, on an account or organization, for its private
	// repositories.
	GitHubAppInstallURL string `koanf:"github_app_install_url"`
}

var iamRoleARN = regexp.MustCompile(`^arn:aws:iam::\d{12}:role/[\w+=,.@/-]+$`)

// Enabled reports whether connector credentials can be sealed.
func (c ConnectorsConfig) Enabled() bool { return c.CurrentKey != "" }

func (c ConnectorsConfig) validate() error {
	if c.S3RoleARN != "" && !iamRoleARN.MatchString(c.S3RoleARN) {
		return fmt.Errorf("foundry.connectors.s3_role_arn must be an IAM role ARN, like arn:aws:iam::123456789012:role/name")
	}
	// The broker matches a sign-in's return_to to its redirect URIs exactly,
	// and with no query string.
	for _, callback := range c.SignInReturnTo {
		u, err := url.Parse(callback)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("foundry.connectors.sign_in_return_to %q must be an absolute URL with no query, such as "+
				"https://foundry.helix-db.com/connect/callback", callback)
		}
	}
	if install := c.GitHubAppInstallURL; install != "" {
		if u, err := url.Parse(install); err != nil || u.Scheme != "https" || u.Host == "" {
			return fmt.Errorf("foundry.connectors.github_app_install_url %q must be an https URL", install)
		}
	}
	if !c.Enabled() && c.CurrentKeyID == "" && c.PreviousKeyID == "" && c.PreviousKey == "" {
		return nil
	}
	if err := validateAESKey("foundry.connectors", "current", c.CurrentKeyID, c.CurrentKey, true); err != nil {
		return err
	}
	if err := validateAESKey("foundry.connectors", "previous", c.PreviousKeyID, c.PreviousKey, false); err != nil {
		return err
	}
	if c.PreviousKeyID != "" && c.PreviousKeyID == c.CurrentKeyID {
		return fmt.Errorf("foundry.connectors current and previous key ids must differ")
	}
	return nil
}

// Billing is Helix Foundry's plan catalog and checkout return
// page. A plan with no Autumn plan is not sold; with none sold Foundry billing
// is off.

type Billing struct {
	// Plans in rank order. The first is Free, which no Autumn plan grants. The
	// sold plans must share one Autumn group of their own, so attaching one
	// replaces another; a plan in helix_base's group (no group) replaces
	// helix_base and takes the helix_credits balance with it.
	Plans []PlanConfig `koanf:"plans"`
	// ReturnURL is the Foundry page Stripe Checkout sends the customer back to.
	ReturnURL string `koanf:"return_url"`
}

// PlanConfig is one plan: the connector kinds it allows and how often
// its connectors sync and its graphs refresh.
type PlanConfig struct {
	Code         string          `koanf:"code"`
	DisplayName  string          `koanf:"display_name"`
	AutumnPlanID string          `koanf:"autumn_plan_id"`
	Kinds        []string        `koanf:"kinds"`
	Sync         SyncRulesConfig `koanf:"sync"`
}

// SyncRulesConfig is how often a plan's connectors sync and how.
type SyncRulesConfig struct {
	// Every is the interval a connector gets unless its owner picks a longer one.
	Every time.Duration `koanf:"every"`
	// Shortest is the shortest interval an owner may pick.
	Shortest time.Duration `koanf:"shortest"`
	// Capture lists the methods allowed: full, cursor, events, log.
	Capture []string `koanf:"capture"`
	// ReconcileEvery is how often a table that takes changes is read in full; 0 when every sync is full.
	ReconcileEvery time.Duration `koanf:"reconcile_every"`
	// RefreshEvery is the least time between two refreshes of one ontology.
	RefreshEvery time.Duration `koanf:"refresh_every"`
}

func DefaultPlans() []PlanConfig {
	return []PlanConfig{{Code: "local", DisplayName: "Local", Kinds: []string{"postgres"},
		Sync: SyncRulesConfig{Every: 15 * time.Minute, Shortest: 15 * time.Minute,
			Capture: []string{"full", "cursor", "log"}, ReconcileEvery: 24 * time.Hour},
	}}
}

func validateAESKey(prefix, name, id, encoded string, required bool) error {
	if !required && id == "" && encoded == "" {
		return nil
	}
	if !regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`).MatchString(id) {
		return fmt.Errorf("%s %s key id is invalid", prefix, name)
	}
	decoded, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || len(decoded) != 32 {
		return fmt.Errorf("%s %s key must decode to exactly 32 bytes", prefix, name)
	}
	return nil
}

// SyncConfig drives the foundry-sync-worker, which copies connector
// tables into S3 snapshots.
type SyncConfig struct {
	HTTP ServiceHTTPConfig `koanf:"http"`
	// DataBucket holds the snapshots.
	DataBucket   string        `koanf:"data_bucket"`
	PollInterval time.Duration `koanf:"poll_interval"`
	// Lease is how long a claimed sync stays owned without a renewal.
	Lease time.Duration `koanf:"lease"`
	// Timeout bounds one attempt.
	Timeout         time.Duration `koanf:"timeout"`
	MaxAttempts     int           `koanf:"max_attempts"`
	MaxRowsPerTable int64         `koanf:"max_rows_per_table"`
	// MaxTableBytes caps one table's snapshot, uncompressed, for every kind.
	// At most MaxSnapshotBytes, so its gzip stays under S3's 5 GiB single PUT.
	MaxTableBytes int64 `koanf:"max_table_bytes"`
	// SchedulePoll is how often due connectors are queued, at most ScheduleBatch a tick.
	SchedulePoll  time.Duration `koanf:"schedule_poll"`
	ScheduleBatch int           `koanf:"schedule_batch"`
	// ReplacedSnapshotGrace is how long a replaced snapshot outlives its
	// replacement before the sweep may delete it: it covers a load that
	// resolved the table but has not pinned it yet.
	ReplacedSnapshotGrace time.Duration `koanf:"replaced_snapshot_grace"`
	// ChangeRetention is how long change batches are kept.
	ChangeRetention time.Duration `koanf:"change_retention"`
}

// MaxSnapshotBytes is the most foundry.sync.max_table_bytes may be.
const MaxSnapshotBytes = 4 << 30

type ServiceHTTPConfig struct {
	// Listen is the bind address (e.g. ":8081").
	Listen string `koanf:"listen"`
}

func Defaults() Config {
	return Config{Foundry: Foundry{Sync: SyncConfig{
		HTTP:                  ServiceHTTPConfig{Listen: ":8097"},
		PollInterval:          5 * time.Second,
		Lease:                 2 * time.Minute,
		Timeout:               2 * time.Hour,
		MaxAttempts:           3,
		MaxRowsPerTable:       2_000_000,
		MaxTableBytes:         2 << 30,
		SchedulePoll:          30 * time.Second,
		ScheduleBatch:         100,
		ReplacedSnapshotGrace: time.Hour,
		ChangeRetention:       30 * 24 * time.Hour,
	}}, Billing: Billing{Plans: DefaultPlans()}}
}
