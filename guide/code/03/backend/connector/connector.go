package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

type Source struct {
	Settings    json.RawMessage
	Secret      string
	WorkspaceID string
}

type Kind interface {
	Name() string
	DisplayName() string
	Prepare(src Source) (json.RawMessage, error)
	Discover(ctx context.Context, src Source) (Discovery, error)
	Hint(secret string) string
}

// SecretContext binds a sealed credential to its connector row, so a
// ciphertext copied to another row does not open.
func SecretContext(connectorID string) string { return "connector:" + connectorID }

// Discovery is what a source exposes to the credential.
type Discovery struct {
	Tables []Table
	// Unavailable are objects the source has but the connector cannot read.
	Unavailable []Unavailable
	// Settings replaces the stored settings when discovery decided a value,
	// such as the PostHog project; nil keeps them.
	Settings json.RawMessage
	// MaxBytes is a file source's limit on the stored bytes of the tables
	// one sync reads; 0 for other sources.
	MaxBytes int64
	// Warnings are settings that work but cost the customer, worded with the
	// fix. Only a test, not a sync, looks for them.
	Warnings []string
}

// Unavailable is an object the connector cannot read, and why when the source
// says; an empty Reason is a credential that may not read it.
type Unavailable struct {
	Name, Reason string
}

type Table struct {
	Name        string
	Columns     []Column
	PrimaryKey  []string
	ForeignKeys []ForeignKey
}

// Column and ForeignKey are also stored as JSON in connector_tables.
type Column struct {
	Name     string `json:"name"`
	Type     string `json:"type,omitempty"`
	Nullable bool   `json:"nullable,omitempty"`
}

type ForeignKey struct {
	Column           string `json:"column"`
	ReferencedTable  string `json:"referenced_table"`
	ReferencedColumn string `json:"referenced_column"`
}

// InvalidError is a setting the customer must fix; nothing was dialed.
type InvalidError struct{ Message string }

func (e *InvalidError) Error() string { return e.Message }

func invalid(format string, args ...any) error {
	return &InvalidError{Message: fmt.Sprintf(format, args...)}
}

// RefusedError is the source refusing or failing the connection. Message is
// written for the customer and never carries the credential.
type RefusedError struct {
	Message string
	Err     error
}

func (e *RefusedError) Error() string {
	if e.Err == nil {
		return e.Message
	}
	return e.Message + ": " + e.Err.Error()
}

func (e *RefusedError) Unwrap() error { return e.Err }

func refused(err error, format string, args ...any) error {
	return &RefusedError{Message: fmt.Sprintf(format, args...), Err: err}
}

// AuthError is the provider rejecting the credential itself, not one
// request: GitHub's HTTP 401, Linear's AUTHENTICATION_ERROR. It rides in the
// RefusedError that words it for a key, so a caller that doesn't look for it
// reads a refusal; one that does (errors.As) asks a signed-in connector's
// broker for a fresh token, or says to sign it in again.
type AuthError struct {
	// Provider is the kind's display name.
	Provider string
}

func (e *AuthError) Error() string { return e.Provider + " rejected the credential" }

// rejectedCredential is the refusal of a credential provider rejected
// outright, worded for a key: an *AuthError, beside cause when the kind
// keeps one, so a signed-in connector's callers ask its broker for a fresh
// token or say to sign it in again.
func rejectedCredential(provider string, cause error, format string, args ...any) error {
	var err error = &AuthError{Provider: provider}
	if cause != nil {
		err = errors.Join(cause, err)
	}
	return refused(err, format, args...)
}

type Catalog struct {
	kinds []Kind
}

func NewCatalog(guard Guard) *Catalog {
	return NewCatalogOf(&postgresKind{guard: guard})
}

func KindNames() []string {
	var names []string
	for _, kind := range NewCatalog(Guard{}).Kinds() {
		names = append(names, kind.Name())
	}
	return names
}

// NewCatalogOf holds exactly kinds, so tests can stand in for one.
func NewCatalogOf(kinds ...Kind) *Catalog { return &Catalog{kinds: kinds} }

func (c *Catalog) Kinds() []Kind { return slices.Clone(c.kinds) }

// ErrUnknownKind is a kind the catalog does not hold.
var ErrUnknownKind = errors.New("connector: unknown kind")

func (c *Catalog) Kind(name string) (Kind, error) {
	for _, k := range c.kinds {
		if k.Name() == name {
			return k, nil
		}
	}
	return nil, fmt.Errorf("%w %q", ErrUnknownKind, name)
}
