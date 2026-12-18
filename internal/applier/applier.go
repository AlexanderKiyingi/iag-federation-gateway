// Package applier hands a node's change to the service that owns its record.
//
// Without an applier the gateway only keeps a change in its own central store.
// With one, a change the gateway decides to apply is sent to the owning
// service's normal API, as the user who made it, so the service's own
// validation, numbering, postings and events run exactly as for an online
// user. The service's answer (its record id and official number) goes back to
// the node and into the federation log.
package applier

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/iag/federation-gateway/internal/models"
)

// Result is what the owning service saved.
type Result struct {
	// ServerID is the service's id for the record.
	ServerID string `json:"serverId,omitempty"`
	// Number is the official readable number the service allocated (for
	// example GRN-2027-000123), replacing the node's provisional one.
	Number string `json:"number,omitempty"`
	// Data is the record as the service returned it.
	Data json.RawMessage `json:"data,omitempty"`
}

// Applier applies one change through the owning service.
//
// The error, if any, is either a *Rejection (final: the service refused the
// change on its merits) or anything else, which is retryable: the change is
// not settled and the node resends it.
type Applier interface {
	Apply(ctx context.Context, ch models.Change) (Result, error)
}

// Func adapts a function to Applier.
type Func func(ctx context.Context, ch models.Change) (Result, error)

func (f Func) Apply(ctx context.Context, ch models.Change) (Result, error) { return f(ctx, ch) }

// Rejection is a final refusal by the owning service, typically a 4xx
// validation error. Code and Message are the service's own, safe to show to
// the node's users; they never carry raw internals.
type Rejection struct {
	Status  int
	Code    string
	Message string
}

func (r *Rejection) Error() string {
	return fmt.Sprintf("rejected by service (HTTP %d %s): %s", r.Status, r.Code, r.Message)
}

// AsRejection reports whether err is a final refusal.
func AsRejection(err error) (*Rejection, bool) {
	var r *Rejection
	if errors.As(err, &r) {
		return r, true
	}
	return nil, false
}

// Retryable is a failure that says nothing about the change itself: the
// service was down, slow, busy, or the gateway could not authenticate.
type Retryable struct {
	Status int // 0 for a network or token error
	Reason string
	Err    error
}

func (r *Retryable) Error() string {
	if r.Err != nil {
		return r.Reason + ": " + r.Err.Error()
	}
	return r.Reason
}

func (r *Retryable) Unwrap() error { return r.Err }

// Registry maps a resource type to its applier. A type with no entry is kept
// in the gateway's central store only.
type Registry map[string]Applier

// For returns the applier for a resource type.
func (r Registry) For(resourceType string) (Applier, bool) {
	if r == nil {
		return nil, false
	}
	a, ok := r[strings.ToLower(strings.TrimSpace(resourceType))]
	return a, ok && a != nil
}
