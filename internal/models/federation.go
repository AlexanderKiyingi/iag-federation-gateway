// Package models holds the federation domain types.
//
// The federation gateway is the central authority for records that are edited
// in more than one place: edge nodes (depot nodes, POS terminals, field apps)
// capture and mutate records while offline, then push them here. Because two
// nodes can edit the same record during the same offline window, "sync" is not
// a copy — it is a merge with an explicit conflict policy.
//
// The model is deliberately generic. The gateway does not know what a delivery
// note or a stock count is; it stores an opaque JSON payload keyed by
// (ResourceType, ResourceID) and arbitrates *ordering* and *conflicts* over it.
// Domain services stay the owners of meaning; the gateway owns convergence.
package models

import (
	"encoding/json"
	"strings"
	"time"
)

// NodeStatus is the lifecycle state of a registered edge node.
type NodeStatus string

const (
	NodeActive   NodeStatus = "active"
	NodeInactive NodeStatus = "inactive"
	// NodeSuspended stops a node from pushing without deleting its history —
	// used when a node is known-bad (clock skew, corrupt buffer) and must be
	// quarantined while its already-applied changes stay valid.
	NodeSuspended NodeStatus = "suspended"
)

// Node is a federated edge deployment that syncs through this gateway.
type Node struct {
	ID     string `json:"id"`
	NodeID string `json:"nodeId"` // stable logical id chosen by the node (e.g. depot-kla-01)
	Name   string `json:"name"`
	Kind   string `json:"kind"` // depot-node | pos-terminal | field-app | ...
	// OwnerPrincipal is the authenticated caller that registered the node
	// ("client:<client_id>" or "sub:<subject>"). Only that principal may push,
	// pull or ack as this node. Empty means unbound (a row from before binding
	// existed, or one an operator released); the next registration binds it.
	OwnerPrincipal string     `json:"ownerPrincipal"`
	Status         NodeStatus `json:"status"`
	LastSeenAt     *time.Time `json:"lastSeenAt,omitempty"`
	LastCursor     int64      `json:"lastCursor"` // highest change cursor this node has acknowledged
	// LastPushSeq is the highest node sequence number the gateway has settled
	// for this node. The next change the node pushes must carry LastPushSeq+1.
	LastPushSeq int64 `json:"lastPushSeq"`
	// SeqSetBy and SeqSetAt record the operator who last set LastPushSeq by
	// hand (PUT /v1/nodes/:nodeId/seq), and when.
	// Site is the site claim in the node's token at its last registration
	// (empty if its token carries none).
	Site         string     `json:"site,omitempty"`
	SeqSetBy     string     `json:"seqSetBy,omitempty"`
	SeqSetAt     *time.Time `json:"seqSetAt,omitempty"`
	RegisteredAt time.Time  `json:"registeredAt"`
	UpdatedAt    time.Time  `json:"updatedAt"`
}

// CanPush reports whether the node is permitted to submit changes.
func (n Node) CanPush() bool { return n.Status == NodeActive }

// Resource is the authoritative central copy of a federated record.
type Resource struct {
	ResourceType  string          `json:"resourceType"`
	ResourceID    string          `json:"resourceId"`
	Revision      int64           `json:"revision"` // bumped on every applied change
	Payload       json.RawMessage `json:"payload"`
	Deleted       bool            `json:"deleted"`
	UpdatedAt     time.Time       `json:"updatedAt"`     // when the gateway applied it
	OriginNodeID  string          `json:"originNodeId"`  // node whose change produced this revision
	OriginStampAt time.Time       `json:"originStampAt"` // the node's own edit timestamp (used by last-write-wins)
}

// Key is the composite identity of a federated record.
func (r Resource) Key() string { return r.ResourceType + "/" + r.ResourceID }

// ChangeOp is the kind of mutation a node is pushing.
type ChangeOp string

const (
	OpUpsert ChangeOp = "upsert"
	OpDelete ChangeOp = "delete"
)

// Valid reports whether the op is one the gateway understands.
func (o ChangeOp) Valid() bool { return o == OpUpsert || o == OpDelete }

// Change is one mutation submitted by a node.
//
// BaseRevision is the crux of conflict detection: it is the revision the node
// believed it was editing. If it does not match the current central revision,
// someone else changed the record while this node was offline.
type Change struct {
	ChangeID     string          `json:"changeId"` // node-generated uuid; makes push idempotent
	ResourceType string          `json:"resourceType"`
	ResourceID   string          `json:"resourceId"`
	Op           ChangeOp        `json:"op"`
	BaseRevision int64           `json:"baseRevision"`
	Payload      json.RawMessage `json:"payload,omitempty"`
	// UpdatedAt is the node's own wall-clock time for the edit. Used only by
	// the last-write-wins strategy, and never trusted for ordering the log —
	// edge clocks drift, so the authoritative order is the server cursor.
	UpdatedAt time.Time `json:"updatedAt"`
	// Seq is the node's own counter for its outgoing changes: 1, 2, 3, ...
	// with no gaps. The gateway settles a node's changes strictly in this
	// order; a change that arrives after a gap is held until the missing one
	// arrives.
	Seq int64 `json:"seq"`
	// SchemaVersion is the version of the payload's shape for ResourceType.
	// Omitted (0) means version 1, the only version that existed before the
	// field was added.
	SchemaVersion int `json:"schemaVersion,omitempty"`
	// Scope tags say which sites (or other partitions) this change belongs to,
	// e.g. {"site":"KAM-01"}. Pull hands a change only to nodes whose scope
	// rows match one of its tags. Required: an untagged change could never be
	// delivered to anyone.
	Scope map[string]string `json:"scope,omitempty"`
	// UserID is the user who made the change at the site. A type applied
	// through its owning service requires it: the service records the change
	// as that user (X-On-Behalf-Of).
	UserID string `json:"userId,omitempty"`
	// ParentChangeID names an earlier change from the same node this one
	// depends on (a payment against a collection). If the parent was rejected
	// this change is rejected too (parent_rejected); while the parent is not
	// settled, this change is held.
	ParentChangeID string `json:"parentChangeId,omitempty"`
	// NodeID is the pushing node, set by the gateway (never read from the
	// request body).
	NodeID string `json:"-"`
}

// EffectiveSchemaVersion is SchemaVersion with the omitted value read as 1.
func (c Change) EffectiveSchemaVersion() int {
	if c.SchemaVersion == 0 {
		return 1
	}
	return c.SchemaVersion
}

// Normalize trims and lowercases the identity fields so that "Invoice" and
// "invoice" cannot become two divergent records that never converge.
func (c *Change) Normalize() {
	c.ResourceType = strings.ToLower(strings.TrimSpace(c.ResourceType))
	c.ResourceID = strings.TrimSpace(c.ResourceID)
	c.ChangeID = strings.TrimSpace(c.ChangeID)
	c.UserID = strings.TrimSpace(c.UserID)
	c.ParentChangeID = strings.TrimSpace(c.ParentChangeID)
	if len(c.Scope) > 0 {
		norm := make(map[string]string, len(c.Scope))
		for k, v := range c.Scope {
			k, v = strings.ToLower(strings.TrimSpace(k)), strings.TrimSpace(v)
			if k == "" || v == "" {
				continue
			}
			norm[k] = v
		}
		c.Scope = norm
	}
}

// ScopeTag is one scope row for a node, e.g. {key: "site", value: "KAM-01"}.
// A value of "*" matches every value of that key.
type ScopeTag struct {
	Key   string `json:"key"`
	Value string `json:"value"`
	// Source is where the row came from: ScopeSourceAdmin (the operator scope
	// PUT) or ScopeSourceClaim (the site claim in the node's token). Read-only:
	// ignored on input.
	Source string `json:"source,omitempty"`
}

// Scope row sources.
const (
	ScopeSourceAdmin = "admin"
	ScopeSourceClaim = "claim"
)

// ScopeWildcard as a node scope value matches any value of its key.
const ScopeWildcard = "*"

// ChangeOutcome is the per-item result the gateway returns for a pushed change.
type ChangeOutcome string

const (
	// OutcomeApplied means the change is now the authoritative revision.
	OutcomeApplied ChangeOutcome = "applied"
	// OutcomeDuplicate means this change_id was already applied — a replay.
	OutcomeDuplicate ChangeOutcome = "duplicate"
	// OutcomeConflictResolved means a conflict was detected and settled
	// automatically by the configured strategy.
	OutcomeConflictResolved ChangeOutcome = "conflict_resolved"
	// OutcomeConflictPending means a conflict was detected and parked for a
	// human. The central record is unchanged.
	OutcomeConflictPending ChangeOutcome = "conflict_pending"
	// OutcomeRejected means the change was refused (stale under server-wins,
	// suspended node, invalid payload, unknown resource type).
	OutcomeRejected ChangeOutcome = "rejected"
	// OutcomeUpgradeRequired means the change's schemaVersion is older than
	// the gateway accepts for its resource type and no translator converts
	// it. Like a gap, it is not final: nothing is recorded, the seq is not
	// used up, and this change and the node's later ones wait. The node keeps
	// them queued and resends them after it upgrades.
	OutcomeUpgradeRequired ChangeOutcome = "upgrade_required"
	// OutcomeServerBehind means the change's schemaVersion is newer than the
	// gateway accepts: the server needs upgrading. Held exactly like
	// upgrade_required; the node resends once the server accepts the version.
	OutcomeServerBehind ChangeOutcome = "server_behind"
	// OutcomeHeldOutOfOrder means the change's seq is past the next expected
	// one: an earlier change from the node is missing. Nothing was recorded;
	// the node must send the missing change and then resend this one.
	OutcomeHeldOutOfOrder ChangeOutcome = "held_out_of_order"
	// OutcomeRetryLater means the owning service could not take the change
	// now (it was down, slow or busy). Like a gap it is not final: nothing is
	// recorded, the seq is not used up, and the node's later changes wait.
	// The node resends it.
	OutcomeRetryLater ChangeOutcome = "retry_later"
	// OutcomeHeldForParent means the change's parentChangeId has not settled
	// yet (not received, or parked as a conflict). Held like a gap.
	OutcomeHeldForParent ChangeOutcome = "held_for_parent"
)

// ReasonParentRejected is the reason on a change rejected because its parent
// was.
const ReasonParentRejected = "parent_rejected"

// Applied is what the owning service saved for an applied change: its id and
// official number replace the node's provisional ones.
type Applied struct {
	// By names the service that applied it.
	By       string          `json:"by,omitempty"`
	ServerID string          `json:"serverId,omitempty"`
	Number   string          `json:"number,omitempty"`
	Data     json.RawMessage `json:"data,omitempty"`
}

// PushResult is the outcome for a single submitted change.
type PushResult struct {
	ChangeID   string        `json:"changeId"`
	Outcome    ChangeOutcome `json:"outcome"`
	Revision   int64         `json:"revision,omitempty"`   // resulting central revision
	Cursor     int64         `json:"cursor,omitempty"`     // log position, for the node's watermark
	ConflictID string        `json:"conflictId,omitempty"` // set when a conflict was recorded
	Reason     string        `json:"reason,omitempty"`
	Seq        int64         `json:"seq,omitempty"` // the change's node sequence number, echoed
	// ExpectedSeq is set on held_out_of_order (and on a reused seq): the seq
	// the gateway is waiting for from this node.
	ExpectedSeq int64 `json:"expectedSeq,omitempty"`
	// SchemaVersion is the version the change was stored at, after any
	// translation.
	SchemaVersion int `json:"schemaVersion,omitempty"`
	// ErrorCode is the owning service's error code on a change it rejected.
	ErrorCode string `json:"errorCode,omitempty"`
	// Applied is set when the owning service applied the change.
	Applied *Applied `json:"applied,omitempty"`
}

// LogEntry is one applied change in the append-only federation log. Nodes pull
// deltas by cursor; the cursor is a gateway-assigned monotonic sequence, which
// is why edge clock skew cannot corrupt replication order.
type LogEntry struct {
	Cursor       int64           `json:"cursor"`
	ResourceType string          `json:"resourceType"`
	ResourceID   string          `json:"resourceId"`
	Op           ChangeOp        `json:"op"`
	Revision     int64           `json:"revision"`
	Payload      json.RawMessage `json:"payload,omitempty"`
	OriginNodeID string          `json:"originNodeId"`
	AppliedAt    time.Time       `json:"appliedAt"`
	// SchemaVersion is the payload's shape version for ResourceType.
	SchemaVersion int `json:"schemaVersion"`
	// Scope is the change's scope tags; pull uses them to pick recipients.
	Scope map[string]string `json:"scope"`
	// ChangeID is the node change that produced the entry (empty for entries
	// written before migration 0004, and for conflict resolutions).
	ChangeID string `json:"changeId,omitempty"`
	// Applied is set when the owning service applied the change: other nodes
	// and the origin see the official id and number.
	Applied *Applied `json:"applied,omitempty"`
}

// ConflictState is the lifecycle of a parked conflict.
type ConflictState string

const (
	ConflictPending  ConflictState = "pending"
	ConflictResolved ConflictState = "resolved"
)

// Resolution is how a parked conflict was settled.
type Resolution string

const (
	ResolveKeepServer Resolution = "keep_server" // discard the node's change
	ResolveKeepNode   Resolution = "keep_node"   // apply the node's change as-is
	ResolveMerged     Resolution = "merged"      // apply an operator-supplied merged payload
)

// Valid reports whether the resolution is one the gateway can apply.
func (r Resolution) Valid() bool {
	return r == ResolveKeepServer || r == ResolveKeepNode || r == ResolveMerged
}

// Conflict is a divergence parked for manual resolution.
type Conflict struct {
	ID             string          `json:"id"`
	ResourceType   string          `json:"resourceType"`
	ResourceID     string          `json:"resourceId"`
	NodeID         string          `json:"nodeId"`
	ChangeID       string          `json:"changeId"`
	Op             ChangeOp        `json:"op"`
	BaseRevision   int64           `json:"baseRevision"`
	ServerRevision int64           `json:"serverRevision"`
	NodePayload    json.RawMessage `json:"nodePayload,omitempty"`
	ServerPayload  json.RawMessage `json:"serverPayload,omitempty"`
	State          ConflictState   `json:"state"`
	Resolution     *Resolution     `json:"resolution,omitempty"`
	ResolvedBy     string          `json:"resolvedBy,omitempty"`
	ResolvedAt     *time.Time      `json:"resolvedAt,omitempty"`
	DetectedAt     time.Time       `json:"detectedAt"`
	// SchemaVersion and Scope come from the parked change, so a resolution
	// that applies the node's side writes a log entry nodes can receive.
	SchemaVersion int               `json:"schemaVersion"`
	Scope         map[string]string `json:"scope"`
	// UserID is the parked change's user, so a resolution in the node's
	// favour is applied through the owning service as that user.
	UserID string `json:"userId,omitempty"`
}

// Strategy is the automatic conflict-resolution policy.
type Strategy string

const (
	// StrategyLastWriteWins compares the node's edit stamp against the stamp
	// that produced the current central revision; the later edit wins.
	StrategyLastWriteWins Strategy = "last_write_wins"
	// StrategyServerWins always keeps the central record and rejects the node's
	// change. Safest for records the centre owns.
	StrategyServerWins Strategy = "server_wins"
	// StrategyNodeWins always applies the node's change. Appropriate when the
	// edge is the system of record (e.g. physical stock counts).
	StrategyNodeWins Strategy = "node_wins"
	// StrategyManual parks every conflict for a human. Nothing is lost and
	// nothing is guessed, at the cost of a queue that must be worked.
	StrategyManual Strategy = "manual"
)

// Valid reports whether the strategy is recognised.
func (s Strategy) Valid() bool {
	switch s {
	case StrategyLastWriteWins, StrategyServerWins, StrategyNodeWins, StrategyManual:
		return true
	}
	return false
}

// SyncStats summarises gateway state for the node/status endpoints.
type SyncStats struct {
	Nodes             int   `json:"nodes"`
	ActiveNodes       int   `json:"activeNodes"`
	Resources         int   `json:"resources"`
	PendingConflicts  int   `json:"pendingConflicts"`
	ResolvedConflicts int   `json:"resolvedConflicts"`
	LatestCursor      int64 `json:"latestCursor"`
}
