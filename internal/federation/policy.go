package federation

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/iag/federation-gateway/internal/applier"
	"github.com/iag/federation-gateway/internal/models"
)

// Policy is how the gateway treats one resource type.
type Policy struct {
	// Strategy settles a conflict on this type. Money and approvals park for a
	// human (manual); notes and measurements take the later edit
	// (last_write_wins).
	Strategy models.Strategy
	// Versions are the payload schema versions accepted as they are.
	Versions []int
	// Translator, when set, up-converts a change whose version is not in
	// Versions. Nil means no conversion: such a change gets upgrade_required.
	Translator Translator
	// Applier, when set, sends a change this gateway decides to apply to the
	// owning service's API, and the change counts as applied only once that
	// service has accepted it. Nil keeps the change in the gateway's central
	// store only. The service's base URL comes from Applier.BaseURLEnv.
	Applier *applier.Spec
}

// Policies is the per-resource-type policy table, keyed by the lowercase
// resourceType a node sends. A type that is not in the table is rejected:
// the gateway never guesses how to merge a record it has not been told about.
type Policies map[string]Policy

// DefaultPolicies is the table the gateway serves with.
//
// To add a resource type, add one line here and ship it in a PR:
//
//	"<resource_type>": {Strategy: models.Strategy<...>, Versions: []int{1}},
//
// Pick the strategy by what a wrong automatic merge would cost:
//   - anything that moves money or records an approval: StrategyManual (a
//     person settles the conflict in the queue), or StrategyServerWins if the
//     centre owns the record;
//   - observations where the later reading is the truth (notes, readings,
//     measurements): StrategyLastWriteWins;
//   - records the edge is the system of record for (a physical count taken at
//     the site): StrategyNodeWins.
//
// When a type's payload shape changes, add the new version to Versions. If
// older nodes still send the old shape and it can be converted, set a
// Translator; otherwise drop the old version and those nodes get
// upgrade_required until they update. The policy test suite checks every entry.
//
// To send a type to its owning service instead of keeping it here only, set
// Applier (the service must accept Idempotency-Key and X-On-Behalf-Of, WP1):
//
//	"grn": {Strategy: models.StrategyServerWins, Versions: []int{1}, Applier: &applier.Spec{
//		Service: "warehouse", BaseURLEnv: "WAREHOUSE_API_URL", Audience: "iag.warehouse",
//		Path: "/v1/grns", NumberField: "grnNumber"}},
//
// The gateway then refuses to boot until the BaseURLEnv variable is set.
var DefaultPolicies = Policies{
	// Money and approvals: a wrong automatic merge moves cash or grants
	// something nobody approved. Park for a human.
	"payment":  {Strategy: models.StrategyManual, Versions: []int{1}},
	"approval": {Strategy: models.StrategyManual, Versions: []int{1}},

	// Notes and measurements: the later edit is the better one.
	"note":        {Strategy: models.StrategyLastWriteWins, Versions: []int{1}},
	"measurement": {Strategy: models.StrategyLastWriteWins, Versions: []int{1}},
}

// Lookup returns the policy for a resource type.
func (p Policies) Lookup(resourceType string) (Policy, bool) {
	pol, ok := p[strings.ToLower(strings.TrimSpace(resourceType))]
	return pol, ok
}

// Validate checks every entry, so a typo in the table fails the boot (and the
// test suite) instead of changing merge behaviour quietly.
func (p Policies) Validate() error {
	if len(p) == 0 {
		return errors.New("policy table is empty: every push would be rejected")
	}
	for name, pol := range p {
		if name == "" || name != strings.ToLower(strings.TrimSpace(name)) {
			return fmt.Errorf("policy %q: resource type must be lowercase with no surrounding spaces", name)
		}
		if !pol.Strategy.Valid() {
			return fmt.Errorf("policy %q: invalid strategy %q", name, pol.Strategy)
		}
		if len(pol.Versions) == 0 {
			return fmt.Errorf("policy %q: no supported schema versions", name)
		}
		for _, v := range pol.Versions {
			if v < 1 {
				return fmt.Errorf("policy %q: schema version %d must be 1 or more", name, v)
			}
		}
		if pol.Applier != nil {
			if err := pol.Applier.Validate(); err != nil {
				return fmt.Errorf("policy %q: %w", name, err)
			}
		}
	}
	return nil
}

// ApplierSpecs returns the HTTP applier declared for each resource type that
// has one.
func (p Policies) ApplierSpecs() map[string]applier.Spec {
	out := map[string]applier.Spec{}
	for name, pol := range p {
		if pol.Applier != nil {
			out[name] = *pol.Applier
		}
	}
	return out
}

// PolicyInfo is one row of the table as reported by /v1/status.
type PolicyInfo struct {
	ResourceType   string          `json:"resourceType"`
	Strategy       models.Strategy `json:"strategy"`
	SchemaVersions []int           `json:"schemaVersions"`
	Translates     bool            `json:"translatesOlderVersions"`
	// AppliedBy names the owning service a change of this type is applied
	// through; empty means the gateway's central store only.
	AppliedBy string `json:"appliedBy,omitempty"`
}

// Describe lists the table in resource-type order.
func (p Policies) Describe() []PolicyInfo {
	out := make([]PolicyInfo, 0, len(p))
	for name, pol := range p {
		info := PolicyInfo{
			ResourceType: name, Strategy: pol.Strategy,
			SchemaVersions: slices.Clone(pol.Versions), Translates: pol.Translator != nil,
		}
		if pol.Applier != nil {
			info.AppliedBy = pol.Applier.Service
			if info.AppliedBy == "" {
				info.AppliedBy = pol.Applier.BaseURLEnv
			}
		}
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ResourceType < out[j].ResourceType })
	return out
}

// ---------------------------------------------------------------- versions

// ErrNoTranslation is what a Translator returns when it cannot convert the
// version it was given. The change then gets upgrade_required.
var ErrNoTranslation = errors.New("no translation for this schema version")

// Translator up-converts a payload written at an older schema version.
//
// Upgrade returns the converted payload and the version it now has; that
// version must be one the policy accepts. Return ErrNoTranslation for a
// version it does not handle. Any other error rejects the change (the payload
// was malformed for its declared version).
type Translator interface {
	Upgrade(fromVersion int, payload json.RawMessage) (json.RawMessage, int, error)
}

// TranslatorFunc adapts a function to Translator.
type TranslatorFunc func(fromVersion int, payload json.RawMessage) (json.RawMessage, int, error)

func (f TranslatorFunc) Upgrade(from int, payload json.RawMessage) (json.RawMessage, int, error) {
	return f(from, payload)
}

// NoopTranslator relabels the listed older versions as To, payload unchanged.
// Use it when a version bump did not change the shape of the old payload in a
// way that matters (for example a new optional field).
type NoopTranslator struct {
	From []int
	To   int
}

func (n NoopTranslator) Upgrade(from int, payload json.RawMessage) (json.RawMessage, int, error) {
	if slices.Contains(n.From, from) {
		return payload, n.To, nil
	}
	return nil, 0, ErrNoTranslation
}

// AdmitResult is the policy's verdict on a change before any merge happens.
type AdmitResult struct {
	// Outcome is empty when the change was admitted. Otherwise it is either
	// final (rejected) or a version hold (upgrade_required, server_behind):
	// see Held.
	Outcome models.ChangeOutcome
	Reason  string
	// Policy is the matched policy (zero when the type is unknown).
	Policy Policy
	// Change is the change to merge: payload and SchemaVersion as stored,
	// after any translation.
	Change models.Change
}

// Admitted reports whether the change may go on to conflict detection.
func (a AdmitResult) Admitted() bool { return a.Outcome == "" }

// Held reports a version mismatch. It is never final, because a site's data
// would be lost: the caller records nothing and does not use up the seq, so
// the change (and every later one from the node) waits and the same changeId
// is processed normally when resent.
func (a AdmitResult) Held() bool {
	return a.Outcome == models.OutcomeUpgradeRequired || a.Outcome == models.OutcomeServerBehind
}

// Admit checks a change against the table: is its resource type known, does
// it carry scope tags, and is its schema version accepted (or convertible)?
// It is pure, like Decide.
func (p Policies) Admit(ch models.Change) AdmitResult {
	pol, ok := p.Lookup(ch.ResourceType)
	if !ok {
		return AdmitResult{
			Outcome: models.OutcomeRejected, Change: ch,
			Reason: fmt.Sprintf("resource type %q has no conflict policy on the gateway; it must be added before nodes can sync it", ch.ResourceType),
		}
	}
	if len(ch.Scope) == 0 {
		return AdmitResult{
			Outcome: models.OutcomeRejected, Change: ch, Policy: pol,
			Reason: `scope is required (for example {"site":"KAM-01"}); an untagged change could not be delivered to any node`,
		}
	}

	ver := ch.EffectiveSchemaVersion()
	if ver < 0 {
		return AdmitResult{
			Outcome: models.OutcomeRejected, Change: ch, Policy: pol,
			Reason: fmt.Sprintf("schemaVersion %d is not valid", ch.SchemaVersion),
		}
	}
	if slices.Contains(pol.Versions, ver) {
		ch.SchemaVersion = ver
		return AdmitResult{Policy: pol, Change: ch}
	}

	// Newer than anything the server accepts: the server is behind. No
	// translator can help, since translators only up-convert.
	if ver > slices.Max(pol.Versions) {
		return AdmitResult{
			Outcome: models.OutcomeServerBehind, Change: ch, Policy: pol,
			Reason: fmt.Sprintf("%s schemaVersion %d is newer than the gateway accepts (%v); held until the gateway is upgraded, keep it queued and resend",
				ch.ResourceType, ver, pol.Versions),
		}
	}
	upgradeRequired := func(why string) AdmitResult {
		return AdmitResult{
			Outcome: models.OutcomeUpgradeRequired, Change: ch, Policy: pol,
			Reason: fmt.Sprintf("%s schemaVersion %d is no longer accepted (accepted: %v)%s; held, keep it queued and resend after upgrading the node",
				ch.ResourceType, ver, pol.Versions, why),
		}
	}
	if pol.Translator == nil {
		return upgradeRequired("")
	}
	payload, to, err := pol.Translator.Upgrade(ver, ch.Payload)
	switch {
	case errors.Is(err, ErrNoTranslation):
		return upgradeRequired("")
	case err != nil:
		return AdmitResult{
			Outcome: models.OutcomeRejected, Change: ch, Policy: pol,
			Reason: fmt.Sprintf("could not convert %s from schemaVersion %d: %v", ch.ResourceType, ver, err),
		}
	case !slices.Contains(pol.Versions, to):
		return upgradeRequired(fmt.Sprintf("; translator produced unsupported version %d", to))
	}
	ch.Payload, ch.SchemaVersion = payload, to
	return AdmitResult{Policy: pol, Change: ch}
}

// ---------------------------------------------------------------- sequence

// SeqVerdict is what the node sequence check decided.
type SeqVerdict int

const (
	// SeqNext is the expected next change: settle it and advance.
	SeqNext SeqVerdict = iota
	// SeqGap means at least one earlier change is missing: hold this one.
	SeqGap
	// SeqReused means the seq was already settled under a different changeId.
	SeqReused
	// SeqMissing means the change carries no usable seq.
	SeqMissing
)

// CheckSeq places a change's seq against the last seq settled for its node.
// It is only consulted for a changeId the gateway has not seen; a known
// changeId is a replay whatever its seq.
func CheckSeq(seq, lastSettled int64) SeqVerdict {
	switch {
	case seq <= 0:
		return SeqMissing
	case seq == lastSettled+1:
		return SeqNext
	case seq > lastSettled+1:
		return SeqGap
	default:
		return SeqReused
	}
}
