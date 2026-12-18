package federation

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/iag/federation-gateway/internal/applier"
	"github.com/iag/federation-gateway/internal/models"
)

func TestDefaultPoliciesAreValid(t *testing.T) {
	if err := DefaultPolicies.Validate(); err != nil {
		t.Fatal(err)
	}
}

// The seeded examples carry the rule the table exists for: money and
// approvals are never merged automatically; notes and readings take the later
// edit.
func TestDefaultPoliciesSeeds(t *testing.T) {
	want := map[string]models.Strategy{
		"payment":     models.StrategyManual,
		"approval":    models.StrategyManual,
		"note":        models.StrategyLastWriteWins,
		"measurement": models.StrategyLastWriteWins,
	}
	for typ, strat := range want {
		pol, ok := DefaultPolicies.Lookup(typ)
		if !ok {
			t.Errorf("%s: missing from DefaultPolicies", typ)
			continue
		}
		if pol.Strategy != strat {
			t.Errorf("%s: strategy %s, want %s", typ, pol.Strategy, strat)
		}
	}
}

func TestPoliciesValidateCatchesMistakes(t *testing.T) {
	cases := map[string]Policies{
		"empty":       {},
		"bad strat":   {"note": {Strategy: "lastwritewins", Versions: []int{1}}},
		"no versions": {"note": {Strategy: models.StrategyManual}},
		"version 0":   {"note": {Strategy: models.StrategyManual, Versions: []int{0}}},
		"upper case":  {"Note": {Strategy: models.StrategyManual, Versions: []int{1}}},
		"applier without path": {"grn": {Strategy: models.StrategyManual, Versions: []int{1},
			Applier: &applier.Spec{BaseURLEnv: "WAREHOUSE_API_URL", Audience: "iag.warehouse"}}},
		"applier without env": {"grn": {Strategy: models.StrategyManual, Versions: []int{1},
			Applier: &applier.Spec{Audience: "iag.warehouse", Path: "/v1/grns"}}},
	}
	for name, p := range cases {
		if err := p.Validate(); err == nil {
			t.Errorf("%s: expected Validate to fail", name)
		}
	}
}

func scoped(typ string, ver int) models.Change {
	return models.Change{
		ChangeID: "c1", ResourceType: typ, ResourceID: "r1", Op: models.OpUpsert,
		SchemaVersion: ver, Scope: map[string]string{"site": "KAM-01"},
		Payload: json.RawMessage(`{"v":1}`),
	}
}

func TestAdmitUnknownTypeIsRejected(t *testing.T) {
	a := DefaultPolicies.Admit(scoped("spaceship", 1))
	if a.Admitted() || a.Outcome != models.OutcomeRejected {
		t.Fatalf("unknown type admitted: %+v", a)
	}
	if !strings.Contains(a.Reason, "spaceship") || !strings.Contains(a.Reason, "no conflict policy") {
		t.Errorf("reason should name the type and the missing policy: %q", a.Reason)
	}
}

func TestAdmitRequiresScope(t *testing.T) {
	ch := scoped("note", 1)
	ch.Scope = nil
	a := DefaultPolicies.Admit(ch)
	if a.Outcome != models.OutcomeRejected || !strings.Contains(a.Reason, "scope") {
		t.Fatalf("unscoped change: %+v", a)
	}
}

func TestAdmitOmittedVersionIsOne(t *testing.T) {
	a := DefaultPolicies.Admit(scoped("note", 0))
	if !a.Admitted() || a.Change.SchemaVersion != 1 {
		t.Fatalf("omitted schemaVersion: %+v", a)
	}
	if a.Policy.Strategy != models.StrategyLastWriteWins {
		t.Errorf("policy strategy = %s", a.Policy.Strategy)
	}
}

// A node newer than the server: server_behind. A node older than the server
// with no translator: upgrade_required. Both are holds, never final.
func TestAdmitVersionMismatchDirections(t *testing.T) {
	for _, v := range []int{2, 7} {
		a := DefaultPolicies.Admit(scoped("payment", v))
		if a.Outcome != models.OutcomeServerBehind || !a.Held() {
			t.Errorf("payment v%d: %+v, want held server_behind", v, a)
		}
	}
	p := Policies{"note": {Strategy: models.StrategyLastWriteWins, Versions: []int{2, 4}}}
	for v, want := range map[int]models.ChangeOutcome{
		1: models.OutcomeUpgradeRequired, // older than all, no translator
		3: models.OutcomeUpgradeRequired, // in between, not accepted
		5: models.OutcomeServerBehind,    // newer than all
	} {
		a := p.Admit(scoped("note", v))
		if a.Outcome != want || !a.Held() {
			t.Errorf("note v%d: %+v, want held %s", v, a, want)
		}
	}
	for _, v := range []int{2, 4} {
		if a := p.Admit(scoped("note", v)); !a.Admitted() || a.Held() {
			t.Errorf("note v%d: %+v, want admitted", v, a)
		}
	}
	// Refusals that are not about versions are final, not holds.
	if a := p.Admit(scoped("spaceship", 1)); a.Held() {
		t.Errorf("unknown type must not be a hold: %+v", a)
	}
}

func TestAdmitTranslatorUpConverts(t *testing.T) {
	p := Policies{"note": {
		Strategy: models.StrategyLastWriteWins, Versions: []int{2},
		Translator: TranslatorFunc(func(from int, payload json.RawMessage) (json.RawMessage, int, error) {
			if from != 1 {
				return nil, 0, ErrNoTranslation
			}
			return json.RawMessage(`{"v":2}`), 2, nil
		}),
	}}
	a := p.Admit(scoped("note", 1))
	if !a.Admitted() || a.Change.SchemaVersion != 2 || string(a.Change.Payload) != `{"v":2}` {
		t.Fatalf("translated: %+v", a)
	}
	// A version newer than the table is the server's problem, translator or not.
	if a := p.Admit(scoped("note", 3)); a.Outcome != models.OutcomeServerBehind {
		t.Fatalf("v3: %+v", a)
	}
	// An older version the translator does not handle still needs an upgrade.
	q := Policies{"note": {Strategy: models.StrategyLastWriteWins, Versions: []int{3},
		Translator: NoopTranslator{From: []int{2}, To: 3}}}
	if a := q.Admit(scoped("note", 1)); a.Outcome != models.OutcomeUpgradeRequired {
		t.Fatalf("v1 without a translation: %+v", a)
	}
}

func TestAdmitNoopTranslator(t *testing.T) {
	p := Policies{"note": {
		Strategy: models.StrategyLastWriteWins, Versions: []int{2},
		Translator: NoopTranslator{From: []int{1}, To: 2},
	}}
	a := p.Admit(scoped("note", 1))
	if !a.Admitted() || a.Change.SchemaVersion != 2 || string(a.Change.Payload) != `{"v":1}` {
		t.Fatalf("noop: %+v", a)
	}
}

func TestAdmitTranslatorFailures(t *testing.T) {
	broken := Policies{"note": {
		Strategy: models.StrategyLastWriteWins, Versions: []int{2},
		Translator: TranslatorFunc(func(int, json.RawMessage) (json.RawMessage, int, error) {
			return nil, 0, errors.New("payload has no qty")
		}),
	}}
	if a := broken.Admit(scoped("note", 1)); a.Outcome != models.OutcomeRejected || a.Held() {
		t.Errorf("translator error: %+v, want rejected (final)", a)
	}
	wrongTarget := Policies{"note": {
		Strategy: models.StrategyLastWriteWins, Versions: []int{2},
		Translator: NoopTranslator{From: []int{1}, To: 5},
	}}
	if a := wrongTarget.Admit(scoped("note", 1)); a.Outcome != models.OutcomeUpgradeRequired {
		t.Errorf("translator to unsupported version: %+v, want upgrade_required", a)
	}
}

func TestDescribeIsSorted(t *testing.T) {
	d := DefaultPolicies.Describe()
	if len(d) != len(DefaultPolicies) {
		t.Fatalf("describe len %d", len(d))
	}
	for i := 1; i < len(d); i++ {
		if d[i-1].ResourceType >= d[i].ResourceType {
			t.Fatalf("not sorted: %v", d)
		}
	}
}

func TestCheckSeq(t *testing.T) {
	cases := []struct {
		seq, last int64
		want      SeqVerdict
	}{
		{1, 0, SeqNext},
		{6, 5, SeqNext},
		{7, 5, SeqGap},
		{2, 0, SeqGap},
		{5, 5, SeqReused},
		{1, 5, SeqReused},
		{0, 5, SeqMissing},
		{-1, 0, SeqMissing},
	}
	for _, tc := range cases {
		if got := CheckSeq(tc.seq, tc.last); got != tc.want {
			t.Errorf("CheckSeq(%d, %d) = %v, want %v", tc.seq, tc.last, got, tc.want)
		}
	}
}

func TestApplierSpecsAndDescribe(t *testing.T) {
	p := Policies{
		"grn": {Strategy: models.StrategyManual, Versions: []int{1}, Applier: &applier.Spec{
			Service: "warehouse", BaseURLEnv: "WAREHOUSE_API_URL", Audience: "iag.warehouse", Path: "/v1/grns"}},
		"note": {Strategy: models.StrategyLastWriteWins, Versions: []int{1}},
	}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	specs := p.ApplierSpecs()
	if len(specs) != 1 || specs["grn"].Service != "warehouse" {
		t.Fatalf("specs = %+v", specs)
	}
	for _, info := range p.Describe() {
		want := map[string]string{"grn": "warehouse", "note": ""}[info.ResourceType]
		if info.AppliedBy != want {
			t.Errorf("%s appliedBy = %q, want %q", info.ResourceType, info.AppliedBy, want)
		}
	}
	// The shipped table declares no appliers yet: nothing needs a service URL to boot.
	if n := len(DefaultPolicies.ApplierSpecs()); n != 0 {
		t.Errorf("DefaultPolicies declares %d appliers; update the README's env list with each one", n)
	}
}
