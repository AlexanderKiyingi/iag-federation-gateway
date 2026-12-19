package store_test

import (
	"context"
	"testing"

	"github.com/iag/federation-gateway/internal/models"
	"github.com/iag/federation-gateway/internal/store"
)

func registerWithSite(t *testing.T, s *store.Store, id, site string) models.Node {
	t.Helper()
	n, err := s.RegisterNode(context.Background(), models.Node{
		NodeID: id, Kind: "site-node", OwnerPrincipal: "client:" + id, Site: site,
	})
	if err != nil {
		t.Fatalf("register %s: %v", id, err)
	}
	return n
}

func pulledScoped(t *testing.T, s *store.Store, nodeID, claimSite string) []string {
	t.Helper()
	entries, err := s.PullScoped(context.Background(), 0, 100, nodeID, claimSite)
	if err != nil {
		t.Fatalf("pull %s: %v", nodeID, err)
	}
	ids := []string{}
	for _, e := range entries {
		ids = append(ids, e.ResourceID)
	}
	return ids
}

func TestSiteClaimIsRecordedAndBecomesTheClaimScopeRow(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	if n := registerWithSite(t, s, "DEPOT-1", "KAM-01"); n.Site != "KAM-01" {
		t.Fatalf("site not recorded: %+v", n)
	}
	tags, _ := s.ListNodeScope(ctx, "DEPOT-1")
	if len(tags) != 1 || tags[0] != (models.ScopeTag{Key: "site", Value: "KAM-01", Source: models.ScopeSourceClaim}) {
		t.Fatalf("scope = %+v", tags)
	}

	// An operator adds a site; the claim row stays.
	if _, err := s.SetNodeScope(ctx, "DEPOT-1", []models.ScopeTag{{Key: "site", Value: "MBA-02", Source: "claim"}}); err != nil {
		t.Fatal(err)
	}
	tags, _ = s.ListNodeScope(ctx, "DEPOT-1")
	if len(tags) != 2 || tags[0].Source != models.ScopeSourceClaim || tags[1] != (models.ScopeTag{Key: "site", Value: "MBA-02", Source: models.ScopeSourceAdmin}) {
		t.Fatalf("scope after PUT = %+v (a PUT cannot write claim rows)", tags)
	}

	// The node moves: the claim row follows the token, the admin row stays.
	registerWithSite(t, s, "DEPOT-1", "JIN-03")
	tags, _ = s.ListNodeScope(ctx, "DEPOT-1")
	if len(tags) != 2 || tags[0].Value != "JIN-03" || tags[1].Value != "MBA-02" {
		t.Fatalf("scope after move = %+v", tags)
	}
	// Registering without a site claim leaves the recorded site alone.
	if n := registerWithSite(t, s, "DEPOT-1", ""); n.Site != "JIN-03" {
		t.Fatalf("site cleared by a claimless registration: %+v", n)
	}
}

func TestPullWithASiteClaimSeesOnlyThatSiteAndAdminAdditions(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "author")
	registerWithSite(t, s, "DEPOT-1", "KAM-01")
	out, err := s.ApplyPush(ctx, "author", []models.Change{
		scopedUpsert("c1", "r-kam", 1, map[string]string{"site": "KAM-01"}),
		scopedUpsert("c2", "r-mba", 2, map[string]string{"site": "MBA-02"}),
		scopedUpsert("c3", "r-jin", 3, map[string]string{"site": "JIN-03"}),
	}, onePolicy(models.StrategyLastWriteWins), nil)
	if err != nil || out[2].Outcome != models.OutcomeApplied {
		t.Fatalf("seed: %v %+v", err, out)
	}

	if got := pulledScoped(t, s, "DEPOT-1", "KAM-01"); !sameIDs(got, "r-kam") {
		t.Fatalf("claim KAM-01 sees %v", got)
	}
	// The token now names another site (the node moved, not yet
	// re-registered): the stale KAM-01 claim row is ignored.
	if got := pulledScoped(t, s, "DEPOT-1", "JIN-03"); !sameIDs(got, "r-jin") {
		t.Fatalf("claim JIN-03 sees %v", got)
	}
	// An operator explicitly adds MBA-02.
	if _, err := s.SetNodeScope(ctx, "DEPOT-1", []models.ScopeTag{{Key: "site", Value: "MBA-02"}}); err != nil {
		t.Fatal(err)
	}
	if got := pulledScoped(t, s, "DEPOT-1", "KAM-01"); !sameIDs(got, "r-kam", "r-mba") {
		t.Fatalf("claim KAM-01 + admin MBA-02 sees %v", got)
	}
	// Without a claim (admin or ordinary service token), every row counts,
	// as before.
	if got := pulledScoped(t, s, "DEPOT-1", ""); !sameIDs(got, "r-kam", "r-mba") {
		t.Fatalf("no claim sees %v", got)
	}
}
