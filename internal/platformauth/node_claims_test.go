package platformauth_test

import (
	"context"
	"strings"
	"testing"

	"github.com/iag/federation-gateway/internal/platformauth"
	"github.com/iag/federation-gateway/internal/platformauth/platformauthtest"
)

func TestVerifyWithNodeReadsTheSiteNodeClaims(t *testing.T) {
	iss := platformauthtest.New(t, "iag.federation-gateway")
	v := platformauth.NewVerifier(iss.JWKSURL, iss.Issuer, iss.Audience)
	if err := v.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}

	tok := iss.Sign(t, map[string]any{
		"principal_type": "service", "client_id": "site-node-depot-1",
		"node_id": " DEPOT-1 ", "site": "KAM-01", "permissions": []string{"federation.sync"},
	})
	claims, nc, err := v.VerifyWithNode(tok)
	if err != nil {
		t.Fatal(err)
	}
	if nc.NodeID != "DEPOT-1" || nc.Site != "KAM-01" || !nc.IsNode() || claims.ClientID != "site-node-depot-1" {
		t.Fatalf("claims %+v node %+v", claims, nc)
	}

	// Admins and ordinary service clients carry neither.
	_, nc, err = v.VerifyWithNode(iss.Sign(t, map[string]any{"principal_type": "service", "client_id": "iag-crm"}))
	if err != nil || nc.IsNode() || nc.Site != "" {
		t.Fatalf("plain service token: %+v %v", nc, err)
	}

	// A node_id that is not a string is refused, not read as "no node".
	if _, _, err := v.VerifyWithNode(iss.Sign(t, map[string]any{"node_id": 7})); err == nil {
		t.Fatal("numeric node_id accepted")
	}

	// The claims are read only from a token that verifies.
	forged := iss.Sign(t, map[string]any{"node_id": "DEPOT-1"})
	parts := strings.Split(forged, ".")
	parts[2] = strings.Repeat("A", len(parts[2]))
	if _, _, err := v.VerifyWithNode(strings.Join(parts, ".")); err == nil {
		t.Fatal("token with a bad signature accepted")
	}
}
