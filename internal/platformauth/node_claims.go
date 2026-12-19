package platformauth

import (
	"fmt"
	"strings"

	"github.com/golang-jwt/jwt/v5"
)

// NodeClaims are the site-node claims iag-authentication puts in a token it
// issues to an enrolled edge node: node_id (e.g. DEPOT-1) and site (e.g.
// KAM-01). The shared authclient.Claims does not carry them, so the gateway
// reads them itself. Both are empty for admins and ordinary service clients.
type NodeClaims struct {
	NodeID string `json:"node_id,omitempty"`
	Site   string `json:"site,omitempty"`
}

// IsNode reports whether the token was issued to one specific node.
func (n NodeClaims) IsNode() bool { return n.NodeID != "" }

// ParseNodeClaims reads node_id and site from a token's payload.
//
// It does NOT check the signature: call it only on a token Verify has already
// accepted (VerifyWithNode does both). A claim of the wrong type is an error,
// so a malformed token is refused rather than read as "not a node".
func ParseNodeClaims(token string) (NodeClaims, error) {
	mc := jwt.MapClaims{}
	if _, _, err := jwt.NewParser().ParseUnverified(token, mc); err != nil {
		return NodeClaims{}, err
	}
	var out NodeClaims
	for key, dst := range map[string]*string{"node_id": &out.NodeID, "site": &out.Site} {
		v, ok := mc[key]
		if !ok || v == nil {
			continue
		}
		s, ok := v.(string)
		if !ok {
			return NodeClaims{}, fmt.Errorf("claim %s must be a string", key)
		}
		*dst = strings.TrimSpace(s)
	}
	return out, nil
}

// VerifyWithNode verifies the token and then reads its node claims.
func (v *Verifier) VerifyWithNode(token string) (*Claims, NodeClaims, error) {
	claims, err := v.Verify(token)
	if err != nil {
		return nil, NodeClaims{}, err
	}
	nc, err := ParseNodeClaims(token)
	if err != nil {
		return nil, NodeClaims{}, err
	}
	return claims, nc, nil
}
