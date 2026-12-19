// Package middleware implements Bearer+aud authentication for inbound federation-gateway
// requests. Every request under /v1 must carry a verifiable JWT with
// aud=iag.federation-gateway; probe and root paths are public.
package middleware

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/alvor-technologies/iag-platform-go/apierr"
	"github.com/iag/federation-gateway/internal/platformauth"
)

const (
	claimsKey     = "iag.claims"
	nodeClaimsKey = "iag.node_claims"
)

type PlatformAuth struct {
	verifier *platformauth.Verifier
}

func NewPlatformAuth(verifier *platformauth.Verifier) *PlatformAuth {
	return &PlatformAuth{verifier: verifier}
}

func isPublicProbePath(path string) bool {
	switch path {
	case "/", "/health", "/healthz", "/ready":
		return true
	default:
		return false
	}
}

// AttachPrincipal verifies the inbound token and stores the claims on the
// context. Public probe paths pass through untouched.
func (m *PlatformAuth) AttachPrincipal() gin.HandlerFunc {
	return func(c *gin.Context) {
		if isPublicProbePath(c.Request.URL.Path) {
			c.Next()
			return
		}
		if m.verifier == nil {
			apierr.Write(c, http.StatusServiceUnavailable, apierr.CodeServiceUnavailable, "JWT verifier not configured")
			return
		}
		header := c.GetHeader("Authorization")
		if !strings.HasPrefix(header, "Bearer ") {
			apierr.Unauthorized(c, "missing bearer token")
			return
		}
		claims, node, err := m.verifier.VerifyWithNode(strings.TrimPrefix(header, "Bearer "))
		if err != nil {
			apierr.Unauthorized(c, "invalid or expired token")
			return
		}
		SetClaims(c, claims)
		SetNodeClaims(c, node)
		c.Next()
	}
}

// Claims returns the verified claims stored on the context.
func Claims(c *gin.Context) (*platformauth.Claims, bool) {
	v, ok := c.Get(claimsKey)
	if !ok {
		return nil, false
	}
	claims, ok := v.(*platformauth.Claims)
	return claims, ok
}

// ActorName resolves a human-readable actor label for audit fields.
func ActorName(c *gin.Context) string {
	claims, ok := Claims(c)
	if !ok || claims == nil {
		return "anonymous"
	}
	switch {
	case claims.Name != "":
		return claims.Name
	case claims.Email != "":
		return claims.Email
	case claims.ClientID != "":
		return "client:" + claims.ClientID
	case claims.Subject != "":
		return claims.Subject
	default:
		return "unknown"
	}
}

// PrincipalID returns a stable identifier for the verified caller, used to bind
// edge nodes to the account that registered them. Unlike ActorName it never
// falls back to display fields (name, email), which are not identities.
//
// A service-account token is identified by its client id ("client:<id>"); any
// other token by its subject ("sub:<subject>"). The prefixes keep the two
// namespaces apart so a user whose subject happens to equal a client id cannot
// claim that client's nodes. It returns "" when the token carries neither —
// callers must treat that as "no identity" and refuse.
func PrincipalID(c *gin.Context) string {
	claims, ok := Claims(c)
	if !ok || claims == nil {
		return ""
	}
	if claims.IsService() && claims.ClientID != "" {
		return "client:" + claims.ClientID
	}
	if claims.Subject != "" {
		return "sub:" + claims.Subject
	}
	if claims.ClientID != "" {
		return "client:" + claims.ClientID
	}
	return ""
}

// SetClaims stores verified claims on the context. AttachPrincipal is the only
// production caller; it is exported so handler tests can supply a principal
// without minting a signed token.
func SetClaims(c *gin.Context, claims *platformauth.Claims) {
	c.Set(claimsKey, claims)
}

// SetNodeClaims stores the token's site-node claims (node_id, site). Like
// SetClaims it is exported for handler tests.
func SetNodeClaims(c *gin.Context, nc platformauth.NodeClaims) {
	c.Set(nodeClaimsKey, nc)
}

// NodeClaims returns the token's site-node claims; zero for admins and
// ordinary service clients.
func NodeClaims(c *gin.Context) platformauth.NodeClaims {
	v, ok := c.Get(nodeClaimsKey)
	if !ok {
		return platformauth.NodeClaims{}
	}
	nc, _ := v.(platformauth.NodeClaims)
	return nc
}
