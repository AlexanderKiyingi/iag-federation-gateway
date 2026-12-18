// Package platformauthtest is a fake iag-authentication for tests: it serves
// a JWKS and signs RS256 tokens the real verifier accepts. Only test code
// imports it.
package platformauthtest

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// Issuer signs tokens and serves their public key.
type Issuer struct {
	JWKSURL  string
	Issuer   string
	Audience string
	key      *rsa.PrivateKey
}

const kid = "test-key"

// New starts the JWKS server; it stops when the test ends.
func New(t *testing.T, audience string) *Issuer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	doc, _ := json.Marshal(map[string]any{"keys": []map[string]string{{
		"kty": "RSA", "kid": kid, "use": "sig", "alg": "RS256",
		"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
		"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
	}}})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(doc)
	}))
	t.Cleanup(srv.Close)
	return &Issuer{JWKSURL: srv.URL, Issuer: "http://auth.test", Audience: audience, key: key}
}

// Sign returns a token carrying claims plus valid iss, aud and exp.
func (i *Issuer) Sign(t *testing.T, claims map[string]any) string {
	t.Helper()
	mc := jwt.MapClaims{"iss": i.Issuer, "aud": i.Audience, "exp": time.Now().Add(time.Hour).Unix()}
	for k, v := range claims {
		mc[k] = v
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, mc)
	tok.Header["kid"] = kid
	s, err := tok.SignedString(i.key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
