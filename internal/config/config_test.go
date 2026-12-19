package config

import (
	"strings"
	"testing"
	"time"
)

func baseConfig() Config {
	return Config{
		DatabaseURL:  "postgres://localhost/db",
		Audience:     "iag.federation-gateway",
		JWKSURL:      "http://localhost:3001/.well-known/jwks.json",
		MaxPushBatch: 200,
		MaxPullBatch: 500,
		CORSOrigin:   "https://example.com",
	}
}

func TestValidate_acceptsSaneConfig(t *testing.T) {
	if err := baseConfig().Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
}

// CONFLICT_STRATEGY was replaced by the per-resource-type policy table. A
// value left on a host must not stop the boot; main logs that it is ignored.
func TestLoad_ignoresRetiredConflictStrategy(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://x/y")
	t.Setenv("CONFLICT_STRATEGY", "whatever")
	if _, err := Load(); err != nil {
		t.Fatalf("a leftover CONFLICT_STRATEGY must not fail the boot: %v", err)
	}
}

func TestValidate_requiresDatabaseURL(t *testing.T) {
	c := baseConfig()
	c.DatabaseURL = ""
	if err := c.Validate(); err == nil {
		t.Fatal("expected missing DATABASE_URL to be rejected")
	}
}

func TestValidate_productionGuards(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{"wildcard cors", func(c *Config) { c.CORSOrigin = "*" }, "ALLOWED_ORIGINS"},
		{"short secret", func(c *Config) { c.ServiceClientSecret = "tooshort" }, "SERVICE_CLIENT_SECRET"},
		{"automigrate on", func(c *Config) { c.AutoMigrate = true }, "AUTO_MIGRATE"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := baseConfig()
			c.Environment = "production"
			c.ServiceClientSecret = "a-sufficiently-long-secret"
			c.AutoMigrate = false
			tc.mutate(&c)
			err := c.Validate()
			if err == nil {
				t.Fatalf("expected production guard to reject %s", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q should mention %q", err, tc.want)
			}
		})
	}
}

func TestValidate_devAllowsLooseSettings(t *testing.T) {
	c := baseConfig()
	c.Environment = "development"
	c.CORSOrigin = "*"
	c.AutoMigrate = true
	c.ServiceClientSecret = ""
	if err := c.Validate(); err != nil {
		t.Fatalf("dev config rejected: %v", err)
	}
}

func TestStrictRBACOnlyInProduction(t *testing.T) {
	c := baseConfig()
	c.Environment = "development"
	if c.StrictRBAC() {
		t.Error("dev should not enforce strict RBAC")
	}
	c.Environment = "production"
	if !c.StrictRBAC() {
		t.Error("production must enforce strict RBAC")
	}
}

func TestListenAddrNormalisation(t *testing.T) {
	t.Setenv("PORT", "4021")
	if got := ListenAddr(); got != ":4021" {
		t.Fatalf("ListenAddr() = %q, want :4021", got)
	}
}

func TestValidate_applierTimeoutBounds(t *testing.T) {
	for _, tc := range []struct {
		seconds int
		ok      bool
	}{{0, true}, {15, true}, {20, true}, {21, false}, {-1, false}} {
		c := baseConfig()
		c.ApplierTimeout = time.Duration(tc.seconds) * time.Second
		if err := c.Validate(); (err == nil) != tc.ok {
			t.Errorf("%d s: err = %v, want ok=%v", tc.seconds, err, tc.ok)
		}
	}
}

func TestLoad_applierTimeout(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("APPLIER_TIMEOUT_SECONDS", "")
	if c, err := Load(); err != nil || c.ApplierTimeout != 15*time.Second {
		t.Fatalf("default: %v %v", c.ApplierTimeout, err)
	}
	t.Setenv("APPLIER_TIMEOUT_SECONDS", "0")
	if _, err := Load(); err == nil {
		t.Fatal("APPLIER_TIMEOUT_SECONDS=0 should be refused")
	}
}
