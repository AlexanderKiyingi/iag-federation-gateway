// Package config loads the federation-gateway runtime configuration from the
// environment. The gateway is a central service: it accepts platform Bearer
// tokens (aud=iag.federation-gateway) from both operators and edge-node service
// accounts, and mints its own service token only to register its permission
// catalogue with iag-authentication.
package config

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/alvor-technologies/iag-platform-go/corsenv"
	"github.com/alvor-technologies/iag-platform-go/runtimeenv"
)

type Config struct {
	ServiceName string
	Addr        string
	Environment string
	DatabaseURL string

	// Inbound auth (verified on every /v1 request).
	JWTIssuer string
	JWKSURL   string
	Audience  string

	// Outbound service-account auth (permission-catalogue registration).
	ServiceClientID     string
	ServiceClientSecret string
	AuthTokenURL        string

	CORSOrigin  string
	AutoMigrate bool

	// MaxPushBatch caps how many changes one push may carry. A push is applied
	// in a single transaction, so an unbounded batch would hold row locks for
	// as long as it takes to process — starving other nodes.
	MaxPushBatch int
	// MaxPullBatch caps a delta pull.
	MaxPullBatch int

	EventBusEnabled bool
	KafkaBrokers    []string

	ReadTimeout  time.Duration
	WriteTimeout time.Duration

	// ApplierTimeout bounds one call to an owning service (APPLIER_TIMEOUT_SECONDS).
	ApplierTimeout time.Duration
}

func Load() (Config, error) {
	env := strings.ToLower(strings.TrimSpace(envOr("ENVIRONMENT", envOr("APP_ENV", "development"))))
	issuer := envOr("JWT_ISSUER", "http://localhost:3001")

	cfg := Config{
		ServiceName: envOr("SERVICE_NAME", "federation-gateway"),
		Addr:        ListenAddr(),
		Environment: env,
		DatabaseURL: strings.TrimSpace(os.Getenv("DATABASE_URL")),

		JWTIssuer: issuer,
		JWKSURL:   envOr("JWKS_URL", strings.TrimRight(issuer, "/")+"/.well-known/jwks.json"),
		Audience:  envOr("AUDIENCE", "iag.federation-gateway"),

		ServiceClientID:     envOr("SERVICE_CLIENT_ID", "iag-federation-gateway"),
		ServiceClientSecret: strings.TrimSpace(os.Getenv("SERVICE_CLIENT_SECRET")),
		AuthTokenURL:        envOr("AUTH_TOKEN_URL", strings.TrimRight(issuer, "/")+"/oauth/token"),

		CORSOrigin:  corsenv.Allowlist(corsenv.DefaultDevOrigins),
		AutoMigrate: envOr("AUTO_MIGRATE", "true") != "false",

		MaxPushBatch: intOr("MAX_PUSH_BATCH", 200),
		MaxPullBatch: intOr("MAX_PULL_BATCH", 500),

		EventBusEnabled: strings.EqualFold(os.Getenv("EVENT_BUS_ENABLED"), "true"),
		KafkaBrokers:    parseList(os.Getenv("KAFKA_BROKERS")),

		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,

		ApplierTimeout: applierTimeout(),
	}
	return cfg, cfg.Validate()
}

func (c Config) Validate() error {
	if c.DatabaseURL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if c.Audience == "" {
		return fmt.Errorf("AUDIENCE is required (e.g. iag.federation-gateway)")
	}
	if c.JWKSURL == "" {
		return fmt.Errorf("JWKS_URL is required")
	}
	if c.MaxPushBatch <= 0 {
		return fmt.Errorf("MAX_PUSH_BATCH must be positive")
	}
	if c.MaxPullBatch <= 0 {
		return fmt.Errorf("MAX_PULL_BATCH must be positive")
	}
	// A push spends at most 20 s settling changes inside the 30 s write
	// timeout; one service call must fit well inside that.
	if c.ApplierTimeout < 0 || c.ApplierTimeout > 20*time.Second {
		return fmt.Errorf("APPLIER_TIMEOUT_SECONDS must be between 1 and 20")
	}
	if c.IsProduction() {
		if c.HasWildcardCORS() {
			return fmt.Errorf("set ALLOWED_ORIGINS in production (not *)")
		}
		if len(strings.TrimSpace(c.ServiceClientSecret)) < 16 {
			return fmt.Errorf("SERVICE_CLIENT_SECRET must be at least 16 characters in production")
		}
		if c.AutoMigrate {
			return fmt.Errorf("AUTO_MIGRATE must be false in production (run migrations out of band)")
		}
	}
	return nil
}

func (c Config) IsProduction() bool {
	return c.Environment == "production" || c.Environment == "prod"
}

// StrictRBAC denies access when a verified token carries no permissions
// (fail-closed).
func (c Config) StrictRBAC() bool { return c.HardenedRuntime() }

// HardenedRuntime reports whether production safeguards apply.
//
// The decision lives in shared/platform-go/runtimeenv so there is one copy of
// it. It used to be inlined here, and in twelve other services, which is how
// two of them were missed when the fail-open bug was fixed.
func (c Config) HardenedRuntime() bool {
	return runtimeenv.Hardened(c.Environment)
}

func (c Config) HasWildcardCORS() bool {
	for _, o := range strings.Split(c.CORSOrigin, ",") {
		if strings.TrimSpace(o) == "*" {
			return true
		}
	}
	return c.CORSOrigin == "*"
}

func parseList(v string) []string {
	var out []string
	for _, p := range strings.Split(v, ",") {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func intOr(key string, fallback int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		var n int
		if _, err := fmt.Sscanf(v, "%d", &n); err == nil {
			return n
		}
	}
	return fallback
}

// applierTimeout reads APPLIER_TIMEOUT_SECONDS (default 15). A value that is
// not a positive number is returned as -1 so Validate refuses it.
func applierTimeout() time.Duration {
	n := intOr("APPLIER_TIMEOUT_SECONDS", 15)
	if n <= 0 {
		return -1
	}
	return time.Duration(n) * time.Second
}
