package applier

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"
)

// TokenSources returns the authorizer for a token audience. Build calls it
// once per audience.
type TokenSources func(audience string) (RequestAuthorizer, error)

// Build makes the registry for every resource type that declares an HTTP
// applier. A declared applier whose base URL variable is unset fails the boot:
// running without it would quietly keep that type's changes in the gateway
// and never give them to their service.
func Build(specs map[string]Spec, getenv func(string) string, tokens TokenSources, timeout time.Duration) (Registry, error) {
	reg := Registry{}
	if len(specs) == 0 {
		return reg, nil
	}
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	client := &http.Client{Timeout: timeout}
	auths := map[string]RequestAuthorizer{}
	types := make([]string, 0, len(specs))
	for t := range specs {
		types = append(types, t)
	}
	sort.Strings(types)
	for _, t := range types {
		spec := specs[t]
		if err := spec.Validate(); err != nil {
			return nil, fmt.Errorf("%s: %w", t, err)
		}
		base := strings.TrimSpace(getenv(spec.BaseURLEnv))
		if base == "" {
			return nil, fmt.Errorf("%s: %s is not set; resource type %q is applied through the %s service and cannot run without it",
				t, spec.BaseURLEnv, t, spec.service())
		}
		auth, ok := auths[spec.Audience]
		if !ok {
			var err error
			if auth, err = tokens(spec.Audience); err != nil {
				return nil, fmt.Errorf("%s: service token: %w", t, err)
			}
			auths[spec.Audience] = auth
		}
		reg[t] = NewHTTP(spec, base, auth, client)
	}
	return reg, nil
}
