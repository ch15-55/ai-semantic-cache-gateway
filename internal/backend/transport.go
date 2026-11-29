package backend

import (
	"context"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
)

// ProxyUnlessLoopback keeps local services direct and honors proxies elsewhere.
func ProxyUnlessLoopback(req *http.Request) (*url.URL, error) {
	host := req.URL.Hostname()
	if strings.EqualFold(strings.TrimSuffix(host, "."), "localhost") {
		return nil, nil
	}
	if ip, err := netip.ParseAddr(host); err == nil && ip.Unmap().IsLoopback() {
		return nil, nil
	}
	return http.ProxyFromEnvironment(req)
}

type apiKeyContextKey struct{}

// WithAPIKey binds the credential for a single upstream attempt.
func WithAPIKey(ctx context.Context, key string) context.Context {
	if key == "" && apiKeyFromContext(ctx) == "" {
		return ctx
	}
	return context.WithValue(ctx, apiKeyContextKey{}, key)
}

func apiKeyFromContext(ctx context.Context) string {
	value, _ := ctx.Value(apiKeyContextKey{}).(string)
	return value
}

// SetBearerToken attaches an optional configured upstream credential.
func SetBearerToken(req *http.Request, key string) {
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
}
