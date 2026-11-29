package config

import (
	"fmt"
	"strings"
	"testing"
)

func TestPlainUpstreamHTTP2IsOptIn(t *testing.T) {
	for _, tc := range []struct {
		field string
		want  bool
	}{
		{"", false},
		{"\nupstream:\n  unencrypted_http2: false\n", false},
		{"\nupstream:\n  unencrypted_http2: true\n", true},
	} {
		cfg, err := Load(writeTemp(t, validConfig+tc.field))
		if err != nil {
			t.Fatal(err)
		}
		if got := cfg.Upstream.UnencryptedHTTP2; got != tc.want {
			t.Fatalf("config %q gave %t, want %t", tc.field, got, tc.want)
		}
	}
}

func TestUpstreamPoolConfiguration(t *testing.T) {
	for _, tc := range []struct {
		global, host int
		errKey       string
	}{
		{0, 0, ""}, {8192, 4096, ""},
		{-1, 64, "max_idle_conns"}, {512, -1, "max_idle_conns_per_host"},
	} {
		t.Run(fmt.Sprintf("%d/%d", tc.global, tc.host), func(t *testing.T) {
			cfg, err := Load(writeTemp(t, validConfig+fmt.Sprintf("\nupstream:\n  max_idle_conns: %d\n  max_idle_conns_per_host: %d\n", tc.global, tc.host)))
			if tc.errKey != "" {
				if err == nil || !strings.Contains(err.Error(), tc.errKey) {
					t.Fatalf("expected error for %s, got %v", tc.errKey, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Upstream.MaxIdleConns != tc.global || cfg.Upstream.MaxIdleConnsPerHost != tc.host {
				t.Fatalf("pool values lost: %+v", cfg.Upstream)
			}
		})
	}
}
