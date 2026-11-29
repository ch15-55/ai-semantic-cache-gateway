package cache

import (
	"testing"

	"maas-smart-gateway/internal/cache/guardpolicy"
)

func legacyBenchmarkOptions(t *testing.T) SemanticOptions {
	t.Helper()
	pack, err := guardpolicy.LoadFile("testdata/legacy-benchmark-policy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return SemanticOptions{GuardMode: guardpolicy.Full, DomainPolicy: pack}
}
