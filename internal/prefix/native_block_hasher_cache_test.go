package prefix

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestNativeBlockHasherEvictsOnlyOldestAtCapacity(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(w, `{"engine_model":"m","revision":"r","tokens":16,"block_size":16,"block_hashes":["native:0000000000000001"]}`)
	}))
	defer server.Close()
	h := NewHTTPNativeBlockHasher(server.URL, "")
	hash := func(i int) {
		t.Helper()
		if h.HashBlocks("m", []byte(fmt.Sprintf(`{"input":%d}`, i))) == nil {
			t.Fatalf("missing chain for %d", i)
		}
	}
	for i := 0; i < nativeBlockCacheCapacity; i++ {
		hash(i)
	}
	hash(0) // Refresh the oldest inserted key before filling past capacity.
	hash(nativeBlockCacheCapacity)
	hash(0)
	hash(nativeBlockCacheCapacity - 1)
	if got := calls.Load(); got != nativeBlockCacheCapacity+1 {
		t.Fatalf("inserting at capacity evicted an actively used entry: %d calls", got)
	}
	hash(1)
	if got := calls.Load(); got != nativeBlockCacheCapacity+2 {
		t.Fatalf("least recently used key was not evicted: %d calls", got)
	}
}
