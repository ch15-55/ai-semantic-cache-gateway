package main

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/prefix"
)

func TestKVEventsReflectMockLRUEvictionAndReset(t *testing.T) {
	e := newEngine("fixture")
	e.prefixCapacity = 1
	e.prefixCacheBlockRunes = 512
	e.kvEvents = newMockKVEvents()
	mux := http.NewServeMux()
	mux.HandleFunc("/admin/kv-events", e.handleKVEvents)
	mux.HandleFunc("/admin/", e.handleAdmin)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	subscribe := func() func() prefix.KVEvent {
		t.Helper()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/admin/kv-events", nil)
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { res.Body.Close() })
		if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "text/event-stream" {
			t.Fatalf("unexpected subscription response: %v", res)
		}
		scanner := bufio.NewScanner(res.Body)
		last := int64(0)
		return func() prefix.KVEvent {
			t.Helper()
			for scanner.Scan() {
				value, ok := strings.CutPrefix(scanner.Text(), "data: ")
				if !ok {
					continue
				}
				var event prefix.KVEvent
				err := json.Unmarshal([]byte(value), &event)
				if err != nil || event.TimestampNS <= last || event.Model != "mock" || event.InstanceID != "fixture" {
					t.Fatalf("unexpected event %v: %v", event, err)
				}
				last = event.TimestampNS
				return event
			}
			t.Fatalf("event stream ended: %v", scanner.Err())
			return prefix.KVEvent{}
		}
	}
	next := subscribe()
	if event := next(); event.Type != prefix.BlockStored || !event.Snapshot || len(event.BlockHashes) != 0 {
		t.Fatalf("expected empty initial snapshot, got %+v", event)
	}
	normalized := []byte(`[{"role":"system","content":"` + strings.Repeat("甲", 24*512) + `"}]`)
	keys := prefix.BuildBlockChain(normalized, "mock", 512).Keys()
	e.storePrefixBlocks("mock", keys[:16])
	if event := next(); event.Type != prefix.BlockStored || event.Snapshot || !slices.Equal(event.BlockHashes, keys[:16]) {
		t.Fatalf("unexpected store event: %+v", event)
	}
	// Touch the first block: the second becomes the actual oldest resident.
	if hits := e.cachedPrefixBlocks(keys[:1]); hits != 1 {
		t.Fatalf("hits = %d", hits)
	}
	e.storePrefixBlocks("mock", keys[16:17])
	if event := next(); event.Type != prefix.BlockRemoved || !slices.Equal(event.BlockHashes, keys[1:2]) {
		t.Fatalf("unexpected eviction: %+v", event)
	}
	if event := next(); event.Type != prefix.BlockStored || !slices.Equal(event.BlockHashes, keys[16:17]) {
		t.Fatalf("unexpected newly resident block: %+v", event)
	}
	after := subscribe()()
	want := append([]string{keys[0]}, keys[2:17]...)
	slices.Sort(want)
	if !after.Snapshot || !slices.Equal(after.BlockHashes, want) {
		t.Fatalf("reconnected snapshot differs from actual LRU: %+v", after)
	}
	req := httptest.NewRequest(http.MethodPost, "/admin/reset", nil)
	e.handleAdmin(httptest.NewRecorder(), req)
	if event := next(); event.Type != prefix.AllBlocksCleared || len(event.BlockHashes) != 0 {
		t.Fatalf("unexpected reset: %+v", event)
	}
	if got := e.kvEventStats(); got.Resident != 0 || got.ClearedEvents != 1 {
		t.Fatalf("unexpected post-reset stats: %+v", got)
	}
}
