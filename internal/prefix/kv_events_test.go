package prefix

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var kvTestMessages = []byte(`[{"role":"system","content":"甲乙丙丁戊己庚辛"},{"role":"user","content":"继续"}]`)

func TestKVEventsConfirmedPrefixAndSoftFallback(t *testing.T) {
	d := NewDirectory(Options{BlockRunes: 8, AdaptiveTTL: true})
	k := d.EnableKVEvents(t.Context(), KVEventsOptions{Push: true, Stale: time.Second, MaxConfirmedBlocks: 8})
	defer k.Close()
	target := KVEventTarget{InstanceID: "a", RouteModel: "public", EngineModel: "engine"}
	k.SetTargets([]KVEventTarget{target, {InstanceID: "b", RouteModel: "public", EngineModel: "engine"}})
	chain := d.Blocks(kvTestMessages, "public")
	keys := BuildBlockChain(kvTestMessages, "engine", 8).Keys()
	d.ObserveBlocks(chain, "a")
	d.ObserveBlocks(chain, "b")
	send := func(kind KVEventType, ts int64, hashes []string, snapshot bool) error {
		t.Helper()
		return k.Push(KVEvent{Type: kind, TimestampNS: ts, InstanceID: "a", Model: "engine", BlockHashes: hashes, Snapshot: snapshot})
	}
	if err := send(BlockStored, 1, keys[:3], false); err != nil {
		t.Fatal(err)
	}
	want := float64(24) / float64(chain.total)
	if got := d.BlockWeight(chain, "a", 1); got != want {
		t.Fatalf("confirmed weight = %g, want %g", got, want)
	}
	if err := send(BlockRemoved, 2, keys[:1], false); err != nil {
		t.Fatal(err)
	}
	if got := d.BlockWeight(chain, "a", 0); got != 0 {
		t.Fatalf("the surviving suffix or old soft prediction was used: %g", got)
	}
	if got := d.BlockWeight(chain, "b", 0); got <= 0 {
		t.Fatalf("unconnected instance lost soft fallback: %g", got)
	}
	if err := send(BlockStored, 1, keys[:1], false); !errors.Is(err, ErrKVEventOrder) {
		t.Fatalf("old store: %v", err)
	}
	if err := send(AllBlocksCleared, 3, nil, false); err != nil {
		t.Fatal(err)
	}
	if view := k.Status()[0]; !view.Connected || view.ConfirmedBlocks != 0 {
		t.Fatalf("clear: %+v", view)
	}
	k.mu.Lock()
	k.instances["a"].lastSeen = time.Now().Add(-2 * time.Second)
	k.mu.Unlock()
	if view := k.Status()[0]; view.Connected || d.BlockWeight(chain, "a", 0) <= 0 {
		t.Fatalf("expired push did not fall back: %+v", view)
	}
	if err := send(BlockStored, 4, keys[1:2], true); err != nil {
		t.Fatal(err)
	}
	if view := k.Status()[0]; !view.Connected || view.ConfirmedBlocks != 1 || d.BlockWeight(chain, "a", 0) != 0 {
		t.Fatalf("snapshot did not replace the expired inventory: %+v", view)
	}
	target.Revision = "new incarnation"
	k.SetTargets([]KVEventTarget{target})
	if view := k.Status()[0]; view.Connected || view.ConfirmedBlocks != 0 {
		t.Fatalf("replacement inherited old confirmed blocks: %+v", view)
	}
}

func TestKVEventsConcurrentMutationsAndLookup(t *testing.T) {
	d := NewDirectory(Options{BlockRunes: 8})
	k := d.EnableKVEvents(t.Context(), KVEventsOptions{Push: true, MaxConfirmedBlocks: 8})
	defer k.Close()
	k.SetTargets([]KVEventTarget{{InstanceID: "a", RouteModel: "m", EngineModel: "m"}})
	chain := d.Blocks(kvTestMessages, "m")
	keys := chain.Keys()[:3]
	var timestamp atomic.Int64
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			for j := range 200 {
				switch (i + j) % 4 {
				case 0:
					d.ObserveBlocks(chain, "a")
					_ = d.BlockWeight(chain, "a", 0.2)
					_ = k.Status()
				default:
					kind := []KVEventType{"", BlockStored, BlockRemoved, AllBlocksCleared}[(i+j)%4]
					hashes := keys
					if kind == AllBlocksCleared {
						hashes = nil
					}
					if err := k.Push(KVEvent{Type: kind, InstanceID: "a", Model: "m", BlockHashes: hashes, TimestampNS: timestamp.Add(1)}); err != nil && !errors.Is(err, ErrKVEventOrder) {
						t.Error(err)
					}
				}
			}
		})
	}
	wg.Wait()
	if err := k.Push(KVEvent{Type: AllBlocksCleared, InstanceID: "a", Model: "m", TimestampNS: timestamp.Add(1)}); err != nil {
		t.Fatal(err)
	}
	if got := d.BlockWeight(chain, "a", 0); got != 0 {
		t.Fatalf("final clear left weight %g", got)
	}
}

func TestKVEventsStreamStallReconnectAndShutdown(t *testing.T) {
	d := NewDirectory(Options{BlockRunes: 8})
	chain := d.Blocks(kvTestMessages, "m")
	d.ObserveBlocks(chain, "a")
	keys := chain.Keys()
	var attempts, active atomic.Int32
	var restore atomic.Bool
	remove := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		active.Add(1)
		defer active.Add(-1)
		emit := func(event KVEvent, sse bool) {
			data, _ := json.Marshal(event)
			if sse {
				fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event.Type, data)
			} else {
				fmt.Fprintf(w, "%s\n", data)
			}
			w.(http.Flusher).Flush()
		}
		if attempts.Add(1) == 1 {
			w.Header().Set("Content-Type", "text/event-stream")
			emit(KVEvent{Type: BlockStored, InstanceID: "a", Model: "m", Snapshot: true, BlockHashes: keys, TimestampNS: 10}, true)
			select {
			case <-remove:
				emit(KVEvent{Type: BlockRemoved, InstanceID: "a", Model: "m", BlockHashes: keys[:1], TimestampNS: 11}, true)
			case <-r.Context().Done():
				return
			}
		} else {
			if !restore.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			// A new publisher session can have a different source clock.
			emit(KVEvent{Type: BlockStored, InstanceID: "a", Model: "m", Snapshot: true, BlockHashes: keys[:1], TimestampNS: 1}, false)
		}
		<-r.Context().Done()
	}))
	defer upstream.Close()
	ctx, cancel := context.WithCancel(t.Context())
	k := d.EnableKVEvents(ctx, KVEventsOptions{Reconnect: 10 * time.Millisecond, Stale: 450 * time.Millisecond})
	defer k.Close()
	defer cancel()
	k.SetTargets([]KVEventTarget{{InstanceID: "a", RouteModel: "m", EngineModel: "m", StreamURL: upstream.URL}})
	waitKV(t, "initial SSE snapshot", func() bool { return d.BlockWeight(chain, "a", 0) == 1 })
	close(remove)
	waitKV(t, "immediate eviction", func() bool { return k.Status()[0].Connected && d.BlockWeight(chain, "a", 0) == 0 })
	waitKV(t, "stale stream fallback", func() bool { return !k.Status()[0].Connected && d.BlockWeight(chain, "a", 0) > 0 })
	restore.Store(true)
	waitKV(t, "NDJSON reconnect snapshot", func() bool {
		view := k.Status()[0]
		return view.Connected && view.ConfirmedBlocks == 1 && d.BlockWeight(chain, "a", 0) == 8/float64(chain.total)
	})
	cancel()
	done := make(chan struct{})
	go func() {
		k.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("subscription worker did not exit after context cancellation")
	}
	waitKV(t, "HTTP handlers closed", func() bool { return active.Load() == 0 })
	if k.Status()[0].Connected {
		t.Fatal("closed subscriber still reports a connected view")
	}
}

func waitKV(t *testing.T, what string, ready func() bool) {
	t.Helper()
	for stop := time.Now().Add(4 * time.Second); time.Now().Before(stop); time.Sleep(3 * time.Millisecond) {
		if ready() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestKVNativeRequestChainUsesOnlyContiguousResidentBlocks(t *testing.T) {
	d := NewDirectory(Options{BlockRunes: 8})
	k := d.EnableKVEvents(t.Context(), KVEventsOptions{Push: true})
	defer k.Close()
	target := KVEventTarget{InstanceID: "a", RouteModel: "public", EngineModel: "engine", Revision: "v1"}
	k.SetTargets([]KVEventTarget{target})
	hashes := []string{"native:0000000000000011", "native:0000000000000022", "native:0000000000000033"}
	chain := d.Blocks(kvTestMessages, target.RouteModel)
	chain.native = &NativeBlockChain{EngineModel: "engine", Revision: "v1", Tokens: 49, BlockSize: 16, Hashes: hashes}
	d.ObserveBlocks(chain, target.InstanceID)
	event := KVEvent{Type: BlockStored, TimestampNS: 1, InstanceID: "a", Model: "engine",
		Native: true, BlockHashes: hashes}
	if err := k.Push(event); err != nil {
		t.Fatal(err)
	}
	if w, known := k.weight(chain, "a", time.Now()); !known || w != 48.0/49 {
		t.Fatalf("native coverage = %g, confirmed=%v", w, known)
	}
	event.Type, event.TimestampNS, event.BlockHashes = BlockRemoved, 2, hashes[1:2]
	if err := k.Push(event); err != nil {
		t.Fatal(err)
	}
	if got := d.BlockWeight(chain, "a", 0); got != 16.0/49 {
		t.Fatalf("an evicted middle block left a noncontiguous prefix: %g", got)
	}
	chain.native.Revision = "old"
	if got := d.BlockWeight(chain, "a", 0); got < .99 {
		t.Fatalf("revision mismatch did not use the soft fallback: %g", got)
	}
}

func TestKVNativeMappingTracksAllDependenciesAndFallsBack(t *testing.T) {
	d := NewDirectory(Options{BlockRunes: 8})
	k := d.EnableKVEvents(t.Context(), KVEventsOptions{Push: true, Stale: time.Second})
	defer k.Close()
	target := KVEventTarget{InstanceID: "a", RouteModel: "public", EngineModel: "engine", Revision: "v1"}
	k.SetTargets([]KVEventTarget{target})
	chain := d.Blocks(kvTestMessages, target.RouteModel)
	d.ObserveBlocks(chain, target.InstanceID)
	native := []string{"native:0000000000000011", "native:0000000000000022"}
	base := KVEvent{Type: BlockStored, TimestampNS: 1, InstanceID: target.InstanceID, Model: target.EngineModel,
		Native: true, BlockHashes: native}
	mapping := base
	mapping.Type, mapping.TimestampNS, mapping.Revision = NativeBlocksMapped, 2, target.Revision
	mapping.BlockHash = chain.Keys()[len(chain.Keys())-1]
	if err := k.Push(mapping); !errors.Is(err, ErrKVEventMapping) {
		t.Fatalf("mapping without a live engine inventory: %v", err)
	}
	if err := k.Push(base); err != nil {
		t.Fatal(err)
	}
	wrong := mapping
	wrong.Revision = "different"
	if err := k.Push(wrong); !errors.Is(err, ErrKVEventMapping) {
		t.Fatalf("mapping for a different revision: %v", err)
	}
	if err := k.Push(mapping); err != nil {
		t.Fatal(err)
	}
	if got := d.BlockWeight(chain, target.InstanceID, 1); got != 1 {
		t.Fatalf("mapped full native prefix weight = %g", got)
	}
	removed := base
	removed.Type, removed.TimestampNS, removed.BlockHashes = BlockRemoved, 3, native[:1]
	if err := k.Push(removed); err != nil {
		t.Fatal(err)
	}
	if got := d.BlockWeight(chain, target.InstanceID, 0); got != 0 {
		t.Fatalf("a suffix alone overrode the native eviction: %g", got)
	}
	k.mu.Lock()
	k.instances[target.InstanceID].lastSeen = time.Now().Add(-2 * time.Second)
	k.mu.Unlock()
	if got := d.BlockWeight(chain, target.InstanceID, 0); got <= 0 {
		t.Fatal("stale native mapping did not fall back to the soft directory")
	}
}
