package cache

import (
	"context"
	"testing"
	"time"
)

func newReadOnlyTestCache(t *testing.T, semantic *SemanticOptions) *Orchestrator {
	t.Helper()
	opts := DefaultOptions()
	if opts.ReadOnly {
		t.Fatal("default cache mode must remain writable")
	}
	opts.ReadOnly = true
	opts.L1Admission.Enabled = false
	opts.Semantic = semantic
	o, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func TestReadOnlyExactQueriesAndCompletionNeverPersistAnswers(t *testing.T) {
	o := newReadOnlyTestCache(t, nil)
	in := baseKeyInput()
	lookup, err := o.Lookup(in, CheckInput{Temperature: &zeroTemp})
	if err != nil || !lookup.Cacheable || !lookup.Decision.Allowed || !lookup.Decision.BypassOnly {
		t.Fatalf("read-only disabled normal lookup: %+v %v", lookup, err)
	}
	if err := o.Store(lookup.Key, []byte("do not persist"), "application/json", false); err != nil {
		t.Fatal(err)
	}
	joined, err := o.Join(context.Background(), lookup.Key, true)
	if err != nil || joined.Status != JoinLeader {
		t.Fatalf("read-only lost local join: %+v %v", joined, err)
	}
	joined.Handle.Complete([]byte("temporary result"), "application/json", false)
	calls := 0
	for i := 0; i < 2; i++ {
		result, _, err := o.GetOrCompute(context.Background(), in, CheckInput{Temperature: &zeroTemp}, func(context.Context) ([]byte, string, error) {
			calls++
			return []byte("temporary result"), "application/json", nil
		})
		if err != nil || result.Entry == nil || string(result.Entry.Value) != "temporary result" {
			t.Fatalf("read-only could not deliver the origin result: %+v %v", result, err)
		}
	}
	if calls != 2 || o.Stats().L1.Entries != 0 || o.Stats().L2.Entries != 0 || o.Stats().Stores != 0 {
		t.Fatal("read-only origin completion populated persistent cache storage")
	}
	// Simulate an existing shared L2 record without using the public writer.
	if err := o.l2.Set(lookup.Key.String(), &Entry{Value: []byte("existing"), StoredAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	got, err := o.Lookup(in, CheckInput{Temperature: &zeroTemp})
	if err != nil || !got.Hit || got.Layer != "L2" || o.Stats().L1.Entries != 0 {
		t.Fatal("read-only did not read existing L2 or promoted it to L1")
	}
}

func TestReadOnlyReadsPreloadedL3WithoutProfileOrExactPromotion(t *testing.T) {
	service := newStage1CountingService(t)
	defer service.Close()
	store := newStage1FakeStore()
	writer := newStage1TestCache(t, service, store)
	in := stage1TestInput("tenant-a", "How much is the 2025 plan?")
	in.Parameters.Temperature = &zeroTemp
	ctx, cancel := context.WithCancel(context.Background())
	writerDone := make(chan struct{})
	go func() { defer close(writerDone); writer.RunSemantic(ctx) }()
	writer.StoreSemantic(in, []byte(`{"answer":"100"}`), "application/json")
	waitForSemanticStore(t, writer)
	cancel()
	select {
	case <-writerDone:
	case <-time.After(3 * time.Second):
		t.Fatal("writable importer did not stop")
	}
	semantic := writer.semantic.opts
	reader := newReadOnlyTestCache(t, &semantic)
	reader.semantic.store = store // existing shared knowledge; no mode mutation
	reader.semantic.warmIndex(context.Background())
	if !reader.Stats().Semantic.Index.Ready || reader.Stats().Semantic.Index.Entries != 1 {
		t.Fatal("read-only stopped metadata index loading")
	}
	keyInput := KeyInput{TenantID: in.TenantID, Model: in.Model, ModelRevision: in.ModelRevision, NormalizedMessages: in.NormalizedMessages, Parameters: in.Parameters, Extra: in.Extra}
	lookup, err := reader.Lookup(keyInput, CheckInput{Temperature: &zeroTemp})
	if err != nil || lookup.Hit || !lookup.Cacheable {
		t.Fatal("fixture must initially miss exact storage")
	}
	result := reader.LookupSemantic(context.Background(), in, lookup)
	if !result.Hit || result.Layer != "L3" || string(result.Entry.Value) != `{"answer":"100"}` {
		t.Fatalf("read-only could not use preloaded L3: %+v", result)
	}
	if err := reader.Store(lookup.Key, result.Entry.Value, result.Entry.ContentType, false); err != nil {
		t.Fatal(err)
	}
	reader.StoreSemantic(in, []byte(`{"answer":"new"}`), "application/json")
	stats := reader.Stats()
	if stats.L1.Entries != 0 || stats.L2.Entries != 0 || stats.Stores != 0 || stats.Semantic.Stores != 0 || len(reader.semantic.queue) != 0 {
		t.Fatal("read-only query persisted/promoted an answer or queued a profile")
	}
}
