package cache

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSemanticEmbeddingGenerationScopeBurst(t *testing.T) {
	service := newSemanticEmbeddingTestService(t)
	opts := semanticEmbeddingTestOptions(service)
	opts.TTL, opts.QueryBudget, opts.Embedding.Timeout = time.Hour, 5*time.Second, 5*time.Second
	cache := &semanticCache{opts: opts}
	query := semanticEmbeddingTestQuery()
	const callers = 32
	results := make([]<-chan semanticEmbeddingTestResult, callers)
	leader, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := range results {
		seed := int64(i)
		q := query
		q.ConstraintScope = generationScope(GenerationParams{Seed: &seed})
		ctx := context.Background()
		if i == 0 {
			ctx = leader
			query = q
		}
		results[i] = startSemanticEmbeddingTest(cache, ctx, q)
	}
	request := service.next(t)
	waitSemanticEmbeddingWaiters(t, cache, query, callers)
	if request.input != query.Question {
		t.Fatal("generation parameters changed the actual embedding input")
	}
	cancel()
	if got := awaitSemanticEmbeddingTest(t, results[0]); !errors.Is(got.err, context.Canceled) {
		t.Fatalf("canceled caller received a result: %+v", got)
	}
	waitSemanticEmbeddingWaiters(t, cache, query, callers-1)
	request.respond(semanticEmbeddingTestVector)
	for _, result := range results[1:] {
		got := awaitSemanticEmbeddingTest(t, result)
		if got.err != nil || len(got.vector) != 3 || got.vector[0] != 1 {
			t.Fatalf("shared inference lost an independent result: %+v", got)
		}
		got.vector[0] = 99
	}
	seed := int64(callers)
	query.ConstraintScope = generationScope(GenerationParams{Seed: &seed})
	got, err := cache.timedEmbed(context.Background(), query)
	if err != nil || len(got) != 3 || got[0] != 1 || service.calls.Load() != 1 {
		t.Fatalf("later generation parameters repeated inference: vector=%v err=%v calls=%d", got, err, service.calls.Load())
	}
	if snapshot := cache.embeddingFlights.snapshot(); snapshot.Flights != 0 || snapshot.Waiters != 0 || snapshot.Entries != 1 {
		t.Fatalf("embedding burst leaked work: %+v", snapshot)
	}
}

func TestSemanticEmbeddingGenerationScopeLookupAndProfiles(t *testing.T) {
	service := newStage1CountingService(t)
	t.Cleanup(service.Close)
	store := newStage1FakeStore()
	o := newStage1TestCache(t, service, store, func(opts *SemanticOptions) {
		disabled := false
		opts.Stage1.Enabled = &disabled
		opts.CompleteLookup = true
	})
	s := o.semantic
	base := stage1TestInput("tenant-a", "L1缓存的有效时间是多少？")
	seed := int64(1)
	base.Parameters.Seed = &seed
	changed := base
	otherSeed, temperature := int64(2), 0.7
	changed.Parameters = GenerationParams{Seed: &otherSeed, Temperature: &temperature}
	oldQuery := semanticEntryFrom(base, s.opts.KnowledgeRevision, s.opts.ContextWindowTokens)
	newQuery := semanticEntryFrom(changed, s.opts.KnowledgeRevision, s.opts.ContextWindowTokens)
	if oldQuery.ConstraintScope == newQuery.ConstraintScope || semanticID(oldQuery) == semanticID(newQuery) {
		t.Fatal("generation parameters lost their answer identity")
	}
	s.profile(context.Background(), semanticTask{in: base, value: []byte("seed one answer"), contentType: "application/json"})
	got := s.lookup(context.Background(), changed)
	if !got.DecisionComplete || got.Hit || got.Entry != nil || got.Failed {
		t.Fatalf("a different generation reused an answer: %+v", got)
	}
	if calls, _ := service.calls(); calls != 1 {
		t.Fatalf("identical model input was computed again after a generation change: calls=%d", calls)
	}
	s.profile(context.Background(), semanticTask{in: changed, value: []byte("seed two answer"), contentType: "application/json"})
	for _, step := range []struct {
		input SemanticInput
		want  string
	}{{base, "seed one answer"}, {changed, "seed two answer"}} {
		got := s.lookup(context.Background(), step.input)
		if !got.DecisionComplete || !got.Hit || got.Entry == nil || string(got.Entry.Value) != step.want {
			t.Fatalf("generation answer isolation failed: want=%q got=%+v", step.want, got)
		}
	}
	if calls, _ := service.calls(); calls != 1 {
		t.Fatalf("foreground/profile paths repeated embedding: calls=%d", calls)
	}
	if searches, narrowed, _ := store.counts(); searches != 3 || narrowed != 0 {
		t.Fatalf("embedding reuse skipped current retrieval: searches=%d narrowed=%d", searches, narrowed)
	}
	entries, err := store.Load(context.Background(), 8)
	if err != nil || len(entries) != 2 {
		t.Fatalf("generation-specific profiles were merged: entries=%d err=%v", len(entries), err)
	}
}
