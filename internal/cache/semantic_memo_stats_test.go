package cache

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestSemanticProfileReusesCompletedEmbeddingWithoutJoining(t *testing.T) {
	service := newStage1CountingService(t)
	t.Cleanup(service.Close)
	o := newStage1TestCache(t, service, newStage1FakeStore())
	s := o.semantic
	input := stage1TestInput("tenant-a", "第三级缓存条目的默认有效期是多少？")
	s.profile(context.Background(), semanticTask{in: input, value: []byte("first answer"), contentType: "application/json"})
	firstCalls, _ := service.calls()
	s.profile(context.Background(), semanticTask{in: input, value: []byte("changed answer"), contentType: "application/json"})
	secondCalls, _ := service.calls()
	if firstCalls != 1 || secondCalls != firstCalls || s.stores.Load() != 2 {
		t.Fatalf("background duplicated computation or lost changed answer: calls=%d/%d stores=%d", firstCalls, secondCalls, s.stores.Load())
	}
	entries, err := s.store.(*stage1FakeStore).Load(context.Background(), 16)
	if err != nil || len(entries) != 1 || string(entries[0].Value) != "changed answer" {
		t.Fatalf("changed knowledge was not published: %+v, %v", entries, err)
	}
	snapshot := s.embeddingFlights.snapshot()
	if snapshot.Hits != 1 || snapshot.Entries != 1 || snapshot.Flights != 0 || snapshot.Waiters != 0 {
		t.Fatalf("unexpected completed memo observation: %+v", snapshot)
	}
	s.reset()
	if got := s.embeddingFlights.snapshot(); got.Hits != 1 || got.ResetInvalidations != 1 || got.Entries != 0 {
		t.Fatalf("Reset lost monotonic counts or retained vectors: %+v", got)
	}
	s.profile(context.Background(), semanticTask{in: input, value: []byte("after reset"), generation: s.profileGeneration.Load()})
	if calls, _ := service.calls(); calls != firstCalls+1 {
		t.Fatal("Reset reused a pre-reset completed vector")
	}
}

func TestSemanticEmbeddingCompletedTTLIdentityAndCopies(t *testing.T) {
	opts := SemanticOptions{TTL: time.Hour, ProfileQueueCapacity: 1}
	query := semanticEmbeddingTestQuery()
	var memo semanticEmbeddingFlights
	memo.remember(context.Background(), opts, query, []float64{1, 0}, memo.epoch())
	vector, ok := memo.completed(context.Background(), opts, query)
	if !ok {
		t.Fatal("completed vector unavailable")
	}
	vector[0] = 2
	vector, _ = memo.completed(context.Background(), opts, query)
	if vector[0] != 1 {
		t.Fatal("profile mutated the shared memo vector")
	}
	changed := query
	changed.Session = "new history"
	if _, ok := memo.completed(context.Background(), opts, changed); ok {
		t.Fatal("context change reused a vector")
	}
	memo.remember(context.Background(), opts, changed, []float64{0, 1}, memo.epoch())
	if memo.snapshot().CapacityEvictions != 1 {
		t.Fatal("capacity eviction missing")
	}
	key := semanticEmbeddingFlightKey(opts.Embedding, changed)
	memo.mu.Lock()
	entry := memo.entries[key].Value.(semanticEmbeddingMemoEntry)
	entry.expiresAt = time.Now().Add(-time.Second)
	memo.entries[key].Value = entry
	memo.mu.Unlock()
	if _, ok := memo.completed(context.Background(), opts, changed); ok || memo.snapshot().TTLEvictions != 1 {
		t.Fatal("expired vector reused or expiration unobserved")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, ok := memo.completed(ctx, opts, query); ok {
		t.Fatal("canceled profile reused completed work")
	}
}

func TestSemanticMarginAuditOpaqueAndCompetition(t *testing.T) {
	q := semanticEntry{TenantScope: "private-tenant", Question: "private-question", Slots: map[string]string{"number": "42"}}
	first := q
	first.ID, first.Value = "private-point", []byte("private-answer")
	other := first
	other.Value = []byte("conflicting-answer")
	candidates := []semanticCandidate{{score: .99, entry: first}, {score: .98, entry: first}, {score: .97, entry: other}}
	before := semanticMargin(candidates)
	trace := &SemanticTrace{}
	trace.Add("margin_audit", semanticMarginAudit(q, candidates))
	encoded, err := json.Marshal(trace)
	if err != nil || strings.Contains(string(encoded), "private-") || strings.Contains(string(encoded), "conflicting-answer") {
		t.Fatal("margin audit exposed private payload")
	}
	if got := trace.Stages[0]["first_different_answer_rank"]; got != 3 {
		t.Fatalf("audit lost the real competitor: %v", got)
	}
	if before != semanticMargin(candidates) || trace.Stages[0]["independent_answer_truth_observed"] != false {
		t.Fatal("audit changed decisions or claimed independent truth")
	}
}

func TestSemanticProfileEmbeddingMemoHasSeparateCounts(t *testing.T) {
	service := newStage1CountingService(t)
	t.Cleanup(service.Close)
	o := newStage1TestCache(t, service, newStage1FakeStore(), func(opts *SemanticOptions) { opts.ProfileQueueCapacity = 1 })
	s := o.semantic
	first := semanticEmbeddingTestQuery()
	s.rememberEmbedding(first, []float64{1, 0})
	if _, err := s.embedQuestion(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	second := first
	second.Question = "different question"
	s.rememberEmbedding(second, []float64{0, 1})
	got := s.profileEmbeddingMemoSnapshot()
	if got.Hits != 1 || got.Stores != 2 || got.CapacityEvictions != 1 || got.Entries != 1 || s.embeddingFlights.snapshot().Hits != 0 {
		t.Fatalf("distinct memo denominators were mixed: %+v", got)
	}
	s.reset()
	if got := s.profileEmbeddingMemoSnapshot(); got.Hits != 1 || got.ResetInvalidations != 1 || got.Entries != 0 {
		t.Fatalf("profile memo Reset counts wrong: %+v", got)
	}
}
