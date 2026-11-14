package cache

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"
)

func TestSemanticQueryMemoPublicationAndTTL(t *testing.T) {
	var m semanticQueryMemo
	opts := SemanticQueryMemoOptions{Enabled: true, Capacity: 2, MaxBytes: 1024, HitTTL: time.Second, MissTTL: time.Millisecond * 100}
	ctx := context.Background()
	now := time.Now()
	key := sha256.Sum256([]byte("full-input"))
	epoch := m.epoch()
	m.put(ctx, key, epoch, now, SemanticLookupResult{Reason: "no_candidates"}, opts)
	if _, ok := m.get(ctx, key, now); !ok {
		t.Fatal("missing cached miss")
	}
	m.clear() // New profile publication must reveal the newly available answer.
	if _, ok := m.get(ctx, key, now); ok {
		t.Fatal("stale MISS survived publication")
	}
	m.put(ctx, key, epoch, now, SemanticLookupResult{Reason: "no_candidates"}, opts)
	if _, ok := m.get(ctx, key, now); ok {
		t.Fatal("in-flight old generation republished")
	}
	m.put(ctx, key, m.epoch(), now, SemanticLookupResult{Reason: "no_candidates"}, opts)
	if _, ok := m.get(ctx, key, now.Add(time.Second)); ok {
		t.Fatal("expired miss reused")
	}
}

func TestSemanticQueryMemoBoundedAndImmutable(t *testing.T) {
	var m semanticQueryMemo
	opts := SemanticQueryMemoOptions{Enabled: true, Capacity: 1, MaxBytes: 1024, HitTTL: time.Second, MissTTL: time.Millisecond * 100}
	ctx := context.Background()
	now := time.Now()
	a := sha256.Sum256([]byte("a"))
	b := sha256.Sum256([]byte("b"))
	r := SemanticLookupResult{Hit: true, Layer: "L3", Entry: &Entry{Value: []byte("answer"), ExpiresAt: now.Add(time.Millisecond * 50)}}
	m.put(ctx, a, m.epoch(), now, r, opts)
	r.Entry.Value[0] = 'x'
	x, ok := m.get(ctx, a, now)
	if !ok || string(x.Entry.Value) != "answer" {
		t.Fatal("memo retains mutable caller bytes")
	}
	x.Entry.Value[0] = 'y'
	x, _ = m.get(ctx, a, now)
	if string(x.Entry.Value) != "answer" {
		t.Fatal("reader mutated memo")
	}
	if _, ok := m.get(ctx, a, now.Add(time.Millisecond*60)); ok {
		t.Fatal("positive memo outlived source TTL")
	}
	m.put(ctx, a, m.epoch(), now, SemanticLookupResult{Reason: "no_candidates"}, opts)
	m.put(ctx, b, m.epoch(), now, SemanticLookupResult{Reason: "no_candidates"}, opts)
	if len(m.entries) != 1 {
		t.Fatal("memo not bounded")
	}
	if _, ok := m.get(ctx, a, now); ok {
		t.Fatal("old item not evicted")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, ok := m.get(cancelled, b, now); ok {
		t.Fatal("cancelled query reused")
	}
}

func TestSemanticQueryMemoRejectsUncertainDecisions(t *testing.T) {
	for _, reason := range []string{"reuse_unknown", "reuse_unproved", "timeout", "stage2_admission_rejected", "execution_upstream_selected"} {
		if semanticDecisionMemoizable(SemanticLookupResult{Reason: reason}) {
			t.Fatalf("uncertain %s cached", reason)
		}
	}
}

func TestSemanticQueryMemoByteBound(t *testing.T) {
	var m semanticQueryMemo
	opts := SemanticQueryMemoOptions{Enabled: true, Capacity: 10, MaxBytes: 4, HitTTL: time.Second, MissTTL: time.Second}
	now := time.Now()
	result := SemanticLookupResult{Hit: true, Layer: "L3", Entry: &Entry{Value: []byte("four"), ExpiresAt: now.Add(time.Second)}}
	a, b := sha256.Sum256([]byte("a")), sha256.Sum256([]byte("b"))
	m.put(context.Background(), a, m.epoch(), now, result, opts)
	m.put(context.Background(), b, m.epoch(), now, result, opts)
	if m.bytes != 4 || len(m.entries) != 1 {
		t.Fatal("byte budget did not evict")
	}
	result.Entry.Value = []byte("oversized")
	m.put(context.Background(), a, m.epoch(), now, result, opts)
	if m.bytes != 4 || len(m.entries) != 1 {
		t.Fatal("oversized item admitted")
	}
	m.clear()
	if m.bytes != 0 {
		t.Fatal("reset retained byte accounting")
	}
}
