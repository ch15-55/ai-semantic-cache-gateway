package cache

import (
	"encoding/json"
	"testing"
	"time"
)

func TestMemoryStoreReinsertStartsANewFIFOPosition(t *testing.T) {
	s := NewMemoryStore(2, time.Minute)
	put := func(key, value string) {
		t.Helper()
		if err := s.Set(key, &Entry{Value: []byte(value), StoredAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	put("a", "old-a")
	put("b", "b")
	if err := s.Delete("a"); err != nil {
		t.Fatal(err)
	}
	put("a", "new-a")
	put("c", "c")
	if got, ok := s.Get("a"); !ok || string(got.Value) != "new-a" {
		t.Fatal("reinserted entry was evicted using the deleted entry's FIFO position")
	}
	if _, ok := s.Get("b"); ok {
		t.Fatal("the oldest live entry must be evicted first")
	}
}

func TestStoreGetReturnsStableMetadata(t *testing.T) {
	for name, store := range map[string]Store{"L1": NewLRUStore(2, time.Minute), "L2": NewMemoryStore(2, time.Minute)} {
		t.Run(name, func(t *testing.T) {
			if err := store.Set("key", &Entry{Value: []byte("immutable-body"), StoredAt: time.Now()}); err != nil {
				t.Fatal(err)
			}
			first, ok := store.Get("key")
			if !ok || first.Hits != 1 {
				t.Fatal("expected first hit")
			}
			second, ok := store.Get("key")
			if !ok || second.Hits != 2 {
				t.Fatal("expected second hit")
			}
			if first.Hits != 1 {
				t.Fatal("a later hit mutated metadata already returned to another caller")
			}
		})
	}
}

func TestExtractParamsRejectsMalformedKnownGenerationFields(t *testing.T) {
	for _, field := range []string{"temperature", "top_p", "presence_penalty", "frequency_penalty", "max_tokens", "n", "seed", "stop"} {
		t.Run(field, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{"messages": []any{}, field: map[string]any{"unexpected": true}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ExtractParams(body); err == nil {
				t.Fatalf("malformed %s must not share a cache key with an omitted parameter", field)
			}
		})
	}
}

func TestExtractParamsRejectsInvalidIntegerAndStopShapes(t *testing.T) {
	for _, body := range []string{
		`{"max_tokens":1.5}`, `{"max_tokens":9223372036854775808}`, `{"n":"2"}`,
		`{"seed":18446744073709551616}`, `{"stop":["valid",7]}`, `{"stop":[null]}`, `{"stop":false}`,
	} {
		if _, err := ExtractParams([]byte(body)); err == nil {
			t.Fatalf("invalid parameter shape was discarded: %s", body)
		}
	}
}

func TestExtractParamsNullOptionalScalarsEqualOmission(t *testing.T) {
	params, err := ExtractParams([]byte(`{"temperature":null,"top_p":null,"presence_penalty":null,"frequency_penalty":null,"max_tokens":null,"n":null,"seed":null,"stop":null}`))
	if err != nil {
		t.Fatal(err)
	}
	empty, err := ExtractParams([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(params)
	if err != nil {
		t.Fatal(err)
	}
	want, err := json.Marshal(empty)
	if err != nil || string(got) != string(want) {
		t.Fatal("JSON null must not become an explicit numeric zero in cache identity")
	}
}

func TestMemoryStoreExpiryAndDeleteReleaseFIFOMetadata(t *testing.T) {
	s := NewMemoryStore(2, time.Minute).(*memoryStore)
	for i := 0; i < 1024; i++ {
		if err := s.Set("key", &Entry{StoredAt: time.Now(), ExpiresAt: time.Now().Add(-time.Second)}); err != nil {
			t.Fatal(err)
		}
		if _, ok := s.Get("key"); ok {
			t.Fatal("expired entry was returned")
		}
		if err := s.Set("key", &Entry{StoredAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
		if err := s.Delete("key"); err != nil {
			t.Fatal(err)
		}
	}
	if s.order.Len() != 0 || len(s.positions) != 0 || s.Stats().Entries != 0 {
		t.Fatal("deleted and expired cache entries left unbounded FIFO bookkeeping")
	}
	_ = s.Set("key", &Entry{StoredAt: time.Now()})
	if s.PurgeAll() != 1 || s.order.Len() != 0 || len(s.positions) != 0 {
		t.Fatal("reset retained FIFO bookkeeping")
	}
}
