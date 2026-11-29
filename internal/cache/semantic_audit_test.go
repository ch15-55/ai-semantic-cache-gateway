package cache

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestBlueprintEmbeddingPriorityAndProfileReuse(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var lookups, profiles atomic.Int64
	svc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("X-RouteCache-Embedding-Priority") {
		case "lookup":
			lookups.Add(1)
			close(started)
			<-release
		case "background":
			profiles.Add(1)
		default:
			t.Errorf("missing priority header")
		}
		if r.Header.Get("X-RouteCache-Embedding-Timeout-Ms") == "" {
			t.Errorf("missing deadline header")
		}
		fmt.Fprint(w, "{\"data\":[{\"embedding\":[1,0]}]}")
	}))
	defer svc.Close()

	s := &semanticCache{opts: SemanticOptions{
		Embedding: SemanticServiceOptions{Endpoint: svc.URL, Timeout: time.Second},
		TTL:       time.Minute, ProfileQueueCapacity: 8,
	}, profileEmbedding: make(chan struct{}, 1)}
	s.opts.Tuning.Breaker = SemanticBreakerOptions{FailureThreshold: 1, Open: time.Second}
	lookup := s.rpcContext(context.Background(), false)
	background := s.rpcContext(context.Background(), true)
	reusable := semanticEntry{Question: "already known"}
	first := semanticEntry{Question: "foreground"}
	missing := semanticEntry{Question: "needs vector"}
	s.rememberEmbedding(reusable, []float64{0, 1})

	done := make(chan error, 1)
	go func() {
		_, err := s.timedEmbed(lookup, first)
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("lookup RPC did not start")
	}
	_, droppedWhileBusy := s.embedQuestion(background, missing)
	vector, reusedWhileBusy := s.embedQuestion(background, reusable)
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !errors.Is(droppedWhileBusy, errSemanticProfileEmbeddingDeferred) || reusedWhileBusy != nil ||
		len(vector) != 2 || vector[1] != 1 {
		t.Fatalf("busy lookup: memo=%v (%v), fallback error=%v", vector, reusedWhileBusy, droppedWhileBusy)
	}

	// The shared completion is also reusable before copying into the profile memo.
	vector, err := s.embedQuestion(background, first)
	if err != nil || len(vector) != 2 || vector[0] != 1 {
		t.Fatalf("lookup result not reusable for indexing: %v %v", vector, err)
	}
	if _, err := s.embedQuestion(background, missing); err != nil {
		t.Fatalf("idle background embedding: %v", err)
	}
	s.breaker.fail(time.Now(), s.opts.Tuning.Breaker)
	for range 16 {
		if _, err := s.embedQuestion(background, missing); !errors.Is(err, errSemanticProfileEmbeddingDeferred) {
			t.Fatalf("open online breaker allowed background fallback: %v", err)
		}
	}
	if _, err := s.embedQuestion(background, reusable); err != nil {
		t.Fatalf("breaker blocked a reusable vector: %v", err)
	}
	rpc := s.rpc.snapshot()
	if rpc.Lookup.Embedding != 1 || rpc.Background.Embedding != 1 || lookups.Load() != 1 || profiles.Load() != 1 {
		t.Fatalf("unexpected calls: RPC=%+v server=%d/%d", rpc, lookups.Load(), profiles.Load())
	}
}

func TestEngineeringRedisStackFiltersLengthBeforeKNN(t *testing.T) {
	addr := os.Getenv("ROUTECACHE_TEST_REDIS_STACK")
	if addr == "" {
		t.Skip("set ROUTECACHE_TEST_REDIS_STACK to isolated Redis Stack with ON_TIMEOUT FAIL")
	}
	opts := SemanticOptions{vectorEpoch: uint64(time.Now().UnixNano()), MaxEntries: 8, QueryBudget: time.Second,
		MinLengthRatio: 0.80, MaxLengthRatio: 1.25,
		VectorStore: SemanticVectorStoreOptions{Address: addr, Collection: "length-test"}}
	s, err := newRedisSemanticStore(opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	t.Cleanup(func() {
		s.Reset()
		_ = s.client.Do(context.Background(), "FT.DROPINDEX", s.index).Err()
		_ = s.client.Close()
	})

	q := semanticEntryFrom(SemanticInput{Model: "m", TenantID: "t",
		NormalizedMessages: []byte("[{\"role\":\"user\",\"content\":\"查🙂四五六\"}]")}, "v1", 1024)
	vector := []float64{1, 0, 0}
	entry := func(id int, text string, v []float64) semanticEntry {
		e := q
		e.ID = fmt.Sprintf("00000000-0000-0000-0000-%012d", id)
		e.Question, e.Vector = text, v
		e.StoredAt, e.ExpiresAt = time.Now(), time.Now().Add(time.Minute)
		e.Value, e.ContentType = []byte(engineeringAnswer), "application/json"
		return e
	}
	put := func(e semanticEntry) {
		t.Helper()
		if err := s.Put(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	// Upgrade an index created without q_len and keep its legacy hashes usable.
	schema := []any{"FT.CREATE", s.index, "ON", "HASH", "PREFIX", 1, s.prefix, "SCHEMA", "idtag", "TAG"}
	for _, name := range redisScopeFields {
		schema = append(schema, name, "TAG")
	}
	schema = append(schema, "vector", "VECTOR", "HNSW", 6, "TYPE", "FLOAT32", "DIM", 3, "DISTANCE_METRIC", "COSINE")
	if err := s.client.Do(ctx, schema...).Err(); err != nil {
		t.Fatal(err)
	}
	legacy := entry(4, "旧🙂字段", []float64{0, 1, 0})
	put(legacy)
	if err := s.client.HDel(ctx, s.prefix+strings.ReplaceAll(legacy.ID, "-", ""), "q_len").Err(); err != nil {
		t.Fatal(err)
	}
	if err := s.Probe(ctx, vector); err != nil {
		t.Fatal(err)
	}
	short := entry(1, "超🙂短", vector)
	long := entry(2, "非常接近但过长🙂", vector)
	eligible := entry(3, "资格🙂四", []float64{0.8, 0.6, 0})
	for _, e := range []semanticEntry{short, long, eligible} {
		put(e)
	}
	for _, ids := range [][]string{nil, {short.ID, long.ID, eligible.ID}} {
		got, err := s.SearchWithin(ctx, q, vector, 1, ids)
		if err != nil || len(got.Items) != 1 || got.Items[0].ID != eligible.ID {
			t.Fatalf("out-of-range vector crowded out K=1 candidate: %+v %v", got, err)
		}
	}
	got, err := s.SearchWithin(ctx, q, vector, 1, []string{legacy.ID})
	if err != nil || len(got.Items) != 1 || got.Items[0].ID != legacy.ID {
		t.Fatalf("legacy hash was lost after schema upgrade: %+v %v", got, err)
	}
	// Corrupt wire metadata cannot bypass the check of the payload's rune count.
	if err := s.client.HSet(ctx, s.prefix+strings.ReplaceAll(long.ID, "-", ""), "q_len", 5).Err(); err != nil {
		t.Fatal(err)
	}
	got, err = s.SearchWithin(ctx, q, vector, 1, []string{long.ID})
	if err != nil || len(got.Items) != 0 {
		t.Fatalf("Go did not reject an inconsistent q_len: %+v %v", got, err)
	}
}
