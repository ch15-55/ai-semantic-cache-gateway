package cache

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

const engineeringAnswer = `{"id":"local","object":"chat.completion","model":"test","choices":[{"index":0,"message":{"role":"assistant","content":"中文答案"},"finish_reason":"stop"}]}`

func TestEngineeringShardedFanoutGlobalLimit(t *testing.T) {
	opts := DefaultOptions()
	opts.FlightShards = 4
	o, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	keyFor := func(text string) Key {
		t.Helper()
		in := KeyInput{TenantID: "t", Model: "m", NormalizedMessages: fmt.Appendf(nil, `[{"role":"user","content":%q}]`, text)}
		key, err := BuildKey(in)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	a := keyFor("a")
	var b Key
	for i := range 100 {
		b = keyFor(fmt.Sprintf("b-%d", i))
		if o.flightFor(a.String()) != o.flightFor(b.String()) {
			break
		}
	}
	if o.flightFor(a.String()) == o.flightFor(b.String()) {
		t.Fatal("fixture keys did not reach different flight shards")
	}
	join := func(key Key) JoinResult {
		t.Helper()
		result, err := o.JoinLive(context.Background(), key, true, FanoutOptions{MaxActiveFlights: 1})
		if err != nil || result.Status != JoinLeader {
			t.Fatalf("join: %+v, %v", result, err)
		}
		t.Cleanup(func() { result.Handle.Fail(context.Canceled) })
		if result.Subscription != nil {
			t.Cleanup(result.Subscription.Close)
		}
		return result
	}
	first, second := join(a), join(b)
	if first.Subscription == nil || second.Subscription != nil || o.InFlight() != 2 {
		t.Fatal("shard count or global live-flight limit is incorrect")
	}
	first.Handle.Fail(context.Canceled)
	second.Handle.Fail(context.Canceled)
	reused := join(b)
	if reused.Subscription == nil || o.InFlight() != 1 {
		t.Fatal("completed flight did not release live capacity")
	}
	ctx := reused.Handle.Context()
	o.CancelFlights()
	if ctx.Err() == nil {
		t.Fatal("shutdown did not visit the live shard")
	}
}

func TestEngineeringStrictCompletionRejectsHistoricalTruncation(t *testing.T) {
	opts := DefaultOptions()
	opts.StrictCompletion = true
	o, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	temp := 0.0
	in := KeyInput{TenantID: "t", Model: "m", NormalizedMessages: []byte(`[{"role":"user","content":"问题"}]`)}
	key, err := BuildKey(in)
	if err != nil {
		t.Fatal(err)
	}
	bad := []byte(strings.Replace(engineeringAnswer, `"stop"`, `"length"`, 1))
	if err := o.Store(key, bad, "application/json", false); err == nil {
		t.Fatal("truncated response was accepted")
	}
	if err := o.l2.Set(key.String(), &Entry{Value: bad, StoredAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	got, err := o.Lookup(in, CheckInput{Temperature: &temp})
	if err != nil || got.Hit {
		t.Fatalf("historical truncated entry was reused: %+v %v", got, err)
	}
	if err := o.Store(key, []byte(engineeringAnswer), "application/json", false); err != nil {
		t.Fatal(err)
	}
	got, err = o.Lookup(in, CheckInput{Temperature: &temp})
	if err != nil || !got.Hit {
		t.Fatalf("complete stop response did not hit: %+v %v", got, err)
	}
}

func TestEngineeringL3RequestAndCandidateGuards(t *testing.T) {
	maxTemperature := 0.30
	opts := SemanticOptions{SingleTurnOnly: true, SkipTemporal: true, MinCosine: 0.95,
		MinLengthRatio: 0.8, MaxLengthRatio: 1.25, MaxTemperature: &maxTemperature}
	s := &semanticCache{opts: opts}
	t25, t31 := 0.25, 0.31
	cases := []struct {
		messages string
		temp     *float64
		want     bool
	}{
		{`[{"role":"system","content":"帮助"},{"role":"user","content":"说明计划"}]`, &t25, true},
		{`[{"role":"user","content":"第一轮"},{"role":"assistant","content":"回答"},{"role":"user","content":"总结一下"}]`, &t25, false},
		{`[{"role":"user","content":"今天的实时消息"}]`, &t25, false},
		{`[{"role":"user","content":"说明计划","function_call":{}}]`, &t25, false},
		{`[{"role":"user","content":"说明计划"}]`, &t31, false},
		{`[{"role":"user","content":"说明计划"}]`, nil, false},
	}
	for _, tc := range cases {
		in := SemanticInput{NormalizedMessages: []byte(tc.messages), Parameters: GenerationParams{Temperature: tc.temp}}
		if got := s.semanticRequestAllowed(in); got != tc.want {
			t.Errorf("request guard returned %v for %s, want %v", got, tc.messages, tc.want)
		}
	}
	query := semanticEntry{Question: "核对预算结果"}
	if !semanticCandidateAllowed(opts, query, semanticEntry{Question: "检查预算结果"}, 0.95) ||
		semanticCandidateAllowed(opts, query, semanticEntry{Question: "预算"}, 0.99) ||
		semanticCandidateAllowed(opts, query, semanticEntry{Question: "检查预算结果"}, 0.94) {
		t.Fatal("cosine and rune-length guards failed")
	}
	o, err := New(DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	o.semantic = s
	in := KeyInput{TenantID: "t", Model: "m", NormalizedMessages: []byte(cases[0].messages),
		Parameters: GenerationParams{Temperature: &t25}}
	result, err := o.Lookup(in, CheckInput{Temperature: &t25})
	if err != nil || result.Cacheable || !result.SemanticOnly {
		t.Fatalf("L3-only temperature path: %+v, %v", result, err)
	}
}

func TestEngineeringShardedL1BoundsAndInvalidation(t *testing.T) {
	opts := DefaultOptions()
	opts.L1Capacity, opts.L1Shards = 32, 4
	opts.L1MaxBytes, opts.L1MaxEntryBytes = 8192, 700
	s, err := newShardedL1(opts, opts.L1Admission)
	if err != nil {
		t.Fatal(err)
	}
	hot := "hot"
	entry := &Entry{Value: make([]byte, 128), modelScope: "model", StoredAt: time.Now()}
	if err := s.Set(hot, entry); err != nil {
		t.Fatal(err)
	}
	for range 20 {
		s.Get(hot)
	}
	for i := range 100 {
		key := fmt.Sprintf("scan-%d", i)
		s.Get(key)
		if err := s.Set(key, entry); err != nil {
			t.Fatal(err)
		}
	}
	if _, hit := s.Get(hot); !hit {
		t.Fatal("one-time scan evicted a hot entry")
	}
	for i := range s.shards {
		shard := &s.shards[i]
		if shard.usedBytes > shard.maxBytes || len(shard.items) > shard.capacity {
			t.Fatalf("shard %d exceeded its quota", i)
		}
	}
	if removed := s.invalidateModelScope("model"); removed == 0 || s.Stats().Entries != 0 {
		t.Fatalf("model invalidation left entries: %d", removed)
	}
}

func TestShardedL1StatsSeparateAdmissionRejectionAndEviction(t *testing.T) {
	opts := DefaultOptions()
	opts.L1Shards, opts.L1Capacity = 1, 2
	opts.L1MaxBytes, opts.L1MaxEntryBytes = 4096, 1024
	o, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	set := func(key string) {
		t.Helper()
		if err := o.l1.Set(key, &Entry{Value: []byte("value"), StoredAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	set("hot")
	for range 3 {
		o.l1.Get("hot")
	}
	set("cold")
	set("rising")
	if stats := o.Stats(); stats.L1Admissions != 1 || stats.L1Rejected != 1 || stats.L1.Evictions != 0 {
		t.Fatalf("a denied candidate was counted as an eviction: %+v", stats)
	}
	for range 8 {
		o.l1.Get("rising")
	}
	set("next")
	if stats := o.Stats(); stats.L1Admissions != 2 || stats.L1Rejected != 1 || stats.L1.Evictions != 1 {
		t.Fatalf("a promoted candidate must count one victim eviction: %+v", stats)
	}
	o.Reset()
	if stats := o.Stats(); stats.L1Admissions != 0 || stats.L1Rejected != 0 || stats.L1.Evictions != 0 {
		t.Fatalf("sharded statistics survived a reset: %+v", stats)
	}
}

func TestEngineeringShardedL1CompressionAndSketch(t *testing.T) {
	opts := DefaultOptions()
	opts.L1Shards, opts.L1Capacity = 2, 16
	opts.L1MaxBytes, opts.L1MaxEntryBytes, opts.L1Compress = 16*1024, 4*1024, true
	store, err := newShardedL1(opts, opts.L1Admission)
	if err != nil {
		t.Fatal(err)
	}
	key := "compressed"
	raw := []byte(strings.Repeat("完整答案", 160))
	if err := store.Set(key, &Entry{Value: raw, StoredAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	stored, zstd, found := store.getResident(key)
	if !found || !zstd || len(stored.Value) >= len(raw) {
		t.Fatal("compressible response was retained as raw bytes")
	}
	if got, ok := store.Get(key); !ok || !bytes.Equal(got.Value, raw) {
		t.Fatal("compressed response did not round-trip")
	}
	sketch := l1Sketch{counters: make([]byte, 32), width: 16, resetAfter: 20}
	for range 19 {
		sketch.Increment(key)
	}
	if got := sketch.Estimate(key); got != 15 {
		t.Fatalf("four-bit saturation = %d, want 15", got)
	}
	sketch.Increment(key)
	if got := sketch.Estimate(key); got != 7 {
		t.Fatalf("four-bit halving = %d, want 7", got)
	}
}

func TestEngineeringExactWritebackDeliversBeforeStoreAndFencesReset(t *testing.T) {
	opts := DefaultOptions()
	opts.Writeback = ExactWritebackOptions{Capacity: 1, MaxBytes: 1024, Workers: 1}
	o, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	key := Key{Hash: "r", Namespace: "test"}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	leader, err := o.Join(ctx, key, true)
	if err != nil || leader.Handle == nil {
		t.Fatalf("could not join: %+v %v", leader, err)
	}
	if status := leader.Handle.Complete([]byte("finish"), "text/plain", false); status != WriteQueued {
		t.Fatalf("completion status = %s", status)
	}
	waiter, err := o.Join(ctx, key, true)
	if err != nil || waiter.Status != JoinWaiter || string(waiter.Entry.Value) != "finish" {
		t.Fatalf("pending write hid completed answer: %+v %v", waiter, err)
	}
	if status, _ := o.StoreDeferred(Key{Namespace: "test", Hash: "extra"}, []byte("extra"), "text/plain", false); status != WriteDropped {
		t.Fatalf("saturated writeback status = %s", status)
	}
	o.Reset()
	waiter, err = o.Join(ctx, key, true)
	if err != nil || waiter.Status == JoinWaiter {
		t.Fatalf("a pre-reset completed value was reused: %+v %v", waiter, err)
	}
	cancel()
	o.RunExactWriteback(ctx)
	if _, ok := o.l2.Get(key.String()); ok {
		t.Fatal("obsolete queued entry survived reset")
	}
}

func TestEngineeringRedisZstdAndEpoch(t *testing.T) {
	addr := os.Getenv(redisTestAddrEnv)
	if addr == "" {
		t.Skip("set ROUTECACHE_TEST_REDIS to an isolated Redis instance")
	}
	base := uint64(time.Now().UnixNano())
	makeCache := func(epoch uint64) *Orchestrator {
		t.Helper()
		opts := DefaultOptions()
		opts.Epoch, opts.L2Driver, opts.L2Addr = epoch, "redis", addr
		opts.L2Compress, opts.L2SlidingTTL = true, true
		opts.L2TTL = 10 * time.Second
		o, err := New(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { o.Reset(); _ = o.l2.(*redisStore).Close() })
		return o
	}
	a, b := makeCache(base), makeCache(base+1)
	key := Key{Namespace: "test", Hash: "same"}
	answer := bytes.Repeat([]byte("正确文本"), 1024)
	if err := a.Store(key, answer, "application/json", false); err != nil {
		t.Fatal(err)
	}
	store := a.l2.(*redisStore)
	redisKey := store.redisKey(key.String())
	ctx := context.Background()
	raw, err := store.Client().Get(ctx, redisKey).Bytes()
	if err != nil || !bytes.HasPrefix(raw, []byte(redisZstdMarker)) {
		t.Fatalf("Redis entry did not use zstd: %v", err)
	}
	if err := store.Client().PExpire(ctx, redisKey, 2*time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	if got, ok := a.l2.Get(key.String()); !ok || !bytes.Equal(got.Value, answer) {
		t.Fatal("compressed payload did not round trip")
	}
	if ttl := store.Client().PTTL(ctx, redisKey).Val(); ttl < 8*time.Second {
		t.Fatalf("sliding TTL was not refreshed: %s", ttl)
	}
	if _, hit := b.l2.Get(key.String()); hit {
		t.Fatal("epoch rotation exposed an old entry")
	}
	legacy, _ := json.Marshal(storedEntry{Value: answer, StoredAt: time.Now().UnixMilli()})
	var parsed storedEntry
	if err := decodeRedisEntry(legacy, &parsed); err != nil || !bytes.Equal(parsed.Value, answer) {
		t.Fatal("legacy JSON entry cannot be read")
	}
}

func TestEngineeringRedisStackNativeHNSW(t *testing.T) {
	addr := os.Getenv("ROUTECACHE_TEST_REDIS_STACK")
	if addr == "" {
		t.Skip("set ROUTECACHE_TEST_REDIS_STACK to isolated Redis Stack with ON_TIMEOUT FAIL")
	}
	opts := SemanticOptions{vectorEpoch: uint64(time.Now().UnixNano()), MaxEntries: 2, QueryBudget: time.Second,
		VectorStore: SemanticVectorStoreOptions{Address: addr, Collection: "engineering-test"}}
	s, err := newRedisSemanticStore(opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	t.Cleanup(func() {
		s.Reset()
		_ = s.client.Do(context.Background(), "FT.DROPINDEX", s.index).Err()
		_ = s.client.Close()
	})
	entry := semanticEntryFrom(SemanticInput{Model: "m", TenantID: "t", NormalizedMessages: []byte(`[{"role":"user","content":"演示"}]`)}, "v1", 1024)
	entry.ID = "00000000-0000-0000-0000-000000000001"
	entry.Vector = []float64{1, 0, 0}
	entry.Value, entry.ContentType = []byte(engineeringAnswer), "application/json"
	entry.StoredAt, entry.ExpiresAt = time.Now(), time.Now().Add(time.Minute)
	if err := s.Probe(ctx, entry.Vector); err != nil {
		t.Fatal(err)
	}
	if err := s.Probe(ctx, entry.Vector); err != nil {
		t.Fatalf("idempotent create: %v", err)
	}
	cache := &semanticCache{store: s, opts: SemanticOptions{Stage1: Stage1Options{FenceOnly: true, LocalBudget: 25 * time.Millisecond}}}
	if plan := cache.planSemanticLookup(ctx, entry); plan.Verdict != stage1DefiniteMiss || plan.ReasonCode != semanticReasonNoFenceEntries {
		t.Fatalf("empty namespace needs authoritative no-fence proof: %+v", plan)
	}
	writer, err := newRedisSemanticStore(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.client.Close() })
	if err := writer.Put(ctx, entry); err != nil {
		t.Fatal(err)
	}
	if plan := cache.planSemanticLookup(ctx, entry); plan.Verdict != stage1Escalate || len(plan.CandidateIDs) != 0 {
		t.Fatalf("cross-gateway write must go through full KNN: %+v", plan)
	}
	foreignPrompt := entry
	foreignPrompt.PromptScope = semanticScope("other system prompt")
	if plan := cache.planSemanticLookup(ctx, foreignPrompt); plan.Verdict != stage1DefiniteMiss {
		t.Fatalf("a different prompt fence must stay empty: %+v", plan)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if plan := cache.planSemanticLookup(canceled, foreignPrompt); plan.Verdict != stage1Escalate {
		t.Fatalf("a canceled probe is not proof: %+v", plan)
	}
	loaded, err := s.Load(ctx, 2)
	if err != nil || len(loaded) != 1 || loaded[0].ID != entry.ID {
		t.Fatalf("native index warmup: %+v %v", loaded, err)
	}
	got, err := s.SearchWithin(ctx, entry, entry.Vector, 2, []string{entry.ID})
	if err != nil || len(got.Items) != 1 || got.Items[0].DenseScore < 0.99 {
		t.Fatalf("native scoped search: %+v %v", got, err)
	}
	other := entry
	other.TenantScope = semanticScope("other")
	got, err = s.Search(ctx, other, entry.Vector, 2)
	if err != nil || len(got.Items) != 0 {
		t.Fatalf("tenant fence allowed a foreign hit: %+v %v", got, err)
	}
}
