package cache

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSemanticProfileIdentityV2FramingAndScopes(t *testing.T) {
	base := semanticEntryFrom(stage1TestInput("tenant-a", "如何配置日志级别？"), "kb-r1", 128)
	baseID := semanticID(base)
	compact := strings.ReplaceAll(baseID, "-", "")
	if decoded, err := hex.DecodeString(compact); err != nil || len(decoded) != 16 || len(baseID) != 36 || baseID[8] != '-' || baseID[13] != '-' || baseID[18] != '-' || baseID[23] != '-' {
		t.Fatalf("invalid Qdrant UUID text: %q", baseID)
	}
	for _, field := range []string{"TenantScope", "ModelScope", "RevisionScope", "KnowledgeScope", "ConstraintScope", "ExtraScope", "PromptScope", "Question", "Evidence"} {
		t.Run(field, func(t *testing.T) {
			other := base
			value := reflect.ValueOf(&other).Elem().FieldByName(field)
			value.SetString(value.String() + " changed")
			if semanticID(other) == baseID {
				t.Fatalf("%s did not change profile identity", field)
			}
		})
	}
	updated := base
	updated.ID, updated.Value, updated.Vector = "ignored", []byte("new answer"), []float64{0, 1, 0}
	updated.Session, updated.ContentType, updated.DenseScore = "new history", "text/plain", .1
	updated.Slots = map[string]string{"ignored": "metadata"}
	updated.StoredAt, updated.ExpiresAt = time.Now(), time.Now().Add(time.Hour)
	if semanticID(updated) != baseID {
		t.Fatal("answer/vector/time/derived metadata changed a stable profile ID")
	}
	// Domain separation also applies to an unscoped entry; no old ID is reused.
	base.ExtraScope = ""
	legacy := sha256.Sum256([]byte(base.TenantScope + base.ModelScope + base.RevisionScope + base.KnowledgeScope + base.ConstraintScope + base.PromptScope + semanticRecordKey(base) + base.Evidence))
	if strings.ReplaceAll(semanticID(base), "-", "") == hex.EncodeToString(legacy[:16]) {
		t.Fatal("v2 reused the legacy ID domain")
	}
	left, right := base, base
	left.TenantScope, left.ModelScope = "a", "bc"
	right.TenantScope, right.ModelScope = "ab", "c"
	if semanticID(left) == semanticID(right) {
		t.Fatal("adjacent scope fields were not framed independently")
	}
}

func TestSemanticProfileIdentityV2EvidenceChunks(t *testing.T) {
	base := semanticEntryFrom(stage1TestInput("tenant-a", "如何配置日志级别？"), "kb-r1", 128)
	base.Evidence = "First paragraph discusses configuration. Second paragraph describes restart. Third paragraph records verification. Fourth paragraph lists rollback."
	entries := semanticProfileEntries(base, 8, 2)
	chunks := semanticEvidenceChunks(base.Evidence, 8, 2)
	if len(entries) < 2 || len(entries) != len(chunks) {
		t.Fatal("expected multiple bounded Evidence profiles")
	}
	seen := map[string]bool{}
	for i, entry := range entries {
		if entry.Evidence != chunks[i] || entry.Question != base.Question || !sameSemanticFence(base, entry) {
			t.Fatal("chunk inputs or fences changed")
		}
		id := semanticID(entry)
		if seen[id] {
			t.Fatal("distinct Evidence chunks shared an ID")
		}
		seen[id] = true
		entry.ExtraScope += " changed"
		if semanticID(entry) == id {
			t.Fatal("an Evidence chunk omitted ExtraScope")
		}
	}
}

func profileIdentityInputs() [2]SemanticInput {
	first := stage1TestInput("tenant-a", "第 10 题：请简要说明「车险的报案时限」的三个要点。")
	first.Extra = map[string]string{"model_max_context": "32768"}
	second := first
	second.Extra = map[string]string{"model_max_context": "16384"}
	return [2]SemanticInput{first, second}
}

func profileIdentityEntries(t *testing.T, o *Orchestrator, count int) []semanticEntry {
	t.Helper()
	entries, err := o.semantic.store.(*stage1FakeStore).Load(context.Background(), 8)
	if err != nil || len(entries) != count {
		t.Fatalf("stored profiles: got %d want %d, err=%v", len(entries), count, err)
	}
	o.semantic.index.load(entries)
	return entries
}

func TestSemanticProfileIdentityAlternatingScopesUpdateAndRead(t *testing.T) {
	o, _ := recordIdentityCache(t)
	inputs := profileIdentityInputs()
	ids := map[string]string{}
	for round := 0; round < 3; round++ {
		for i, in := range inputs {
			o.semantic.profile(context.Background(), semanticTask{in: in, value: []byte(fmt.Sprintf("scope-%d-round-%d", i, round)), contentType: "application/json"})
		}
		for _, entry := range profileIdentityEntries(t, o, 2) {
			if old := ids[entry.ExtraScope]; old != "" && old != entry.ID {
				t.Fatal("same-scope update changed the actual stored ID")
			}
			ids[entry.ExtraScope] = entry.ID
		}
		for i, in := range inputs {
			result := o.semantic.lookup(context.Background(), in)
			if !result.Hit || result.Entry == nil || string(result.Entry.Value) != fmt.Sprintf("scope-%d-round-%d", i, round) {
				t.Fatalf("wrong same-scope answer after update: scope=%d round=%d result=%+v", i, round, result)
			}
		}
	}
	unique := map[string]bool{}
	for _, id := range ids {
		unique[id] = true
	}
	if len(ids) != 2 || len(unique) != 2 {
		t.Fatal("two scopes did not keep distinct stable IDs")
	}
}

func TestSemanticProfileIdentityConcurrentScopes(t *testing.T) {
	o, _ := recordIdentityCache(t)
	inputs := profileIdentityInputs()
	start := make(chan struct{})
	var work sync.WaitGroup
	for n := 0; n < 16; n++ {
		i := n % len(inputs)
		work.Add(1)
		go func() {
			defer work.Done()
			<-start
			o.semantic.profile(context.Background(), semanticTask{in: inputs[i], value: []byte(fmt.Sprintf("scope-%d", i)), contentType: "application/json"})
		}()
	}
	close(start)
	work.Wait()
	entries := profileIdentityEntries(t, o, 2)
	if entries[0].ID == entries[1].ID || entries[0].ExtraScope == entries[1].ExtraScope {
		t.Fatal("concurrent scope writes shared a profile")
	}
	for i, in := range inputs {
		result := o.semantic.lookup(context.Background(), in)
		if !result.Hit || result.Entry == nil || string(result.Entry.Value) != fmt.Sprintf("scope-%d", i) {
			t.Fatalf("concurrent write/read crossed scope %d: %+v", i, result)
		}
	}
}

func TestSemanticProfileIdentityResetAndCancellation(t *testing.T) {
	o, _ := recordIdentityCache(t)
	inputs := profileIdentityInputs()
	for _, in := range inputs {
		o.semantic.profile(context.Background(), semanticTask{in: in, value: []byte("answer")})
	}
	before := profileIdentityEntries(t, o, 2)
	oldGeneration := o.semantic.cacheVectors.epoch()
	o.Reset()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, in := range inputs {
		o.semantic.profile(ctx, semanticTask{in: in, value: []byte("canceled"), generation: o.semantic.profileGeneration.Load()})
	}
	o.semantic.cacheVectors.load(context.Background(), before, o.semantic.opts, oldGeneration)
	profileIdentityEntries(t, o, 0)
	if len(o.semantic.cacheVectors.entries) != 0 {
		t.Fatal("old scoped vector metadata refilled the reset generation")
	}
	for _, in := range inputs {
		o.semantic.profile(context.Background(), semanticTask{in: in, value: []byte("new answer"), generation: o.semantic.profileGeneration.Load()})
	}
	after := profileIdentityEntries(t, o, 2)
	beforeIDs, afterIDs := []string{before[0].ID, before[1].ID}, []string{after[0].ID, after[1].ID}
	sort.Strings(beforeIDs)
	sort.Strings(afterIDs)
	if !reflect.DeepEqual(beforeIDs, afterIDs) {
		t.Fatal("Reset changed deterministic scoped IDs")
	}
}

func profileIdentityPoint(e semanticEntry) map[string]any {
	return map[string]any{"id": e.ID, "vector": e.Vector, "score": 1.0, "payload": map[string]any{
		"entry_kind": "routecache_semantic", "tenant_scope": e.TenantScope, "model_scope": e.ModelScope,
		"revision_scope": e.RevisionScope, "knowledge_scope": e.KnowledgeScope, "constraint_scope": e.ConstraintScope,
		"extra_scope": e.ExtraScope, "prompt_scope": e.PromptScope, "question": e.Question, "evidence": e.Evidence,
		"slots": e.Slots, "stored_at": e.StoredAt.Unix(), "expires_at": e.ExpiresAt.Unix(),
		"value": base64.StdEncoding.EncodeToString(e.Value), "content_type": e.ContentType,
	}}
}

func profileIdentityQdrantReader(t *testing.T, points []map[string]any, q semanticEntry) *qdrantSemanticStore {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("a read rewrote stored data: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		result := points
		if strings.HasSuffix(r.URL.Path, "/points/scroll") {
			selector, _ := body["with_payload"].(map[string]any)
			include, _ := selector["include"].([]any)
			fields := map[string]bool{}
			for _, key := range include {
				fields[key.(string)] = true
			}
			if !fields["profile_identity_version"] {
				t.Error("metadata projection hid the identity version")
			}
			result = make([]map[string]any, 0, len(points))
			for _, point := range points {
				payload := map[string]any{}
				for key := range fields {
					if value, present := point["payload"].(map[string]any)[key]; present {
						payload[key] = value
					}
				}
				projected := map[string]any{"id": point["id"], "payload": payload}
				if body["with_vector"] == true {
					projected["vector"] = point["vector"]
				}
				result = append(result, projected)
			}
		} else if strings.HasSuffix(r.URL.Path, "/points/query") {
			filter, _ := body["filter"].(map[string]any)
			must, _ := filter["must"].([]any)
			actual := map[string]string{}
			for _, raw := range must {
				clause := raw.(map[string]any)
				if key, ok := clause["key"].(string); ok {
					actual[key], _ = clause["match"].(map[string]any)["value"].(string)
				}
			}
			want := map[string]string{"entry_kind": "routecache_semantic", "tenant_scope": q.TenantScope, "model_scope": q.ModelScope, "revision_scope": q.RevisionScope, "knowledge_scope": q.KnowledgeScope, "constraint_scope": q.ConstraintScope, "extra_scope": q.ExtraScope, "prompt_scope": q.PromptScope}
			if !reflect.DeepEqual(actual, want) {
				t.Errorf("server-side fence changed: %+v", actual)
			}
		} else {
			t.Errorf("unexpected read path: %s", r.URL.Path)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"points": result, "next_page_offset": nil}})
	}))
	t.Cleanup(server.Close)
	return newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "identity"}, time.Second)
}

func profileIdentityReadEntry() semanticEntry {
	e := semanticEntryFrom(profileIdentityInputs()[0], "kb-r1", 128)
	e.ID, e.Vector, e.Value = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", []float64{1, 0, 0}, []byte("verified answer")
	e.StoredAt, e.ExpiresAt = time.Now(), time.Now().Add(time.Hour)
	return e
}

func TestSemanticProfileIdentityQdrantPutMarker(t *testing.T) {
	point := make(chan map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || !strings.HasSuffix(r.URL.Path, "/points") || r.URL.Query().Get("wait") != "true" {
			t.Errorf("unexpected write: %s %s", r.Method, r.URL)
		}
		var body struct{ Points []map[string]any }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Points) != 1 {
			t.Error("invalid point write")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		point <- body.Points[0]
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer server.Close()
	e := profileIdentityReadEntry()
	e.ID = semanticID(e)
	store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "identity"}, time.Second)
	if err := store.Put(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	actual := <-point
	payload := actual["payload"].(map[string]any)
	if actual["id"] != e.ID || payload["profile_identity_version"] != "v2" || payload["extra_scope"] != e.ExtraScope || payload["value"] != base64.StdEncoding.EncodeToString(e.Value) {
		t.Fatal("new point identity marker or native data changed")
	}
}

func TestSemanticProfileIdentityQdrantVersionPolicy(t *testing.T) {
	for _, tc := range []struct {
		name    string
		present bool
		marker  any
		valid   bool
	}{
		{"legacy", false, nil, true}, {"v2", true, "v2", true},
		{"null", true, nil, false}, {"bool", true, false, false}, {"number", true, 2, false},
		{"empty", true, "", false}, {"unknown", true, "v3", false}, {"case", true, "V2", false},
		{"array", true, []string{"v2"}, false}, {"object", true, map[string]string{"version": "v2"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := profileIdentityReadEntry()
			point := profileIdentityPoint(e)
			if tc.present {
				point["payload"].(map[string]any)["profile_identity_version"] = tc.marker
			}
			store := profileIdentityQdrantReader(t, []map[string]any{point}, e)
			for _, narrowed := range []bool{false, true} {
				var result semanticSearchOutcome
				var err error
				if narrowed {
					result, err = store.SearchWithin(context.Background(), e, e.Vector, 4, []string{e.ID})
				} else {
					result, err = store.Search(context.Background(), e, e.Vector, 4)
				}
				if err != nil {
					t.Fatal(err)
				}
				if tc.valid {
					if len(result.Items) != 1 || result.Items[0].ID != e.ID || string(result.Items[0].Value) != string(e.Value) {
						t.Fatalf("stored source was not preserved: %+v", result)
					}
				} else if len(result.Items) != 0 || result.FenceRejected != 1 {
					t.Fatal("unsupported version reached the answer path")
				}
			}
			for _, vectors := range []bool{false, true} {
				var entries []semanticEntry
				var err error
				if vectors {
					entries, err = store.LoadVectors(context.Background(), 4)
				} else {
					entries, err = store.Load(context.Background(), 4)
				}
				if tc.valid {
					if err != nil || len(entries) != 1 || entries[0].ID != e.ID || len(entries[0].Value) != 0 {
						t.Fatalf("metadata did not preserve opaque ID: %+v %v", entries, err)
					}
				} else if err == nil {
					t.Fatal("unsupported version became a valid metadata snapshot")
				}
			}
		})
	}
}

func TestSemanticProfileIdentityLegacyCoexistenceAndFences(t *testing.T) {
	legacy := profileIdentityReadEntry()
	current := legacy
	current.ID = semanticID(current)
	oldPoint, newPoint := profileIdentityPoint(legacy), profileIdentityPoint(current)
	newPoint["payload"].(map[string]any)["profile_identity_version"] = "v2"
	points := []map[string]any{oldPoint, newPoint}
	for i, field := range []string{"TenantScope", "ModelScope", "RevisionScope", "KnowledgeScope", "ConstraintScope", "ExtraScope", "PromptScope"} {
		other := legacy
		other.ID = fmt.Sprintf("bbbbbbbb-bbbb-bbbb-bbbb-%012d", i)
		value := reflect.ValueOf(&other).Elem().FieldByName(field)
		value.SetString(value.String() + " changed")
		points = append(points, profileIdentityPoint(other))
	}
	missingExtra := profileIdentityPoint(legacy)
	missingExtra["id"] = "cccccccc-cccc-cccc-cccc-cccccccccccc"
	delete(missingExtra["payload"].(map[string]any), "extra_scope")
	points = append(points, missingExtra)
	expired := legacy
	expired.ID, expired.ExpiresAt = "dddddddd-dddd-dddd-dddd-dddddddddddd", time.Now().Add(-time.Hour)
	points = append(points, profileIdentityPoint(expired))
	store := profileIdentityQdrantReader(t, points, legacy)
	result, err := store.Search(context.Background(), legacy, legacy.Vector, len(points))
	if err != nil || len(result.Items) != 2 || result.FenceRejected != 8 || result.ExpiredRejected != 1 {
		t.Fatalf("legacy compatibility relaxed a fence or TTL: %+v %v", result, err)
	}
	entries, err := store.Load(context.Background(), 32)
	if err != nil {
		t.Fatal(err)
	}
	index := newSemanticIndex(DefaultStage1Options())
	index.load(entries)
	plan := index.plan(legacy)
	// Stage1 metadata intentionally has no TTL decision. An expired point
	// in the same fence can be shortlisted, but cannot survive retrieval.
	validIDs := []string{legacy.ID, current.ID}
	got, want := append([]string(nil), plan.CandidateIDs...), []string{legacy.ID, current.ID, expired.ID}
	sort.Strings(got)
	sort.Strings(want)
	if plan.Verdict != stage1Candidates || !reflect.DeepEqual(got, want) {
		t.Fatalf("restored candidate IDs were rewritten, deduplicated or crossed fences: %+v", plan)
	}
	narrowed, err := store.SearchWithin(context.Background(), legacy, legacy.Vector, len(points), plan.CandidateIDs)
	if err != nil || len(narrowed.Items) != 2 || narrowed.FenceRejected != 8 || narrowed.ExpiredRejected != 1 {
		t.Fatalf("narrowed restored candidates bypassed a fence or TTL: %+v %v", narrowed, err)
	}
	vectorEntries, err := store.LoadVectors(context.Background(), 32)
	if err != nil {
		t.Fatal(err)
	}
	var vectors semanticCacheVectors
	opts := vectorPredictionTestOptions()
	opts.MaxEntries, opts.Stage1.IndexMaxEntries = 32, 32
	vectors.load(context.Background(), vectorEntries, opts, vectors.epoch())
	predicted := vectors.predict(context.Background(), legacy, legacy.Vector, validIDs, opts)
	if len(predicted) != 2 {
		t.Fatalf("restored vector metadata lost coexistence or crossed fences: %+v", predicted)
	}
	for _, point := range points[2:] {
		if prediction := vectors.predict(context.Background(), legacy, legacy.Vector, []string{legacy.ID, point["id"].(string)}, opts); len(prediction) != 0 {
			t.Fatal("restored vector metadata accepted another fence or expired point")
		}
	}
}

func TestSemanticProfileIdentityUnsupportedSnapshotKeepsPublishedIndex(t *testing.T) {
	o, _ := recordIdentityCache(t)
	e := profileIdentityReadEntry()
	o.semantic.index.load([]semanticEntry{e})
	point := profileIdentityPoint(e)
	point["payload"].(map[string]any)["profile_identity_version"] = "v3"
	o.semantic.store = profileIdentityQdrantReader(t, []map[string]any{point}, e)
	o.semantic.warmIndex(context.Background())
	plan := o.semantic.index.plan(e)
	if plan.Verdict != stage1Candidates || len(plan.CandidateIDs) != 1 || plan.CandidateIDs[0] != e.ID || o.semantic.failures.Load() != 1 {
		t.Fatalf("failed version snapshot replaced the previously published index: %+v", plan)
	}
}
