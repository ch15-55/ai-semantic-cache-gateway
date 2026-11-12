package cache

import (
	"context"
	"testing"
)

func versionedTestKey(t *testing.T, revision string) Key {
	t.Helper()
	key, err := BuildKey(KeyInput{
		TenantID:           "tenant-a",
		Model:              "model-a",
		ModelRevision:      revision,
		NormalizedMessages: []byte(`[{"role":"user","content":"hello"}]`),
	})
	if err != nil {
		t.Fatalf("BuildKey: %v", err)
	}
	return key
}

// TestVersionFenceRejectsLateOldResult covers the critical rolling-release
// race: revision r1 begins inference, r2 is activated, then r1 completes.
// The old result must never repopulate either L1 or L2 after the switch.
func TestVersionFenceRejectsLateOldResult(t *testing.T) {
	opts := DefaultOptions()
	opts.L1Admission.Enabled = false
	o, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	oldKey := versionedTestKey(t, "r1")
	newKey := versionedTestKey(t, "r2")
	o.ActivateModelVersion("model-a", "r1")
	if err := o.Store(oldKey, []byte(`{"answer":"old"}`), "application/json", false); err != nil {
		t.Fatalf("Store r1: %v", err)
	}
	if got := o.Stats().L1.Entries; got != 1 {
		t.Fatalf("r1 应进入 L1，实际 %d", got)
	}

	// Activate r2 invalidates only model-a's L1 entries and installs the fence.
	o.ActivateModelVersion("model-a", "r2")
	if got := o.Stats().L1.Entries; got != 0 {
		t.Fatalf("切换版本后旧 L1 必须失效，实际还有 %d 条", got)
	}
	if err := o.Store(oldKey, []byte(`{"answer":"late-old"}`), "application/json", false); err != nil {
		t.Fatalf("旧请求回写应被安全忽略，不应报错: %v", err)
	}
	if got := o.Stats().StaleStores; got != 1 {
		t.Fatalf("应记录一次旧版本回写拒绝，实际 %d", got)
	}
	if old, ok := o.l2.Get(oldKey.String()); !ok || string(old.Value) != `{"answer":"old"}` {
		t.Fatalf("旧命名空间可保留切换前结果，但晚到结果不得覆盖它: entry=%+v ok=%v", old, ok)
	}

	if err := o.Store(newKey, []byte(`{"answer":"new"}`), "application/json", false); err != nil {
		t.Fatalf("Store r2: %v", err)
	}
	lookup, err := o.Lookup(KeyInput{
		TenantID:           "tenant-a",
		Model:              "model-a",
		ModelRevision:      "r2",
		NormalizedMessages: []byte(`[{"role":"user","content":"hello"}]`),
	}, CheckInput{Temperature: &zeroTemp})
	if err != nil || !lookup.Hit || string(lookup.Entry.Value) != `{"answer":"new"}` {
		t.Fatalf("r2 必须命中新结果，lookup=%+v err=%v", lookup, err)
	}
}

func TestVersionFenceSupportsExplicitRollback(t *testing.T) {
	o, err := New(DefaultOptions())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	oldKey := versionedTestKey(t, "r1")
	newKey := versionedTestKey(t, "r2")

	o.ActivateModelVersion("model-a", "r1")
	o.ActivateModelVersion("model-a", "r2")
	if err := o.Store(oldKey, []byte("old"), "text/plain", false); err != nil {
		t.Fatalf("stale Store: %v", err)
	}
	if err := o.Store(newKey, []byte("new"), "text/plain", false); err != nil {
		t.Fatalf("r2 Store: %v", err)
	}

	// 回滚是一次新的显式激活：r2 的在途结果随后不能再写入，r1 可以。
	o.ActivateModelVersion("model-a", "r1")
	if err := o.Store(newKey, []byte("late-new"), "text/plain", false); err != nil {
		t.Fatalf("late r2 Store: %v", err)
	}
	if err := o.Store(oldKey, []byte("rolled-back"), "text/plain", false); err != nil {
		t.Fatalf("r1 rollback Store: %v", err)
	}
	if got := o.Stats().StaleStores; got != 2 {
		t.Fatalf("切换与回滚各应拒绝一次旧回写，实际 %d", got)
	}
}

func TestRetiredModelRejectsLookupAndStore(t *testing.T) {
	o, err := New(DefaultOptions())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	key := versionedTestKey(t, "r1")
	o.ActivateModelVersion("model-a", "r1")
	o.RetireModel("model-a")
	if err := o.Store(key, []byte("late"), "text/plain", false); err != nil {
		t.Fatalf("Store: %v", err)
	}
	lookup, err := o.Lookup(KeyInput{
		TenantID:           "tenant-a",
		Model:              "model-a",
		ModelRevision:      "r1",
		NormalizedMessages: []byte(`[{"role":"user","content":"hello"}]`),
	}, CheckInput{Temperature: &zeroTemp})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if lookup.Hit || lookup.Cacheable || lookup.Decision.Reason != "缓存版本已失效" {
		t.Fatalf("下线模型的旧版本不得命中或写入，实际 %+v", lookup)
	}
}

// Compile-time guard for the blocking subscriber API. Its cross-process Redis
// behaviour is exercised in redis_test.go when ROUTECACHE_TEST_REDIS is set.
func TestRunInvalidationSubscriberMemoryNoop(t *testing.T) {
	o, err := New(DefaultOptions())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	o.RunInvalidationSubscriber(context.Background())
}
