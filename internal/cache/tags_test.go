package cache

import (
	"context"
	"errors"
	"testing"
	"time"
)

func taggedKey(t *testing.T, o *Orchestrator, tenant, message string, raw ...string) Key {
	t.Helper()
	tags, err := o.NormalizeTags(raw)
	if err != nil {
		t.Fatal(err)
	}
	in := KeyInput{TenantID: tenant, Model: "m", ModelRevision: "v1", NormalizedMessages: []byte(message)}
	if err := o.BindTags(context.Background(), &in, tags); err != nil {
		t.Fatal(err)
	}
	key, err := BuildKey(in)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestTagInvalidationPreservesOtherDocumentsAndRejectsLateWrites(t *testing.T) {
	for _, shards := range []int{0, 2} {
		name := "lru"
		if shards != 0 {
			name = "sharded"
		}
		t.Run(name, func(t *testing.T) {
			opts := DefaultOptions()
			opts.Tags.Enabled = true
			opts.L1Admission.Enabled = false
			opts.L1Shards = shards
			if shards != 0 {
				opts.L1MaxBytes = 1 << 20
				opts.L1MaxEntryBytes = 1 << 14
			}
			o, err := New(opts)
			if err != nil {
				t.Fatal(err)
			}
			const messages = `[{"role":"user","content":"Which document applies?"}]`
			a := taggedKey(t, o, "a", messages, "doc:a", " doc:common ")
			b := taggedKey(t, o, "a", messages, "doc:b")
			other := taggedKey(t, o, "b", messages, "doc:a", "doc:common")
			for _, key := range []Key{a, b, other} {
				if err := o.Store(key, []byte("version 1"), "text/plain", false); err != nil {
					t.Fatal(err)
				}
			}
			r, err := o.InvalidateTags(context.Background(), "a", []string{"doc:a", "doc:common"})
			if err != nil || r.L1Deleted != 1 || r.L2Deleted != 1 || r.L3Deleted != 0 {
				t.Fatalf("receipt = %+v, err = %v", r, err)
			}
			if err := o.Store(a, []byte("late version 1"), "text/plain", false); !errors.Is(err, errTagStale) {
				t.Fatalf("old in-flight write = %v", err)
			}
			fresh := taggedKey(t, o, "a", messages, "doc:common", "doc:a")
			if a.String() == fresh.String() || b.String() != taggedKey(t, o, "a", messages, "doc:b").String() {
				t.Fatal("generation change escaped the selected tenant tags")
			}
			for _, layer := range []Store{o.l1, o.l2} {
				for _, key := range []Key{a, fresh} {
					if _, ok := layer.Get(key.String()); ok {
						t.Fatalf("%s returned an invalidated record", layer.Name())
					}
				}
				for _, key := range []Key{b, other} {
					if _, ok := layer.Get(key.String()); !ok {
						t.Fatalf("%s deleted an unrelated record", layer.Name())
					}
				}
			}
		})
	}
}

func TestTagIndexDropsEvictedAndExpiredMembers(t *testing.T) {
	lru := NewLRUStore(1, time.Minute).(*lruStore)
	lru.tags = &tagIndex{limit: 1}
	tags := tagSet{Scope: "tenant", Names: []string{"doc:a"}}
	if err := lru.Set("a1", &Entry{StoredAt: time.Now(), tags: &tagBinding{tagSet: tags}}); err != nil {
		t.Fatal(err)
	}
	if err := lru.Set("a2", &Entry{StoredAt: time.Now(), tags: &tagBinding{tagSet: tags}}); !errors.Is(err, errTagCapacity) {
		t.Fatalf("per-tag capacity = %v", err)
	}
	if err := lru.Set("b1", &Entry{StoredAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if len(lru.tags.members(tags)) != 0 {
		t.Fatal("eviction kept a tag membership")
	}
	if err := lru.Set("a3", &Entry{StoredAt: time.Now().Add(-2 * time.Minute), tags: &tagBinding{tagSet: tags}}); err != nil {
		t.Fatal(err)
	}
	if _, ok := lru.Get("a3"); ok || len(lru.tags.members(tags)) != 0 {
		t.Fatal("expiry kept a tag membership")
	}
}
