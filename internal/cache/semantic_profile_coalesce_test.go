package cache

import (
	"context"
	"testing"
)

func TestSemanticProfileCoalescePreservesChangedAnswerAndVersion(t *testing.T) {
	service := newStage1CountingService(t)
	t.Cleanup(service.Close)
	store := newStage1FakeStore()
	o := newStage1TestCache(t, service, store, func(opts *SemanticOptions) { opts.CoalesceProfiles = true })
	s := o.semantic
	input := stage1TestInput("tenant-a", "pending original question")
	s.enqueue(input, []byte("original"), "application/json")
	s.enqueue(input, []byte("original"), "application/json")
	s.enqueue(input, []byte("changed answer"), "application/json")
	changed := input
	changed.ModelRevision = "r2"
	s.enqueue(changed, []byte("new revision"), "application/json")
	if len(s.queue) != 3 || s.pendingProfiles != 3 || s.coalescedProfiles.Load() != 1 || s.dropped.Load() != 0 {
		t.Fatalf("pending identity lost changed updates: queue=%d pending=%d merged=%d dropped=%d", len(s.queue), s.pendingProfiles, s.coalescedProfiles.Load(), s.dropped.Load())
	}
	o.RequestSemanticDrain()
	done := make(chan struct{})
	go func() { defer close(done); s.runWorker(context.Background()) }()
	awaitSemanticFlightDone(t, done)
	entries, err := store.Load(context.Background(), 16)
	if err != nil || len(entries) != 2 || s.stores.Load() != 3 || len(s.pendingProfileKeys) != 0 {
		t.Fatalf("drain lost independent writes: entries=%+v err=%v stores=%d", entries, err, s.stores.Load())
	}
	for _, entry := range entries {
		if entry.RevisionScope == semanticScope("r1") && string(entry.Value) != "changed answer" {
			t.Fatal("coalescing delayed or overwrote changed knowledge")
		}
	}
}

func TestSemanticProfileCoalesceDefaultCapacityAndDequeueRetry(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "default_off", true: "enabled"}[enabled], func(t *testing.T) {
			service := newStage1CountingService(t)
			t.Cleanup(service.Close)
			o := newStage1TestCache(t, service, newStage1FakeStore(), func(opts *SemanticOptions) { opts.CoalesceProfiles = enabled })
			s := o.semantic
			input := stage1TestInput("tenant-a", "same question")
			for i := 0; i < cap(s.queue)+1; i++ {
				s.enqueue(input, []byte("same answer"), "application/json")
			}
			if !enabled {
				if len(s.queue) != cap(s.queue) || s.dropped.Load() != 1 || s.coalescedProfiles.Load() != 0 || len(s.pendingProfileKeys) != 0 {
					t.Fatal("default queue semantics changed")
				}
				return
			}
			if len(s.queue) != 1 || s.coalescedProfiles.Load() != int64(cap(s.queue)) {
				t.Fatal("identical queued writes did not merge")
			}
			task := <-s.queue
			s.forgetPendingProfile(task)
			s.enqueue(input, []byte("same answer"), "application/json")
			if len(s.queue) != 1 || len(s.pendingProfileKeys) != 1 {
				t.Fatal("dequeued work suppressed a retry")
			}
			s.reset()
			s.enqueue(input, []byte("same answer"), "application/json")
			if len(s.queue) != 2 {
				t.Fatal("old generation suppressed post-Reset learning")
			}
		})
	}
}

func TestSemanticProfileCoalesceKeyKeepsFullInputAndPayload(t *testing.T) {
	input := stage1TestInput("tenant-a", "full question")
	key, ok := semanticPendingProfileKey(input, []byte("answer"), "application/json", 1)
	if !ok {
		t.Fatal("valid input fingerprint failed")
	}
	for _, change := range []struct {
		name string
		edit func(*SemanticInput)
	}{
		{"messages", func(in *SemanticInput) { in.NormalizedMessages = append([]byte(" "), in.NormalizedMessages...) }},
		{"version", func(in *SemanticInput) { in.ModelRevision += "-changed" }},
		{"extra", func(in *SemanticInput) { in.Extra = map[string]string{"unknown": "constraint"} }},
		{"tenant", func(in *SemanticInput) { in.TenantID += "-changed" }},
	} {
		t.Run(change.name, func(t *testing.T) {
			other := input
			change.edit(&other)
			if changed, ok := semanticPendingProfileKey(other, []byte("answer"), "application/json", 1); !ok || changed == key {
				t.Fatal("changed full request was coalesced")
			}
		})
	}
	for _, change := range []struct {
		value       []byte
		contentType string
		generation  uint64
	}{{[]byte("changed answer"), "application/json", 1}, {[]byte("answer"), "text/plain", 1}, {[]byte("answer"), "application/json", 2}} {
		if changed, ok := semanticPendingProfileKey(input, change.value, change.contentType, change.generation); !ok || changed == key {
			t.Fatal("payload or Reset generation was coalesced")
		}
	}
}

func TestSemanticProfileCoalescePreservesABAWithSharedStorageIdentity(t *testing.T) {
	for _, rewrite := range []bool{false, true} {
		t.Run(map[bool]string{false: "same_input", true: "equivalent_rewrite"}[rewrite], func(t *testing.T) {
			service := newStage1CountingService(t)
			defer service.Close()
			store := newStage1FakeStore()
			o := newStage1TestCache(t, service, store, func(opts *SemanticOptions) { opts.CoalesceProfiles = true })
			s := o.semantic
			base := stage1TestInput("tenant-a", "第 10 题：请简要说明「车险的报案时限」的三个要点。")
			other := base
			if rewrite {
				other = stage1TestInput("tenant-a", "第 10 题：请简要说明「车险的报案时限」的三个要点。谢谢。")
			}
			entry := func(in SemanticInput) semanticEntry {
				return semanticEntryFrom(in, s.opts.KnowledgeRevision, s.opts.ContextWindowTokens)
			}
			if semanticID(entry(base)) != semanticID(entry(other)) {
				t.Fatal("regression requires the same actual storage identity")
			}
			for i, input := range []SemanticInput{base, other, base} {
				s.enqueue(input, []byte([]string{"A", "B", "A"}[i]), "application/json")
			}
			if len(s.queue) != 3 || s.coalescedProfiles.Load() != 0 {
				t.Fatal("A/B/A lost the latest A update")
			}
			o.RequestSemanticDrain()
			done := make(chan struct{})
			go func() { defer close(done); s.runWorker(context.Background()) }()
			awaitSemanticFlightDone(t, done)
			entries, err := store.Load(context.Background(), 16)
			if err != nil || len(entries) != 1 || string(entries[0].Value) != "A" || s.stores.Load() != 3 {
				t.Fatalf("latest knowledge did not remain visible: %+v, %v", entries, err)
			}
		})
	}
}

func TestSemanticProfileCoalesceOldDequeueCannotRemoveNewTicket(t *testing.T) {
	service := newStage1CountingService(t)
	defer service.Close()
	o := newStage1TestCache(t, service, newStage1FakeStore(), func(opts *SemanticOptions) { opts.CoalesceProfiles = true })
	s := o.semantic
	input := stage1TestInput("tenant-a", "same input")
	s.enqueue(input, []byte("A"), "application/json")
	s.enqueue(input, []byte("B"), "application/json")
	s.enqueue(input, []byte("A"), "application/json")
	old := <-s.queue
	s.forgetPendingProfile(old)
	s.enqueue(input, []byte("A"), "application/json")
	if len(s.queue) != 2 || s.coalescedProfiles.Load() != 1 {
		t.Fatal("old dequeue removed the newest pending ticket")
	}
	s.reset()
	s.enqueue(input, []byte("A"), "application/json")
	previousB, previousA := <-s.queue, <-s.queue
	s.forgetPendingProfile(previousB)
	s.forgetPendingProfile(previousA)
	s.enqueue(input, []byte("A"), "application/json")
	if len(s.queue) != 1 || s.coalescedProfiles.Load() != 1 {
		t.Fatal("pre-Reset dequeue removed or merged post-Reset learning")
	}
}
