package registry

import (
	"sync"
	"testing"
)

func TestLiveWorkSnapshotLifecycle(t *testing.T) {
	in := testRegistry().Get("e1")
	in.OnRequestStart()
	work := in.BeginPrefillWork(100, 60)
	if got := in.LiveWorkSnapshot(); got != (LiveWorkCounters{Concurrency: 1, TokensInflight: 100, PrefillInflightTokens: 60}) {
		t.Fatalf("prefill: %+v", got)
	}
	work.StartDecode()
	work.Advance(10)
	if got := in.LiveWorkSnapshot(); got != (LiveWorkCounters{Concurrency: 1, TokensInflight: 90, ActiveDecode: 1}) {
		t.Fatalf("decode: %+v", got)
	}
	work.Finish()
	in.OnRequestEndCanceled()
	if got := in.LiveWorkSnapshot(); got != (LiveWorkCounters{}) {
		t.Fatalf("canceled request counters leaked: %+v", got)
	}
}

func TestLiveWorkSnapshotCoherentRead(t *testing.T) {
	in := testRegistry().Get("e1")
	var group sync.WaitGroup
	group.Add(1)
	go func() {
		defer group.Done()
		for n := int64(1); n <= 10000; n++ {
			in.mu.Lock()
			in.signals.Concurrency = n
			in.signals.TokensInflight = n * 100
			in.signals.ActiveDecode = n
			in.publishWorkLocked()
			in.mu.Unlock()
		}
	}()
	for n := 0; n < 10000; n++ {
		got := in.LiveWorkSnapshot()
		if got.TokensInflight != got.Concurrency*100 || got.ActiveDecode != got.Concurrency {
			t.Errorf("mixed generations: %+v", got)
			break
		}
	}
	group.Wait()
}
