package ratelimit

import (
	"testing"
	"time"
)

func TestRejectedTenantDoesNotSpendGlobalQPS(t *testing.T) {
	l := New(Config{Enabled: true, GlobalQPS: 3, DefaultQPS: 1})
	if !l.Acquire("noisy").Allowed {
		t.Fatal("first request rejected")
	}
	l.Release("noisy")
	for i := 0; i < 10; i++ {
		if l.Acquire("noisy").Allowed {
			t.Fatal("tenant exceeded its quota")
		}
	}
	if got := l.Acquire("quiet"); !got.Allowed {
		t.Fatalf("rejected tenant consumed global capacity: %+v", got)
	}
	l.Release("quiet")
}

func TestConcurrencyRejectionDoesNotSpendTenantQPS(t *testing.T) {
	l := New(Config{Enabled: true, DefaultQPS: 2, DefaultBurst: 1})
	if !l.Acquire("tenant").Allowed {
		t.Fatal("first request rejected")
	}
	if got := l.Acquire("tenant"); got.Allowed || got.Dimension != "concurrency" {
		t.Fatalf("expected concurrency rejection, got %+v", got)
	}
	l.Release("tenant")
	if got := l.Acquire("tenant"); !got.Allowed {
		t.Fatalf("rejected request consumed tenant QPS: %+v", got)
	}
	l.Release("tenant")
}

func TestReleaseUnknownTenantDoesNotFreeGlobalCapacity(t *testing.T) {
	l := New(Config{Enabled: true, GlobalBurst: 1})
	if !l.Acquire("owner").Allowed {
		t.Fatal("first request rejected")
	}
	l.Release("unrelated")
	if got := l.Acquire("other"); got.Allowed {
		t.Fatal("unmatched Release bypassed the global concurrency limit")
	}
	l.Release("owner")
	l.Release("owner")
	if got := l.Stats().GlobalInflight; got != 0 {
		t.Fatalf("duplicate release changed global count to %d", got)
	}
	if !l.Acquire("other").Allowed {
		t.Fatal("owner release did not restore global capacity")
	}
	if l.Acquire("third").Allowed {
		t.Fatal("duplicate release created an extra global slot")
	}
	l.Release("other")
}

func TestGlobalOnlyLimitRetainsInflightTenantDuringPurge(t *testing.T) {
	l := New(Config{Enabled: true, GlobalBurst: 2, IdleTTL: time.Second})
	if !l.Acquire("long-running").Allowed {
		t.Fatal("first request rejected")
	}
	shard := l.shardFor("long-running")
	shard.windows["long-running"].lastSeen = time.Now().Add(-2 * time.Second).UnixNano()
	if removed := l.PurgeIdle(); removed != 0 {
		t.Fatalf("purged %d tenants while a global-only request was inflight", removed)
	}
	l.Release("long-running")
	if l.Stats().GlobalInflight != 0 {
		t.Fatal("global capacity leaked after release")
	}
}

func TestGlobalQPSRetryAfterUsesWindowRemainder(t *testing.T) {
	l := New(Config{Enabled: true, GlobalQPS: 1})
	const remaining = 750 * time.Millisecond
	w := &globalQPSWindow{end: time.Now().Add(remaining)}
	w.count.Store(1)
	l.globalWindow.Store(w)
	if result := l.Acquire("tenant"); result.Allowed || result.Dimension != "global_qps" ||
		result.RetryAfter < time.Millisecond || result.RetryAfter > remaining {
		t.Fatalf("expected remaining global window: %+v", result)
	}
	expired := &globalQPSWindow{end: time.Now().Add(-time.Second)}
	if got := expired.throttled(1).RetryAfter; got != time.Millisecond {
		t.Fatalf("expired retry interval = %v", got)
	}
}
