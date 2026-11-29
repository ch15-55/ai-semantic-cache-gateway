package routing

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestDistributedAdmissionAtomicAndRenewed(t *testing.T) {
	addr := os.Getenv("ROUTECACHE_TEST_REDIS")
	if addr == "" {
		t.Skip("set ROUTECACHE_TEST_REDIS to an isolated Redis instance")
	}
	opts := DistributedAdmissionOptions{Addr: addr, KeyPrefix: "rc:test:da:" + rand.Text() + ":",
		TTL: 600 * time.Millisecond, Heartbeat: 100 * time.Millisecond, Timeout: time.Second}
	owners := []*distributedAdmission{newDistributedAdmission(opts), newDistributedAdmission(opts)}
	for _, d := range owners {
		t.Cleanup(func() { d.cancel(); _ = d.client.Close() })
		if err := d.client.Ping(t.Context()).Err(); err != nil {
			t.Fatal(err)
		}
	}
	leases := make(chan *distributedAdmissionLease, 48)
	var group sync.WaitGroup
	for i := range cap(leases) {
		group.Go(func() {
			if l, ok := owners[i%2].acquire("m", "origin", 8); ok {
				leases <- l
			}
		})
	}
	group.Wait()
	close(leases)
	if got := len(leases); got != 8 {
		t.Fatalf("two clients shared %d slots, want 8", got)
	}
	active := make([]*distributedAdmissionLease, 0, 8)
	for l := range leases {
		active = append(active, l)
		t.Cleanup(l.release)
	}
	time.Sleep(opts.TTL + 50*time.Millisecond)
	if l, ok := owners[0].acquire("m", "origin", 8); ok {
		l.release()
		t.Fatal("live leases must survive the initial TTL")
	}
	released := active[0]
	released.release()
	released.release()
	n, err := renewAdmission.Run(t.Context(), owners[1].client, []string{released.key}, opts.TTL.Milliseconds(), released.member).Int64()
	if err != nil || n != 0 {
		t.Fatalf("renew released lease returned %d, %v", n, err)
	}
	// Put a deterministic expired member beside live work. Acquisition must
	// reclaim it before testing the cap, even when ZCARD starts at capacity.
	if err := owners[0].client.ZAdd(t.Context(), released.key, redis.Z{Score: 1, Member: "dead:lease"}).Err(); err != nil {
		t.Fatal(err)
	}
	l, ok := owners[1].acquire("m", "origin", 8)
	if !ok || l == nil {
		t.Fatal("expired lease permanently stranded capacity")
	}
	l.release()
}

func TestDistributedAdmissionFallbackAndStrictRejection(t *testing.T) {
	opts := DistributedAdmissionOptions{Addr: "127.0.0.1:0", KeyPrefix: "test:", TTL: time.Second,
		Heartbeat: 100 * time.Millisecond, Timeout: 25 * time.Millisecond}
	for _, failOpen := range []bool{false, true} {
		opts.FailOpen = failOpen
		d := newDistributedAdmission(opts)
		l, admitted := d.acquire("m", "node", 8)
		d.cancel()
		_ = d.client.Close()
		if l != nil || admitted != failOpen {
			t.Fatalf("fail_open=%t: admitted=%t lease=%v", failOpen, admitted, l)
		}
	}
}

func TestDistributedAdmissionLeaseLossCancelsUpstreamContext(t *testing.T) {
	leaseCtx, cancel := context.WithCancelCause(t.Context())
	defer cancel(context.Canceled)
	l := &Lease{distributed: &distributedAdmissionLease{ctx: leaseCtx}}
	upstream := l.WorkContext(t.Context())
	cancel(errAdmissionLeaseLost)
	select {
	case <-upstream.Done():
		if !errors.Is(context.Cause(upstream), errAdmissionLeaseLost) {
			t.Fatal(context.Cause(upstream))
		}
	case <-time.After(time.Second):
		t.Fatal("upstream still active after lease loss")
	}
}
