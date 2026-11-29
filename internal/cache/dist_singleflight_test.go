package cache

import (
	"errors"
	"testing"
	"time"
)

func TestDistributedFlightRenewsAndHandsOffOnFailedNotice(t *testing.T) {
	addr := testRedisAddr(t)
	opts := DefaultOptions()
	opts.L2Driver, opts.L2Addr = "redis", addr
	opts.Epoch = uint64(time.Now().UnixNano())
	opts.DistributedSingleflight = &DistributedSingleflightOptions{
		LockTTL: 700 * time.Millisecond, WaitTimeout: 6 * time.Second, PollFallback: 3 * time.Second, UsePubSub: true,
	}
	first, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		first.l2.PurgeAll()
		_ = first.distributed.store.Close()
		_ = second.distributed.store.Close()
	})
	key := Key{Namespace: "test-flight", Hash: "handoff"}
	leader, err := first.Join(t.Context(), key, true)
	if err != nil || leader.Status != JoinLeader || leader.Handle.distributed == nil {
		t.Fatalf("initial join = %+v, %v", leader, err)
	}
	defer leader.Handle.Fail(t.Context().Err())
	follower := make(chan JoinResult, 1)
	go func() {
		got, _ := second.Join(t.Context(), key, true)
		follower <- got
	}()
	channel := distributedFlightChannel(key.String())
	client := first.distributed.store.client
	deadline := time.Now().Add(2 * time.Second)
	for {
		n, err := client.PubSubNumSub(t.Context(), channel).Result()
		if err == nil && n[channel] == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no follower subscription: %v, %v", n, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(opts.DistributedSingleflight.LockTTL + 50*time.Millisecond)
	lease := leader.Handle.distributed
	keyInRedis := first.distributed.store.prefix + "lock:" + key.String()
	if token, err := client.Get(t.Context(), keyInRedis).Result(); err != nil || token != lease.token {
		t.Fatalf("flight lock did not survive its original TTL, err=%v", err)
	}
	leader.Handle.Fail(errors.New("fixture leader failed"))
	select {
	case got := <-follower:
		if got.Status != JoinLeader || got.Handle.distributed == nil {
			t.Fatalf("follower did not take ownership: %+v", got)
		}
		defer got.Handle.Fail(errors.New("test completed"))
		if released, err := lease.owner.lock.finish(t.Context(), lease.key, lease.token, channel, "failed"); err != nil || released {
			t.Fatalf("old token released replacement owner: %t, %v", released, err)
		}
		if status := got.Handle.Complete([]byte(`{"choices":[{"message":{"content":"shared"}}]}`), "application/json", false); status != WriteStored {
			t.Fatal(status)
		}
	case <-time.After(time.Second):
		t.Fatal("follower did not take over before the polling interval")
	}
}
