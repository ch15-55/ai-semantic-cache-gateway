package cache

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"
)

func TestLiveFanoutLateJoinGetsCompletePrefixAndTail(t *testing.T) {
	f := newLiveFanout(FanoutOptions{MaxJournalBytes: 1024, MaxSubscribers: 4, MaxSubscriberQueueBytes: 1024, MaxTotalQueueBytes: 4096})
	leader, err := f.subscribe()
	if err != nil {
		t.Fatal(err)
	}
	if !f.publish([]byte("data: first\n\n")) {
		t.Fatal("publish first failed")
	}
	waiter, err := f.subscribe()
	if err != nil {
		t.Fatal(err)
	}
	if !f.publish([]byte("data: second\n\n")) {
		t.Fatal("publish second failed")
	}
	f.finish(nil)
	for name, sub := range map[string]*LiveSubscription{"leader": leader, "late waiter": waiter} {
		for _, want := range []string{"data: first\n\n", "data: second\n\n"} {
			got, ok, err := sub.Next(context.Background())
			if err != nil || !ok || string(got) != want {
				t.Fatalf("%s frame=%q ok=%v err=%v; want %q", name, got, ok, err, want)
			}
		}
		if _, ok, err := sub.Next(context.Background()); err != nil || ok {
			t.Fatalf("%s terminal ok=%v err=%v", name, ok, err)
		}
		sub.Close()
	}
}

func TestLiveFanoutSlowSubscriberIsolatedAndBounded(t *testing.T) {
	f := newLiveFanout(FanoutOptions{MaxJournalBytes: 3, MaxSubscribers: 3, MaxSubscriberQueueBytes: 3, MaxTotalQueueBytes: 64})
	fast, _ := f.subscribe()
	slow, _ := f.subscribe()
	if !f.publish([]byte("a\n\n")) {
		t.Fatal("prefix publish failed")
	}
	got, ok, err := fast.Next(context.Background())
	if err != nil || !ok || string(got) != "a\n\n" {
		t.Fatalf("fast prefix: %q %v %v", got, ok, err)
	}
	if !f.publish([]byte("b\n\n")) {
		t.Fatal("first tail publish failed")
	}
	got, ok, err = fast.Next(context.Background())
	if err != nil || !ok || string(got) != "b\n\n" {
		t.Fatalf("fast tail: %q %v %v", got, ok, err)
	}
	if !f.publish([]byte("c\n\n")) {
		t.Fatal("second tail publish failed")
	}
	got, ok, err = fast.Next(context.Background())
	if err != nil || !ok || string(got) != "c\n\n" {
		t.Fatalf("fast next tail: %q %v %v", got, ok, err)
	}
	if f.queueBytes > f.maxQueue {
		t.Fatalf("global pending bytes=%d exceeds %d", f.queueBytes, f.maxQueue)
	}
	got, ok, err = slow.Next(context.Background())
	if err != nil || !ok || string(got) != "a\n\n" {
		t.Fatalf("slow prefix=%q ok=%v err=%v", got, ok, err)
	}
	if _, _, err := slow.Next(context.Background()); !errors.Is(err, ErrFanoutLimit) {
		t.Fatalf("slow subscriber should be detached at its own limit, got %v", err)
	}
	fast.Close()
	slow.Close()
	f.finish(nil)
}

func TestJoinLiveUsesOneGenerationAndCommitRecheck(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	in := baseKeyInput()
	in.TenantID = "tenant-live-test-701"
	seed := int64(701)
	in.Parameters.Seed = &seed
	key, err := BuildKey(in)
	if err != nil {
		t.Fatal(err)
	}
	opts := FanoutOptions{MaxJournalBytes: 1024, MaxSubscribers: 4, MaxSubscriberQueueBytes: 1024, MaxTotalQueueBytes: 4096}
	leader, err := o.JoinLive(context.Background(), key, true, opts)
	if err != nil || leader.Status != JoinLeader || leader.Subscription == nil {
		t.Fatalf("leader=%+v err=%v", leader, err)
	}
	waiter, err := o.JoinLive(context.Background(), key, true, opts)
	if err != nil || waiter.Status != JoinWaiter || waiter.Subscription == nil {
		t.Fatalf("waiter=%+v err=%v", waiter, err)
	}
	if !leader.Handle.PublishSSE([]byte("data: one\n\n")) {
		t.Fatal("publish failed")
	}
	frame, ok, err := waiter.Subscription.Next(context.Background())
	if err != nil || !ok || string(frame) != "data: one\n\n" {
		t.Fatalf("waiter frame=%q ok=%v err=%v", frame, ok, err)
	}
	leader.Handle.Complete([]byte(`{"ok":true}`), "application/json", false)
	if _, ok, err := waiter.Subscription.Next(context.Background()); err != nil || ok {
		t.Fatalf("completion ok=%v err=%v", ok, err)
	}
	postCommit, err := o.Join(context.Background(), key, true)
	if err != nil || postCommit.Status != JoinStoredHit {
		t.Fatalf("post-commit join=%+v err=%v", postCommit, err)
	}
	leader.Subscription.Close()
	waiter.Subscription.Close()
}

func TestConcurrentJoinDuringCommitNeverCreatesSecondLeader(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	in := baseKeyInput()
	in.TenantID = "tenant-live-test-702"
	seed := int64(702)
	in.Parameters.Seed = &seed
	key, _ := BuildKey(in)
	leader, err := o.Join(context.Background(), key, true)
	if err != nil || leader.Status != JoinLeader {
		t.Fatalf("leader=%+v err=%v", leader, err)
	}
	start := make(chan struct{})
	result := make(chan JoinResult, 1)
	go func() { <-start; joined, _ := o.Join(context.Background(), key, true); result <- joined }()
	close(start)
	leader.Handle.Complete([]byte(`{"ok":true}`), "application/json", false)
	joined := <-result
	if joined.Status == JoinLeader {
		t.Fatal("concurrent join created a second backend generation")
	}
	if joined.Status != JoinWaiter && joined.Status != JoinStoredHit {
		t.Fatalf("unexpected join status %v", joined.Status)
	}
}

func TestLiveFlightContextCancellationAndIncompleteNeverCaches(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	key, _ := BuildKey(baseKeyInput())
	opts := FanoutOptions{MaxJournalBytes: 1024, MaxSubscribers: 2, MaxSubscriberQueueBytes: 1024, MaxTotalQueueBytes: 2048}
	leader, err := o.JoinLive(context.Background(), key, true, opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx := leader.Handle.Context()
	leader.Handle.PublishSSE([]byte("data: partial\n\n"))
	leader.Handle.Fail(errors.New("upstream incomplete"))
	if _, ok, err := leader.Subscription.Next(context.Background()); err != nil || !ok {
		t.Fatalf("partial frame ok=%v err=%v", ok, err)
	}
	if _, _, err := leader.Subscription.Next(context.Background()); err == nil {
		t.Fatal("incomplete flight should report terminal error")
	}
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("flight context was not canceled on failure")
	}
	leader.Subscription.Close()
	lookup, err := o.Lookup(baseKeyInput(), CheckInput{Temperature: &zeroTemp})
	if err != nil {
		t.Fatal(err)
	}
	if lookup.Hit {
		t.Fatal("incomplete response was cached")
	}
}

func TestCompleteUncacheableFinishesLiveSubscribersWithoutStoring(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	in := baseKeyInput()
	in.TenantID = "tenant-live-test-703"
	seed := int64(703)
	in.Parameters.Seed = &seed
	key, _ := BuildKey(in)
	opts := FanoutOptions{MaxJournalBytes: 1024, MaxSubscribers: 2, MaxSubscriberQueueBytes: 1024, MaxTotalQueueBytes: 2048}
	leader, err := o.JoinLive(context.Background(), key, true, opts)
	if err != nil {
		t.Fatal(err)
	}
	waiter, err := o.JoinLive(context.Background(), key, true, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !leader.Handle.PublishSSE([]byte("data: complete upstream frame\n\n")) {
		t.Fatal("publish failed")
	}
	leader.Handle.CompleteUncacheable(errors.New("collector overflow"))
	for _, sub := range []*LiveSubscription{leader.Subscription, waiter.Subscription} {
		frame, ok, err := sub.Next(context.Background())
		if err != nil || !ok || string(frame) != "data: complete upstream frame\n\n" {
			t.Fatalf("frame=%q ok=%v err=%v", frame, ok, err)
		}
		if _, ok, err := sub.Next(context.Background()); err != nil || ok {
			t.Fatalf("complete stream terminal ok=%v err=%v", ok, err)
		}
		sub.Close()
	}
	lookup, err := o.Lookup(in, CheckInput{Temperature: &zeroTemp})
	if err != nil || lookup.Hit {
		t.Fatalf("uncacheable complete stream lookup=%+v err=%v", lookup, err)
	}
}

func TestLiveFlightLastSubscriberCancelAndShutdown(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	key, _ := BuildKey(baseKeyInput())
	opts := FanoutOptions{MaxJournalBytes: 100, MaxSubscribers: 2, MaxSubscriberQueueBytes: 100, MaxTotalQueueBytes: 200}
	joined, _ := o.JoinLive(context.Background(), key, true, opts)
	ctx := joined.Handle.Context()
	joined.Subscription.Close()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("last subscriber did not cancel generation")
	}
	joined.Handle.Fail(context.Canceled)

	in := baseKeyInput()
	seed := int64(2)
	in.Parameters.Seed = &seed
	key, _ = BuildKey(in)
	joined, _ = o.JoinLive(context.Background(), key, true, opts)
	ctx = joined.Handle.Context()
	o.CancelFlights()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("shutdown did not cancel live flight")
	}
	joined.Handle.Fail(context.Canceled)
	joined.Subscription.Close()
}

func TestLeaderDisconnectDoesNotCancelWaiterGeneration(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	key, _ := BuildKey(baseKeyInput())
	opts := FanoutOptions{MaxJournalBytes: 1024, MaxSubscribers: 4, MaxSubscriberQueueBytes: 1024, MaxTotalQueueBytes: 2048}
	leader, _ := o.JoinLive(context.Background(), key, true, opts)
	waiter, _ := o.JoinLive(context.Background(), key, true, opts)
	ctx := leader.Handle.Context()
	leader.Subscription.Close()
	select {
	case <-ctx.Done():
		t.Fatal("leader disconnect canceled a generation still used by waiter")
	default:
	}
	if !leader.Handle.PublishSSE([]byte("data: after-leader-disconnect\n\n")) {
		t.Fatal("generation stopped after leader disconnect")
	}
	got, ok, err := waiter.Subscription.Next(context.Background())
	if err != nil || !ok || string(got) != "data: after-leader-disconnect\n\n" {
		t.Fatalf("waiter got=%q ok=%v err=%v", got, ok, err)
	}
	waiter.Subscription.Close()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("last waiter disconnect did not cancel producer")
	}
	leader.Handle.Fail(context.Canceled)
}

func TestLiveFanoutActiveFlightAndGlobalMemoryLimits(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	opts := FanoutOptions{MaxJournalBytes: 8, MaxSubscribers: 2, MaxSubscriberQueueBytes: 8, MaxTotalQueueBytes: 8, MaxActiveFlights: 1}
	key1, _ := BuildKey(baseKeyInput())
	first, _ := o.JoinLive(context.Background(), key1, true, opts)
	keyInput := baseKeyInput()
	keyInput.NormalizedMessages = append(keyInput.NormalizedMessages, []byte("-different")...)
	key2, _ := BuildKey(keyInput)
	second, _ := o.JoinLive(context.Background(), key2, true, opts)
	if first.Subscription == nil || second.Status != JoinLeader || second.Subscription != nil {
		t.Fatalf("active flight cap result: first=%+v second=%+v", first, second)
	}
	first.Handle.PublishSSE([]byte("12345678"))
	if first.Handle.PublishSSE([]byte("x")) {
		t.Fatal("global live buffer should reject an event exceeding its frozen budget")
	}
	first.Handle.Fail(ErrFanoutLimit)
	second.Handle.Fail(errors.New("cleanup"))
	first.Subscription.Close()
}

func TestLiveSubscriberLimitFallsBackToCompleteReplayAndIsObservable(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	in := baseKeyInput()
	in.TenantID = "tenant-live-test-704"
	seed := int64(704)
	in.Parameters.Seed = &seed
	key, _ := BuildKey(in)
	opts := FanoutOptions{MaxJournalBytes: 1024, MaxSubscribers: 2, MaxSubscriberQueueBytes: 1024, MaxTotalQueueBytes: 2048}
	leader, err := o.JoinLive(context.Background(), key, true, opts)
	if err != nil || leader.DeliveryMode != "live_fanout" {
		t.Fatalf("leader=%+v err=%v", leader, err)
	}
	waiter, err := o.JoinLive(context.Background(), key, true, opts)
	if err != nil || waiter.DeliveryMode != "live_fanout" {
		t.Fatalf("waiter=%+v err=%v", waiter, err)
	}
	result := make(chan JoinResult, 1)
	go func() {
		joined, _ := o.JoinLive(context.Background(), key, true, opts)
		result <- joined
	}()
	deadline := time.Now().Add(time.Second)
	for {
		o.flight.mu.Lock()
		waiters := o.flight.calls[key.String()].waiters
		o.flight.mu.Unlock()
		if waiters == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("bounded subscriber did not enter complete-replay fallback")
		}
		runtime.Gosched()
	}
	leader.Handle.Complete([]byte(`{"ok":true}`), "application/json", false)
	joined := <-result
	if joined.Status != JoinWaiter || joined.DeliveryMode != "fanout_bypassed" || joined.Entry == nil {
		t.Fatalf("resource-limit fallback=%+v", joined)
	}
	leader.Subscription.Close()
	waiter.Subscription.Close()
}
