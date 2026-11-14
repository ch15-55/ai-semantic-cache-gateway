package cache

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"
)

func replayFixture(t *testing.T, enabled bool) (*Orchestrator, KeyInput, Key, answerGuardCounterexample) {
	t.Helper()
	o := newTestOrchestrator(t, DefaultPolicy())
	o.semantic = &semanticCache{opts: SemanticOptions{KnowledgeRevision: "kb-r1", ContextWindowTokens: 128,
		AnswerGuard: SemanticAnswerGuardOptions{Enabled: enabled, MaxAnswerBytes: 4096}}}
	sample := answerGuardOriginal(t)
	in := baseKeyInput()
	zero := 0.0
	in.Parameters.Temperature = &zero
	in.NormalizedMessages = semanticTestInput(in.TenantID, sample.SourceQuestion).NormalizedMessages
	key, err := BuildKey(in)
	if err != nil {
		t.Fatal(err)
	}
	o.ActivateModelVersion(in.Model, in.ModelRevision)
	return o, in, key, sample
}

func replayEntry(answer string) *Entry {
	// Deliberately no new metadata: this is the historical persistent format.
	// StoredAt already belongs to that format and is needed for the store TTL.
	return &Entry{Value: reuseShadowAnswer(answer), ContentType: "application/json", StoredAt: time.Now()}
}

func putReplayEntry(t *testing.T, store Store, key Key, entry *Entry) {
	t.Helper()
	if err := store.Set(key.String(), entry); err != nil {
		t.Fatal(err)
	}
	got, ok := store.Get(key.String())
	if !ok || got == nil || string(got.Value) != string(entry.Value) || got.Expired(time.Now()) {
		t.Fatal("historical fixture was not readable before replay policy")
	}
}

func TestCompleteReplayHistoricalEntries(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		for _, layer := range []string{"L1", "L2"} {
			for _, valid := range []bool{false, true} {
				t.Run(testBool(enabled)+"/"+layer+"/"+testBool(valid), func(t *testing.T) {
					o, in, key, sample := replayFixture(t, enabled)
					answer := sample.BadAnswer
					if valid {
						answer = sample.GoldAnswer
					}
					store := o.l1
					if layer == "L2" {
						store = o.l2
					}
					putReplayEntry(t, store, key, replayEntry(answer))
					rejectedBefore := o.semantic.answerGuard.replayRejected.Load()
					joined, err := o.Join(context.Background(), key, true, in)
					if err != nil {
						t.Fatal(err)
					}
					if enabled && !valid {
						if joined.Status != JoinLeader || joined.Entry != nil || o.hits.Load() != 0 {
							t.Fatalf("invalid history replayed: %+v", joined)
						}
						if o.semantic.answerGuard.replayRejected.Load() <= rejectedBefore {
							t.Fatal("bad historical answer did not reach the replay guard")
						}
						joined.Handle.Complete(reuseShadowAnswer(sample.GoldAnswer), "application/json", false)
						joined, err = o.Join(context.Background(), key, true, in)
						// A rejected legacy L1 must not hide the new valid L2 result.
					}
					if err != nil || joined.Status != JoinStoredHit || joined.Entry == nil {
						t.Fatalf("compatible complete answer lost: %+v %v", joined, err)
					}
				})
			}
		}
	}
}

func testBool(value bool) string {
	if value {
		return "true"
	}
	return "false"
}

func TestCompleteReplayRequiresBoundInput(t *testing.T) {
	o, in, key, sample := replayFixture(t, true)
	putReplayEntry(t, o.l2, key, replayEntry(sample.GoldAnswer))
	other := in
	other.TenantID = "other-tenant"
	for _, inputs := range [][]KeyInput{nil, {other}, {in, in}} {
		joined, err := o.Join(context.Background(), key, true, inputs...)
		if err != nil || joined.Status != JoinNotApplicable || joined.Entry != nil {
			t.Fatalf("unbound request replayed: %+v %v", joined, err)
		}
	}
	o.semantic.opts.AnswerGuard.Enabled = false
	joined, err := o.Join(context.Background(), key, true)
	if err != nil || joined.Status != JoinStoredHit {
		t.Fatalf("disabled key-only compatibility lost: %+v %v", joined, err)
	}
}

type replayLock struct {
	acquire func() bool
}

func (l replayLock) Acquire(context.Context, string, string) (bool, error) { return l.acquire(), nil }
func (l replayLock) Release(context.Context, string, string) error         { return nil }

// Embedding the Store interface deliberately hides rawGetter for one arm.
type replayReadStore struct {
	Store
	read func(string) (*Entry, bool)
}

func (s replayReadStore) Get(key string) (*Entry, bool) { return s.read(key) }

type replayQuietStore struct{ replayReadStore }

func (s replayQuietStore) getQuiet(key string) (*Entry, bool) { return s.read(key) }

type replayPromotionStore struct {
	Store
	promote func()
}

func (s replayPromotionStore) Set(key string, entry *Entry) error {
	s.promote()
	return s.Store.Set(key, entry)
}

func TestCompleteReplayRemoteAndLockRecheck(t *testing.T) {
	for _, acquired := range []bool{false, true} {
		for _, raw := range []bool{false, true} {
			for _, policy := range []string{"valid", "invalid", "revision_changed"} {
				t.Run(testBool(acquired)+"/raw="+testBool(raw)+"/"+policy, func(t *testing.T) {
					o, in, key, sample := replayFixture(t, true)
					var available bool
					backing := o.l2
					read := replayReadStore{Store: backing, read: func(string) (*Entry, bool) {
						if !available {
							return nil, false
						}
						if policy == "revision_changed" {
							o.ActivateModelVersion(in.Model, "new-revision")
						}
						answer := sample.GoldAnswer
						if policy == "invalid" {
							answer = sample.BadAnswer
						}
						return replayEntry(answer), true
					}}
					o.l2 = read
					if raw {
						o.l2 = replayQuietStore{read}
					}
					o.crossReplica = true
					o.lock = replayLock{acquire: func() bool { available = true; return acquired }}
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					joined, err := o.Join(ctx, key, true, in)
					if err != nil || ctx.Err() != nil {
						t.Fatalf("rejected entry blocked fallback: %+v %v %v", joined, err, ctx.Err())
					}
					if policy == "valid" {
						want := JoinWaiter
						if acquired {
							want = JoinStoredHit
						}
						if joined.Status != want || joined.Entry == nil || o.hits.Load() != 1 {
							t.Fatalf("valid remote backfill lost: %+v", joined)
						}
					} else {
						want := JoinLeader
						if policy == "revision_changed" {
							want = JoinNotApplicable
						}
						if joined.Status != want || joined.Entry != nil || o.hits.Load() != 0 || o.crossReplicaMerged.Load() != 0 {
							t.Fatalf("rejected remote counted/replayed: %+v", joined)
						}
						if joined.Handle != nil {
							joined.Handle.Fail(errors.New("development fallback complete"))
						}
					}
					if o.crossReplicaTimeouts.Load() != 0 {
						t.Fatal("policy rejection was counted as a remote timeout")
					}
				})
			}
		}
	}
}

func TestCompleteReplayWaiterVersionTiming(t *testing.T) {
	for _, timing := range []string{"current", "before_join", "during_wait", "after_complete"} {
		for _, valid := range []bool{false, true} {
			t.Run(timing+"/"+testBool(valid), func(t *testing.T) {
				o, in, key, sample := replayFixture(t, true)
				lead, err := o.Join(context.Background(), key, true, in)
				if err != nil || lead.Handle == nil {
					t.Fatalf("leader: %+v %v", lead, err)
				}
				o.flight.mu.Lock()
				c := o.flight.calls[key.String()]
				o.flight.mu.Unlock()
				sem := SemanticInputFromKeyInput(in)
				answer := sample.GoldAnswer
				if !valid {
					answer = sample.BadAnswer
				}
				if timing == "before_join" {
					o.ActivateModelVersion(in.Model, "new-revision")
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				result := make(chan JoinResult, 1)
				if timing != "after_complete" {
					go func() { joined, _ := o.Join(ctx, key, true, in); result <- joined }()
					if timing != "before_join" {
						for {
							o.flight.mu.Lock()
							waiting := c.waiters > 0
							o.flight.mu.Unlock()
							if waiting {
								break
							}
							if ctx.Err() != nil {
								t.Fatal("waiter did not attach")
							}
							runtime.Gosched()
						}
					}
				}
				if timing == "during_wait" {
					o.ActivateModelVersion(in.Model, "new-revision")
				}
				lead.Handle.Complete(reuseShadowAnswer(answer), "application/json", false)
				if timing == "after_complete" {
					o.ActivateModelVersion(in.Model, "new-revision")
					// A follower already holding this completed call may wake later.
					result <- o.followComplete(ctx, key, &sem, c, "complete_replay")
				}
				joined := <-result
				if timing == "current" && valid {
					if joined.Status != JoinWaiter || joined.Entry == nil || o.singleflightOK.Load() != 1 {
						t.Fatalf("valid completed call lost: %+v", joined)
					}
				} else if joined.Status != JoinNotApplicable || joined.Entry != nil || o.singleflightOK.Load() != 0 || o.hits.Load() != 0 {
					t.Fatalf("invalid/stale completed call replayed: %+v", joined)
				}
			})
		}
	}
}

func TestCompleteReplayLiveBoundary(t *testing.T) {
	o, in, key, sample := replayFixture(t, true)
	opts := FanoutOptions{MaxJournalBytes: 4096, MaxSubscribers: 4, MaxTotalQueueBytes: 8192}
	lead, err := o.JoinLive(context.Background(), key, true, opts, in)
	if err != nil || lead.Subscription == nil || lead.Handle == nil {
		t.Fatalf("live leader: %+v %v", lead, err)
	}
	defer lead.Subscription.Close()
	o.flight.mu.Lock()
	c := o.flight.calls[key.String()]
	o.flight.mu.Unlock()
	live, err := o.JoinLive(context.Background(), key, true, opts, in)
	if err != nil || live.Subscription == nil || live.DeliveryMode != "live_fanout" || live.Entry != nil {
		t.Fatalf("ongoing production was treated as complete replay: %+v %v", live, err)
	}
	defer live.Subscription.Close()
	frame := []byte("data: live-production\n\n")
	if !lead.Handle.PublishSSE(frame) {
		t.Fatal("live publish failed")
	}
	lead.Handle.Complete(reuseShadowAnswer(sample.BadAnswer), "application/json", false)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	got, ok, err := live.Subscription.Next(ctx)
	if err != nil || !ok || string(got) != string(frame) {
		t.Fatalf("existing live delivery changed: %q %v %v", got, ok, err)
	}
	sem := SemanticInputFromKeyInput(in)
	hits := o.hits.Load()
	late := o.followCall(ctx, key, &sem, c, &opts)
	if late.Status != JoinNotApplicable || late.Entry != nil || late.Subscription != nil || late.DeliveryMode != "fanout_bypassed" || o.hits.Load() != hits {
		t.Fatalf("terminal journal bypassed completed-answer policy: %+v", late)
	}
}

func TestCompleteReplayReadRevisionFence(t *testing.T) {
	for _, path := range []string{"lookup", "exact_backfill", "join_stored", "prior_exact_hit", "lookup_promotion", "exact_backfill_promotion", "join_stored_promotion"} {
		t.Run(path, func(t *testing.T) {
			o, in, key, sample := replayFixture(t, true)
			sem := SemanticInputFromKeyInput(in)
			entry := replayEntry(sample.GoldAnswer)
			read := replayReadStore{Store: o.l2, read: func(string) (*Entry, bool) {
				if !strings.HasSuffix(path, "_promotion") {
					o.ActivateModelVersion(in.Model, "new-revision")
				}
				return entry, true
			}}
			o.l2 = read
			if strings.HasSuffix(path, "_promotion") {
				o.admission = nil
				o.l1 = replayPromotionStore{Store: o.l1, promote: func() { o.ActivateModelVersion(in.Model, "new-revision") }}
			}
			switch strings.TrimSuffix(path, "_promotion") {
			case "lookup":
				if got, err := o.Lookup(in, CheckInput{Temperature: in.Parameters.Temperature}); err != nil || got.Hit {
					t.Fatalf("revision changed during Lookup: %+v %v", got, err)
				}
			case "exact_backfill":
				if got, _ := o.exactGate(sem, LookupResult{Key: key}); got.Hit {
					t.Fatalf("revision changed during exact backfill: %+v", got)
				}
			case "join_stored":
				if got, err := o.Join(context.Background(), key, true, in); err != nil || got.Status != JoinNotApplicable || got.Entry != nil {
					t.Fatalf("revision changed during Join storage read: %+v %v", got, err)
				}
			case "prior_exact_hit":
				o.ActivateModelVersion(in.Model, "new-revision")
				if got, _ := o.exactGate(sem, LookupResult{Key: key, Hit: true, Entry: entry}); got.Hit {
					t.Fatalf("old prior hit bypassed version fence: %+v", got)
				}
			}
			if o.hits.Load() != 0 {
				t.Fatal("stale read counted as a hit")
			}
		})
	}
}

func TestCompleteReplayComputeBackfill(t *testing.T) {
	o, in, _, sample := replayFixture(t, true)
	reads := 0
	o.l2 = replayReadStore{Store: o.l2, read: func(string) (*Entry, bool) {
		reads++
		if reads == 1 {
			return nil, false
		}
		return replayEntry(sample.GoldAnswer), true
	}}
	called := false
	got, shared, err := o.GetOrCompute(context.Background(), in, CheckInput{Temperature: in.Parameters.Temperature}, func(context.Context) ([]byte, string, error) {
		called = true
		return nil, "", errors.New("backfilled answer should avoid origin")
	})
	if err != nil || called || shared || !got.Hit || got.Entry == nil || got.Layer != "L2" {
		t.Fatalf("stored hit entered leader compute: %+v shared=%v called=%v err=%v", got, shared, called, err)
	}
}

func TestCompleteReplayExpiredFixtureControl(t *testing.T) {
	for _, layer := range []string{"L1", "L2"} {
		t.Run(layer, func(t *testing.T) {
			o, in, key, sample := replayFixture(t, true)
			store := o.l1
			if layer == "L2" {
				store = o.l2
			}
			entry := replayEntry(sample.GoldAnswer)
			// Reproduce v12-01's zero-time fixture separately from valid history.
			entry.StoredAt = time.Time{}
			if err := store.Set(key.String(), entry); err != nil {
				t.Fatal(err)
			}
			if entry.ExpiresAt.IsZero() || !entry.ExpiresAt.Before(time.Now()) {
				t.Fatal("store did not derive an expired deadline from zero StoredAt")
			}
			if got, ok := store.Get(key.String()); ok || got != nil {
				t.Fatal("expired control was readable")
			}
			joined, err := o.Join(context.Background(), key, true, in)
			if err != nil || joined.Status != JoinLeader || joined.Entry != nil || o.hits.Load() != 0 || o.semantic.answerGuard.replayRejected.Load() != 0 {
				t.Fatalf("expired control was confused with guard rejection: %+v %v", joined, err)
			}
			joined.Handle.Fail(errors.New("expired control complete"))
		})
	}
}
