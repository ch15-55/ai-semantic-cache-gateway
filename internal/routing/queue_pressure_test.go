package routing

import (
	"fmt"
	"testing"
	"time"

	"maas-smart-gateway/internal/registry"
)

func TestWeightedInputAgingPreservesShortCredits(t *testing.T) {
	q := &Queue{cfg: QueueConfig{InputWeights: [3]int{5, 3, 2}, AgingMS: 800}}
	now := time.Now()
	for range 8 {
		q.short = append(q.short, &queueWaiter{lane: LaneShort, inputTier: 1, enqueuedAt: now.Add(-2 * time.Second)})
	}
	for range 5 {
		q.short = append(q.short, &queueWaiter{lane: LaneShort, inputTier: 0, enqueuedAt: now})
	}
	want := []int{1, 0, 0, 0, 0, 1, 1, 1}
	for i, tier := range want {
		if w := q.popWeighted(false, ""); w == nil || w.inputTier != tier {
			t.Fatalf("grant %d: want original tier %d, got %+v", i, tier, w)
		}
	}
	if q.agedGrants != 1 {
		t.Fatalf("expected one aging grant, got %d", q.agedGrants)
	}
}

func TestWeightedCostProtectsUpstreamQueueHeadroom(t *testing.T) {
	for _, test := range []struct {
		name                           string
		running, waiting, clearRunning int64
	}{
		{"backend queue already nonempty", 110, 1, 119},
		{"backend without a queue at the knee still beats an existing queue", 110, 1, 125},
		{"at the observed queue knee", 125, 0, 119},
	} {
		t.Run(test.name, func(t *testing.T) {
			reg := buildRegistry(t, 32768, "warm", "clear")
			warm := reg.Get("warm")
			warm.UpdateMetrics(registry.BackendMetrics{
				Running: registry.Some(test.running), Waiting: registry.Some(test.waiting),
			})
			clear := reg.Get("clear")
			for range test.clearRunning {
				clear.OnRequestStart()
			}
			cfg := DefaultConfig()
			cfg.MaxConcurrencyPerInstance = 132
			cfg.AffinityQueueSoftLimit = 125
			cfg.Weights.PrefixAffinity = 6
			cfg.TieEpsilon = 100 // Test that a wide tie threshold cannot undo queue priority.
			s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 100})
			if err != nil {
				t.Fatal(err)
			}
			s.SetAffinityProvider(&fakeAffinity{weights: map[string]float64{"warm": 1}})
			pick, decision, lease, err := s.Pick("m1", []byte("{}"))
			if err != nil {
				t.Fatal(err)
			}
			lease.Cancel()
			if pick.ID != "clear" || len(decision.Candidates) != 2 ||
				decision.Candidates[1].BackendQueueRank == 0 || decision.Candidates[1].AffinityGate != 0 {
				t.Fatalf("queue priority or affinity suppression failed: picked=%s candidates=%+v", pick.ID, decision.Candidates)
			}
			for range cfg.MaxConcurrencyPerInstance - test.clearRunning {
				clear.OnRequestStart()
			}
			pick, _, lease, err = s.Pick("m1", []byte("{}"))
			if err != nil || pick.ID != "warm" {
				t.Fatalf("the pressure preference should leave usable capacity: picked=%s err=%v", pick.ID, err)
			}
			lease.Cancel()
		})
	}
}

func TestWeightedReleaseDoesNotPromoteLargerOriginalTierOverShortHead(t *testing.T) {
	now := time.Now()
	q := &Queue{cfg: QueueConfig{InputWeights: [3]int{5, 3, 2}, AgingMS: 800, ReleaseAffinityScan: 8}}
	head := &queueWaiter{lane: LaneShort, inputTier: 0, enqueuedAt: now.Add(-2 * time.Second)}
	aged := &queueWaiter{lane: LaneShort, inputTier: 1, enqueuedAt: now.Add(-time.Second),
		releaseAffinity: func(string) float64 { return 1 }}
	q.short = []*queueWaiter{head, aged}
	if picked := q.popWeighted(false, "warm"); picked != head || head.affinityBypasses != 0 {
		t.Fatal("aged higher original tier bypassed the short head")
	}
	if picked := q.popWeighted(false, "warm"); picked != aged || q.agedGrants != 1 {
		t.Fatal("the waiting request lost its aging grant")
	}
}

type blockQueueAffinity struct {
	*fakeAffinity
	key string
}

func (p blockQueueAffinity) PrefixKey([]byte) string { return p.key }

func (p blockQueueAffinity) PrepareAffinity(model string, body []byte) func(string, float64) float64 {
	return func(id string, _ float64) float64 {
		return p.Affinity(model, id, body)
	}
}

type coldPrefixTestAffinity struct{ blockQueueAffinity }

func (coldPrefixTestAffinity) PrefixKey(body []byte) string { return string(body) }

func TestColdPrefixHomesBalanceAndRemainSticky(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b", "c", "d")
	for _, id := range []string{"a", "c", "d"} {
		reg.Get(id).OnRequestStart()
	}
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 140
	cfg.AffinityQueueSoftLimit = 125
	cfg.AffinityQueueSpill = AffinityQueueSpill{MinReusedTokens: 192, MaxInflight: 134, MaxWaiting: 7}
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 1200})
	if err != nil {
		t.Fatal(err)
	}
	s.SetAffinityProvider(coldPrefixTestAffinity{blockQueueAffinity{fakeAffinity: &fakeAffinity{}}})

	counts := make(map[string]int)
	for i := range 48 {
		body := fmt.Appendf(nil, "group-%x", uint64(i)*0x9e3779b97f4a7c15)
		pick, _, lease, err := s.Pick("m1", body)
		if err != nil {
			t.Fatal(err)
		}
		lease.Cancel()
		if i == 0 && pick.ID != "b" {
			t.Fatalf("first prefix should use the least-loaded instance, got %q", pick.ID)
		}
		counts[pick.ID]++
	}
	for _, node := range reg.Instances("m1") {
		if counts[node.ID] != 12 {
			t.Fatalf("48 cold homes should be evenly split: %v", counts)
		}
	}

	type result struct {
		id    string
		lease *Lease
		err   error
	}
	const waveSize = 32
	start := make(chan struct{})
	results := make(chan result, waveSize)
	body := []byte("new-group-for-the-concurrent-wave")
	for range waveSize {
		go func() {
			<-start
			pick, _, lease, err := s.Pick("m1", body)
			results <- result{pick.ID, lease, err}
		}()
	}
	close(start)
	first := <-results
	if first.lease != nil {
		defer first.lease.Cancel()
	}
	for range waveSize - 1 {
		got := <-results
		if got.lease != nil {
			defer got.lease.Cancel()
		}
		if got.err != nil || got.id != first.id {
			t.Errorf("the cold wave split: first=%q pick=%q err=%v", first.id, got.id, got.err)
		}
	}
	if first.err != nil {
		t.Fatal(first.err)
	}
	reg.Get(first.id).MarkProbeFailure(registry.BreakerConfig{FailureThreshold: 1, Cooldown: time.Hour}, "unavailable")
	replacement := ""
	for range 2 {
		pick, _, lease, err := s.Pick("m1", body)
		if err != nil {
			t.Fatal(err)
		}
		lease.Cancel()
		if pick.ID == first.id || (replacement != "" && pick.ID != replacement) {
			t.Fatalf("the prefix did not stay on a healthy replacement: old=%q replacement=%q pick=%q", first.id, replacement, pick.ID)
		}
		replacement = pick.ID
	}
}

func TestColdPrefixHomesEvictOldest(t *testing.T) {
	var homes coldPrefixHomes
	homes.set("oldest", "old-owner")
	for i := range maxColdPrefixHomes - 1 {
		homes.set(fmt.Sprint(i), "a")
	}
	homes.set("replacement", "b")
	homes.set("replacement", "a")
	if len(homes.owners) != maxColdPrefixHomes || homes.owners["oldest"] != "" || len(homes.counts) != 1 || homes.counts["a"] != maxColdPrefixHomes {
		t.Fatalf("FIFO eviction or reassignment left incorrect counts: size=%d counts=%v", len(homes.owners), homes.counts)
	}
}

func TestWarmQueueSpillUsesLiveHeadroom(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		live, running, waiting int64
		want                   string
	}{
		{"old queue spike with live headroom", 127, 134, 8, "warm"},
		{"late scrape after waiters drain", 130, 134, 7, "warm"},
		{"live spill ceiling", 134, 130, 1, "clear"},
		{"live waiting exceeds budget", 132, 130, 1, "clear"},
		{"reported wait unlikely to have drained", 127, 128, 10, "clear"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := buildRegistry(t, 32768, "warm", "clear")
			warm := reg.Get("warm")
			for range tc.live {
				warm.OnRequestStart()
			}
			warm.UpdateMetrics(registry.BackendMetrics{Running: registry.Some(tc.running), Waiting: registry.Some(tc.waiting)})
			cfg := DefaultConfig()
			cfg.MaxConcurrencyPerInstance = 140
			cfg.AffinityQueueSoftLimit = 125
			cfg.AffinityQueueSpill = AffinityQueueSpill{MinReusedTokens: 192, MaxInflight: 134, MaxWaiting: 6}
			s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 1200})
			if err != nil {
				t.Fatal(err)
			}
			s.SetAffinityProvider(blockQueueAffinity{fakeAffinity: &fakeAffinity{weights: map[string]float64{"warm": 1}}})
			pick, decision, lease, err := s.Pick("m1", []byte("{}"))
			if err != nil {
				t.Fatal(err)
			}
			defer lease.Cancel()
			for _, row := range decision.Candidates {
				if row.InstanceID == "warm" && row.PrefixQueuePreferred != (tc.want == "warm") {
					t.Fatalf("unexpected warm spill preference: %+v", row)
				}
			}
			if pick.ID != tc.want {
				t.Fatalf("picked %s, want %s", pick.ID, tc.want)
			}
		})
	}
}

func TestWeightedQueueSpillProtectsReusableInputWithinLimits(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		tokens                      int
		raw, peerRaw                float64
		running, waiting            int64
		queueRead, coldHome, prefer bool
	}{
		{name: "short input avoids one waiter", tokens: 100, raw: 1, running: 126, waiting: 1, queueRead: true},
		{name: "long input with a small match avoids one waiter", tokens: 1200, raw: 0.04, running: 126, waiting: 1, queueRead: true},
		{name: "uncached input avoids one waiter", tokens: 1200, running: 126, waiting: 1, queueRead: true},
		{name: "substantial match survives one waiter", tokens: 1200, raw: 0.85, running: 126, waiting: 1, queueRead: true, prefer: true},
		{name: "substantial match survives four waiters", tokens: 1200, raw: 0.85, running: 130, waiting: 4, queueRead: true, prefer: true},
		{name: "zero queue wins between warm replicas", tokens: 1200, raw: 1, peerRaw: 0.8, running: 130, waiting: 4, queueRead: true},
		{name: "heavy measured queue spills", tokens: 1200, raw: 0.85, running: 130, waiting: 8, queueRead: true},
		{name: "inflight ceiling spills even with zero waiting", tokens: 1200, raw: 0.85, running: 134, queueRead: true},
		{name: "unknown wait above the knee retains pressure protection", tokens: 1200, raw: 0.85, running: 126},
		{name: "first wave retains its home through one waiter", tokens: 1200, running: 126, waiting: 1, queueRead: true, coldHome: true, prefer: true},
		{name: "first wave can spill at the ceiling", tokens: 1200, running: 134, waiting: 1, queueRead: true, coldHome: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := buildRegistry(t, 32768, "a", "b")
			pressured, clear := "a", "b"
			key := ""
			if tc.coldHome {
				key = "unseen-prefix"
				pressured = coldPrefixHomeCandidate(key, reg.Instances("m1"))
				if pressured == "b" {
					clear = "a"
				}
			}
			metrics := registry.BackendMetrics{Running: registry.Some(tc.running)}
			if tc.queueRead {
				metrics.Waiting = registry.Some(tc.waiting)
			}
			reg.Get(pressured).UpdateMetrics(metrics)
			reg.Get(clear).UpdateMetrics(registry.BackendMetrics{Running: registry.Some(int64(122)), Waiting: registry.Some(int64(0))})
			cfg := DefaultConfig()
			cfg.MaxConcurrencyPerInstance = 140
			cfg.AffinityQueueSoftLimit = 125
			cfg.AffinityQueueSpill = AffinityQueueSpill{MinReusedTokens: 192, MaxInflight: 134, MaxWaiting: 7}
			cfg.Weights.PrefixAffinity = 4
			cfg.TieEpsilon = 100
			s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: tc.tokens})
			if err != nil {
				t.Fatal(err)
			}
			s.SetAffinityProvider(blockQueueAffinity{
				fakeAffinity: &fakeAffinity{weights: map[string]float64{pressured: tc.raw, clear: tc.peerRaw}},
				key:          key,
			})
			pick, decision, lease, err := s.Pick("m1", []byte("{}"))
			if err != nil {
				t.Fatal(err)
			}
			defer lease.Cancel()
			want := clear
			if tc.prefer {
				want = pressured
			}
			if pick.ID != want {
				t.Fatalf("picked %s, want %s: %+v", pick.ID, want, decision.Candidates)
			}
			for _, c := range decision.Candidates {
				if c.InstanceID == pressured && tc.prefer && (!c.PrefixQueuePreferred || c.AffinityGate <= 0) {
					t.Fatalf("missing bounded prefix preference: %+v", c)
				}
			}
		})
	}
}

func TestAffinityQueueRatiosFollowEffectiveRequestSlots(t *testing.T) {
	for _, tc := range []struct {
		cap, soft, inflight, waiting int64
	}{
		{125, 110, 120, 8}, {256, 225, 246, 16}, {512, 451, 492, 33},
	} {
		t.Run(fmt.Sprint(tc.cap), func(t *testing.T) {
			reg := buildRegistry(t, 32768, "warm", "clear")
			cfg := DefaultConfig()
			cfg.MaxConcurrencyPerInstance = 512
			cfg.Admission.Enabled = true
			cfg.Admission.Overrides = map[string]AdmissionBudget{"warm": {MaxInflightRequests: tc.cap}}
			cfg.AffinityQueueSoftRatio = .88
			cfg.AffinityQueueSpill = AffinityQueueSpill{MinReusedTokens: 192, MaxInflightRatio: .96, MaxWaitingRatio: .064}
			cfg.Weights.PrefixAffinity = 4
			cfg.TieEpsilon = 100
			score := scoreConfigFrom(cfg)
			soft, spill := score.affinityQueueThresholds(tc.cap)
			if soft != tc.soft || spill.MaxInflight != tc.inflight || spill.MaxWaiting != tc.waiting {
				t.Fatalf("cap %d resolved %d/%d/%d", tc.cap, soft, spill.MaxInflight, spill.MaxWaiting)
			}
			s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 1000})
			if err != nil {
				t.Fatal(err)
			}
			s.SetAffinityProvider(blockQueueAffinity{fakeAffinity: &fakeAffinity{weights: map[string]float64{"warm": 1}}})
			body := []byte("{}")
			for _, check := range []struct {
				running, waiting int64
				want             string
			}{
				{tc.soft, tc.waiting, "warm"},
				{tc.soft, tc.waiting + 1, "clear"},
				{tc.inflight, 0, "clear"},
			} {
				reg.Get("warm").UpdateMetrics(registry.BackendMetrics{Running: registry.Some(check.running),
					Waiting: registry.Some(check.waiting)})
				pick, _, lease, err := s.Pick("m1", body)
				if err != nil {
					t.Fatal(err)
				}
				lease.Cancel()
				if pick.ID != check.want {
					t.Fatalf("cap %d running=%d waiting=%d picked %s, want %s",
						tc.cap, check.running, check.waiting, pick.ID, check.want)
				}
				rows, _, _, err := s.Explain("m1", body)
				if err != nil {
					t.Fatal(err)
				}
				for _, row := range rows {
					if row.InstanceID == "warm" && row.PrefixQueuePreferred != (check.want == "warm") {
						t.Fatalf("Explain used different thresholds: %+v", row)
					}
				}
			}
		})
	}

	cfg := scoreConfigFrom(Config{MaxConcurrencyPerInstance: 512, AffinityQueueSoftRatio: .88,
		AffinityQueueSpill: AffinityQueueSpill{MaxInflightRatio: .96, MaxWaitingRatio: .064}})
	soft, spill := cfg.affinityQueueThresholds(1)
	if soft != 1 || spill.MaxInflight > soft {
		t.Fatalf("one available request slot should retain the soft line without a spill interval")
	}
}

func TestAffinityQueueRatioUsesQueueFeedbackSlots(t *testing.T) {
	reg := buildRegistry(t, 32768, "warm", "clear")
	reg.Get("warm").UpdateMetrics(registry.BackendMetrics{
		Running: registry.Some(int64(35)), Waiting: registry.Some(int64(0)),
	})
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 512
	cfg.Queue.Enabled = true
	cfg.Adaptive.Enabled = true
	cfg.Adaptive.MinSlots, cfg.Adaptive.InitialSlots, cfg.Adaptive.MaxSlots = 16, 40, 512
	cfg.AffinityQueueSoftRatio = .85
	cfg.Weights.PrefixAffinity = 4
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 100})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	s.SetAffinityProvider(&fakeAffinity{weights: map[string]float64{"warm": 1}})
	picked, decision, lease, err := s.Pick("m1", []byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	lease.Cancel()
	if picked.ID != "clear" {
		t.Fatalf("expected 40-slot soft line to avoid the warm node, picked %s", picked.ID)
	}
	for _, candidate := range decision.Candidates {
		if candidate.InstanceID == "warm" {
			if candidate.AdaptiveSlots != 40 || candidate.BackendQueueRank != 1 {
				t.Fatalf("warm node used the wrong slot limit: %+v", candidate)
			}
			return
		}
	}
	t.Fatal("warm node was not scored")
}
