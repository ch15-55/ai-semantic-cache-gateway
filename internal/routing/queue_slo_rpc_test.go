package routing

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

type sloNativeRPC struct {
	url    string
	client *http.Client
}

func (a sloNativeRPC) Affinity(_, _ string, _ []byte) float64 { return 0 }

func (a sloNativeRPC) PrepareAffinity(_ string, body []byte) func(string, float64) float64 {
	if string(body) == "slow-native-hash" {
		if resp, err := a.client.Post(a.url, "application/json", nil); err == nil {
			resp.Body.Close()
		}
	}
	return nil
}

type sloWarmPrefix struct{}

func (sloWarmPrefix) Affinity(_, _ string, _ []byte) float64 { return 1 }
func (sloWarmPrefix) PrefixKey(_ []byte) string              { return "shared" }
func (sloWarmPrefix) PrepareAffinity(_ string, _ []byte) func(string, float64) float64 {
	return func(string, float64) float64 { return 1 }
}

type sloRedisPause struct {
	entered chan struct{}
	resume  <-chan struct{}
	first   atomic.Bool
}

func (h *sloRedisPause) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *sloRedisPause) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *sloRedisPause) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "evalsha" && !h.first.Swap(true) {
			close(h.entered)
			<-h.resume
		}
		return next(ctx, cmd)
	}
}

func TestSLODispatchDoesNotHoldHeadroomDuringRPC(t *testing.T) {
	for _, rpc := range []string{"native_hash", "redis_admission", "redis_prefix_state"} {
		t.Run(rpc, func(t *testing.T) {
			addr := os.Getenv("ROUTECACHE_TEST_REDIS")
			if rpc != "native_hash" && addr == "" {
				t.Skip("requires isolated Redis")
			}
			reg := registry.New(&config.Config{Models: []config.ModelConfig{{
				Name: "m", MaxContext: 32768, Endpoints: []config.EndpointConfig{{ID: "a", Weight: 1}},
			}}}, registry.Options{})
			cfg := DefaultConfig()
			cfg.MaxConcurrencyPerInstance = 2
			cfg.Queue = DefaultQueueConfig()
			cfg.Queue.Enabled = true
			cfg.Queue.SLO = &QueueSLOConfig{ShedExpired: true, TopPriority: 3}
			if rpc == "redis_prefix_state" {
				cfg.Weights.PrefixAffinity = 1
				cfg.AffinityQueueSoftLimit = 1
				cfg.AffinityQueueSpill = AffinityQueueSpill{
					StickySecondary: true, MinReusedTokens: 1, MaxInflight: 2, MaxWaiting: 1,
				}
			}
			s, err := NewScheduler(cfg, reg, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Close)
			entered, resume := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(resume) }) }
			var body, goldBody []byte
			if rpc == "native_hash" {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					close(entered)
					<-resume
					w.WriteHeader(http.StatusOK)
				}))
				t.Cleanup(srv.Close)
				s.SetAffinityProvider(sloNativeRPC{url: srv.URL, client: srv.Client()})
				body = []byte("slow-native-hash")
			} else {
				d := newDistributedAdmission(DistributedAdmissionOptions{
					Addr: addr, KeyPrefix: t.Name() + ":", TTL: 10 * time.Second,
					Heartbeat: time.Second, Timeout: 5 * time.Second,
				})
				s.distributedAdmission = d
				d.client.AddHook(&sloRedisPause{entered: entered, resume: resume})
				if rpc == "redis_prefix_state" {
					s.SetAffinityProvider(sloWarmPrefix{})
					body = []byte(`{"messages":[{"role":"user","content":"A repeated prefix for testing shared warmups."}]}`)
					goldBody = body
				}
			}
			defer unblock()
			type result struct {
				lease    *Lease
				decision *Decision
				err      error
			}
			pick := func(priority int, body []byte, done chan<- result) {
				target := QueueSLOTarget{Priority: priority, TTFT: 5 * time.Second, Deadline: time.Now().Add(5 * time.Second)}
				target = target.WithEstimatedPrefill(40 * time.Millisecond)
				_, dec, lease, err := s.PickWithQueueSLO(WithQueueSLO(t.Context(), target), "m", body, PDAny, nil)
				done <- result{lease: lease, decision: dec, err: err}
			}
			slow, fast := make(chan result, 1), make(chan result, 1)
			go pick(2, body, slow)
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("silver request did not enter RPC")
			}
			go pick(3, goldBody, fast)
			var gold result
			select {
			case gold = <-fast:
			case <-time.After(2 * time.Second):
				t.Fatal("slow RPC held the SLO headroom lock")
			}
			if gold.err != nil || gold.lease == nil {
				t.Fatalf("Gold could not dispatch while Silver RPC was pending: %v", gold.err)
			}
			defer gold.lease.Cancel()
			unblock()
			select {
			case silver := <-slow:
				if silver.lease != nil {
					silver.lease.Cancel()
				}
				if !errors.Is(silver.err, ErrAllAtCapacity) || silver.lease != nil || silver.decision == nil || !silver.decision.SLOHeadroom {
					t.Fatalf("Silver consumed Gold headroom after its RPC resumed: %+v", silver)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("silver request did not return after RPC resumed")
			}
			if rpc != "native_hash" {
				d := s.distributedAdmission
				n, err := d.client.ZCard(t.Context(), d.opts.KeyPrefix+"m:a").Result()
				if err != nil || n != 1 {
					t.Fatalf("rejected dispatch leaked its Redis reservation: count=%d err=%v", n, err)
				}
			}
		})
	}
}

func TestSLOTwoSlowNativeHashesRunConcurrently(t *testing.T) {
	const latency = 80 * time.Millisecond
	var active, peak atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := active.Add(1)
		for seen := peak.Load(); n > seen && !peak.CompareAndSwap(seen, n); seen = peak.Load() {
		}
		time.Sleep(latency)
		active.Add(-1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	reg := registry.New(&config.Config{Models: []config.ModelConfig{{
		Name: "m", MaxContext: 32768, Endpoints: []config.EndpointConfig{{ID: "a", Weight: 1}},
	}}}, registry.Options{})
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 2
	cfg.Queue = DefaultQueueConfig()
	cfg.Queue.Enabled = true
	cfg.Queue.SLO = &QueueSLOConfig{ShedExpired: true, TopPriority: 3}
	s, err := NewScheduler(cfg, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.SetAffinityProvider(sloNativeRPC{url: server.URL, client: server.Client()})

	start := time.Now()
	target := QueueSLOTarget{Priority: 3, TTFT: time.Second, Deadline: start.Add(time.Second)}
	ctx := WithQueueSLO(t.Context(), target.WithEstimatedPrefill(40*time.Millisecond))
	startPick := make(chan struct{})
	result := make(chan error, 2)
	for range 2 {
		go func() {
			<-startPick
			_, _, lease, err := s.PickWithQueueSLO(ctx, "m", []byte("slow-native-hash"), PDAny, nil)
			if lease != nil {
				lease.Cancel()
			}
			result <- err
		}()
	}
	close(startPick)
	for range 2 {
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	}
	elapsed := time.Since(start)
	t.Logf("two %s HTTP hashes took %s end to end, with %d in flight", latency, elapsed, peak.Load())
	// The peak checks actual server-side overlap independently of scheduler
	// jitter. The deadline also detects unrelated serialization in the pick.
	if peak.Load() != 2 || elapsed >= 2*latency {
		t.Fatalf("SLO picks serialized slow native hashing: %s, peak %d", elapsed, peak.Load())
	}
}
