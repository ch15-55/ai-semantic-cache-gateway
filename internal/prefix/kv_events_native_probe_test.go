package prefix

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

func TestNativeKVBridgeProbe(t *testing.T) {
	upstream := os.Getenv("ROUTECACHE_KV_BRIDGE_TEST_URL")
	if upstream == "" {
		t.Skip("started by deploy/test_vllm_kv_events_bridge.py")
	}
	dir := NewDirectory(Options{BlockRunes: 8})
	var lag atomic.Int64
	events := dir.EnableKVEvents(t.Context(), KVEventsOptions{
		Reconnect: 25 * time.Millisecond, Stale: time.Second,
		Observe: func(_, _ string, _ int, d time.Duration) { lag.Store(d.Nanoseconds()) },
	})
	defer events.Close()
	const model = "route"
	events.SetTargets([]KVEventTarget{{InstanceID: "origin", RouteModel: model, EngineModel: "engine",
		Revision: "test-v1", StreamURL: upstream}})
	chain := dir.Blocks(kvTestMessages, model)
	blocks := chain.Keys()
	dir.Observe(blocks[0], "origin")
	dir.Observe(blocks[1], "soft")
	reg := registry.New(&config.Config{Models: []config.ModelConfig{{
		Name: model, MaxContext: 32768, Endpoints: []config.EndpointConfig{{ID: "origin", Weight: 1}, {ID: "soft", Weight: 1}},
	}}}, registry.Options{})
	cfg := routing.DefaultConfig()
	cfg.Weights = routing.Weights{PrefixAffinity: 1}
	cfg.TieEpsilon, cfg.ExplorationBonus = 0, 0
	scheduler, err := routing.NewScheduler(cfg, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer scheduler.Close()
	scheduler.SetAffinityProvider(probeDirectoryAffinity{dir})
	netListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events.mu.Lock()
		in := events.instances["origin"]
		connected := events.fresh(in, time.Now())
		native := in.native
		keys := make([]string, 0, len(in.resident))
		if connected {
			for key := range in.resident {
				keys = append(keys, key)
			}
		}
		events.mu.Unlock()
		sort.Strings(keys)
		_, controlsWeight := events.weight(BuildBlockChain(kvTestMessages, "engine", 8), "origin", time.Now())
		_, mapped := events.weight(chain, "origin", time.Now())
		weight := dir.BlockWeight(chain, "origin", 0)
		view, _, lease, err := scheduler.Pick(model, kvTestMessages)
		if lease != nil {
			lease.Cancel()
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"connected": connected, "keys": keys,
			"native": native, "lag_ns": lag.Load(), "controls_weight": controlsWeight,
			"route_block": blocks[len(blocks)-1], "selected": view.ID, "mapped": mapped, "origin_weight": weight})
	})}
	defer server.Close()
	go func() { _ = server.Serve(netListener) }()
	fmt.Printf("PROBE %s\n", netListener.Addr())
	_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
}

type probeDirectoryAffinity struct{ dir *Directory }

func (p probeDirectoryAffinity) Affinity(model, instance string, body []byte) float64 {
	return p.PrepareAffinity(model, body)(instance, 0)
}

func (p probeDirectoryAffinity) PrepareAffinity(model string, body []byte) func(string, float64) float64 {
	chain := p.dir.Blocks(body, model)
	return func(instance string, pressure float64) float64 {
		return p.dir.BlockWeight(chain, instance, pressure)
	}
}
