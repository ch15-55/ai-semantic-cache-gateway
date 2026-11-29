// 模块边界声明
// 职责 L3 依赖端点选点、故障摘除、限次切换与半开探活。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"context"
	"errors"
	"fmt"
	"hash"
	"log/slog"
	"net/url"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type semanticPoolState uint8

const (
	semanticPoolClosed semanticPoolState = iota
	semanticPoolOpen
	semanticPoolHalfOpen
)

func (s semanticPoolState) String() string {
	return [...]string{"closed", "open", "half_open"}[s]
}

type semanticPoolMetrics struct {
	requests *prometheus.CounterVec
	states   *prometheus.GaugeVec
}

func newSemanticPoolMetrics() *semanticPoolMetrics {
	return &semanticPoolMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routecache_l3_pool_requests_total", Help: "Attempts and half-open probes made to L3 endpoints.",
		}, []string{"role", "endpoint", "outcome"}),
		states: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "routecache_l3_pool_breaker_state", Help: "L3 endpoint circuit state (0 closed, 1 open, 2 half-open).",
		}, []string{"role", "endpoint"}),
	}
}

type semanticPoolEndpoint struct {
	address, label     string
	inflight, failures int
	epoch              uint64
	state              semanticPoolState
	openUntil          time.Time
	adaptive           *semanticRerankAIMD
}

type semanticPool struct {
	mu      sync.Mutex
	nodes   []semanticPoolEndpoint
	next    int
	role    string
	round   bool
	opts    SemanticBreakerOptions
	metrics *semanticPoolMetrics
}

type semanticPoolAttempt struct {
	node    *semanticPoolEndpoint
	epoch   uint64
	probe   bool
	busy    bool
	started time.Time
}

var errSemanticEmbeddingPoolOpen = errors.New("semantic embedding pool has no available endpoint")

func newSemanticPool(role string, service SemanticServiceOptions, opts SemanticBreakerOptions, metrics *semanticPoolMetrics) (*semanticPool, error) {
	if len(service.Endpoints) == 0 {
		return nil, nil
	}
	if s := service.Strategy; s != "" && s != "least_inflight" && s != "round_robin" {
		return nil, fmt.Errorf("invalid semantic %s pool strategy", role)
	}
	p := &semanticPool{role: role, round: service.Strategy == "round_robin", opts: opts, metrics: metrics,
		nodes: make([]semanticPoolEndpoint, len(service.Endpoints))}
	seen := make(map[string]bool, len(p.nodes))
	for i, raw := range service.Endpoints {
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" || seen[raw] {
			return nil, fmt.Errorf("invalid semantic %s endpoint %d", role, i)
		}
		seen[raw] = true
		label := raw
		if u.RawQuery != "" || u.ForceQuery {
			u.RawQuery, u.ForceQuery = "", false
			label = fmt.Sprintf("%s#%d", u.String(), i+1)
		}
		p.nodes[i] = semanticPoolEndpoint{address: raw, label: label}
		metrics.states.WithLabelValues(role, label).Set(float64(semanticPoolClosed))
	}
	return p, nil
}

func (p *semanticPool) blocked(now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, n := range p.nodes {
		if n.state == semanticPoolClosed || (n.state == semanticPoolOpen && !now.Before(n.openUntil)) {
			return false
		}
	}
	return true
}

// saturated reports that the breaker would allow traffic but every eligible
// endpoint has reached its adaptive limit.
func (p *semanticPool) saturated(now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	busy := false
	for i := range p.nodes {
		n := &p.nodes[i]
		if n.state == semanticPoolClosed || (n.state == semanticPoolOpen && !now.Before(n.openUntil)) {
			if n.adaptive.allows(now, n.inflight) {
				return false
			}
			busy = true
		}
	}
	return busy
}

func (p *semanticPool) acquire(exclude *semanticPoolEndpoint) semanticPoolAttempt {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	pick := -1
	busy := false
	for offset := range p.nodes {
		i := (p.next + offset) % len(p.nodes)
		node := &p.nodes[i]
		if node == exclude {
			continue
		}
		probe := exclude == nil && node.state == semanticPoolOpen && !now.Before(node.openUntil)
		if !probe && node.state != semanticPoolClosed {
			continue
		}
		if !node.adaptive.allows(now, node.inflight) {
			busy = true
			continue
		}
		if probe {
			// Prioritize one recovery probe when the endpoint can accept it.
			pick = i
			break
		}
		if pick < 0 || (!p.round && node.inflight < p.nodes[pick].inflight) {
			pick = i
		}
	}
	if pick < 0 {
		return semanticPoolAttempt{busy: busy}
	}
	p.next = (pick + 1) % len(p.nodes)
	n := &p.nodes[pick]
	n.inflight++
	probe := n.state == semanticPoolOpen
	if probe {
		p.setState(n, semanticPoolHalfOpen)
	}
	return semanticPoolAttempt{node: n, epoch: n.epoch, probe: probe, started: now}
}

func (p *semanticPool) finish(a semanticPoolAttempt, err error) {
	outcome := "ok"
	switch {
	case isSemanticTimeout(err):
		outcome = "timeout"
	case errors.Is(err, context.Canceled):
		outcome = "canceled"
	case err != nil:
		outcome = "error"
	}
	if a.probe {
		outcome = "probe_" + outcome
	}
	n := a.node
	p.metrics.requests.WithLabelValues(p.role, n.label, outcome).Inc()
	p.mu.Lock()
	defer p.mu.Unlock()
	n.adaptive.complete(time.Now(), a.started, n.inflight, err)
	n.inflight--
	if a.epoch != n.epoch {
		return
	}
	if err == nil {
		n.failures = 0
		p.setState(n, semanticPoolClosed)
		return
	}
	if errors.Is(err, context.Canceled) {
		if a.probe {
			p.setState(n, semanticPoolOpen)
		}
		return
	}
	n.failures++
	if a.probe || n.failures >= p.opts.FailureThreshold {
		n.openUntil = time.Now().Add(p.opts.Open)
		p.setState(n, semanticPoolOpen)
	}
}

// setState runs under the pool mutex so state, gauge and transitions agree.
func (p *semanticPool) setState(node *semanticPoolEndpoint, state semanticPoolState) {
	if node.state == state {
		return
	}
	node.state = state
	node.epoch++
	p.metrics.states.WithLabelValues(p.role, node.label).Set(float64(state))
	slog.Info("l3_pool_breaker_state", "role", p.role, "endpoint", node.label, "state", state.String())
}

func runSemanticPool[T any](ctx context.Context, service SemanticServiceOptions, call func(context.Context, SemanticServiceOptions) (T, error)) (T, error) {
	p := service.pool
	if p == nil {
		return call(ctx, service)
	}
	ctx, cancel := context.WithTimeout(ctx, service.Timeout)
	defer cancel()
	var result T
	if err := ctx.Err(); err != nil {
		return result, err
	}
	a := p.acquire(nil)
	if a.node == nil {
		if a.busy {
			semanticObserveGate(ctx, "reranker_adaptive_busy")
			return result, errSemanticDependencyBusy
		}
		if p.role == "reranker" {
			return result, errSemanticRerankBreakerOpen
		}
		return result, errSemanticEmbeddingPoolOpen
	}
	service.Endpoint = a.node.address
	result, err := call(ctx, service)
	p.finish(a, err)
	deadline, _ := ctx.Deadline()
	if err == nil || ctx.Err() != nil || time.Until(deadline) < max(5*time.Millisecond, service.MinRPCBudget) {
		return result, err
	}
	// At most one retry, on a different closed endpoint under the original deadline.
	b := p.acquire(a.node)
	if b.node == nil {
		return result, err
	}
	service.Endpoint = b.node.address
	result, err = call(ctx, service)
	p.finish(b, err)
	return result, err
}

func (s SemanticServiceOptions) writeEndpointIdentity(digest hash.Hash) {
	if s.pool == nil {
		writeSemanticRerankKey(digest, s.Endpoint)
		return
	}
	writeSemanticRerankKey(digest, fmt.Sprintf("endpoint pool:%d", len(s.pool.nodes)))
	for i := range s.pool.nodes {
		writeSemanticRerankKey(digest, s.pool.nodes[i].address)
	}
}

func (s *semanticCache) rerankerBlocked() bool {
	now := time.Now()
	if p := s.opts.Reranker.pool; p != nil {
		return p.blocked(now)
	}
	return s.rerankBreaker.blocked(now)
}
