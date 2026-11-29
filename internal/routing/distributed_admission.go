// 模块边界声明
// 职责 在独立网关之间原子分配、续期与释放后端并发租约。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

type DistributedAdmissionOptions struct {
	Addr, Password, KeyPrefix, GatewayID string
	DB                                   int
	TTL, Heartbeat, Timeout              time.Duration
	FailOpen                             bool
}

type distributedAdmission struct {
	client *redis.Client
	opts   DistributedAdmissionOptions
	ctx    context.Context
	cancel context.CancelFunc
	events *prometheus.CounterVec
	active prometheus.Gauge
}

type distributedAdmissionLease struct {
	owner  *distributedAdmission
	model  string
	id     string
	key    string
	member string
	ctx    context.Context
	cancel context.CancelCauseFunc
	once   sync.Once
}

// Use the shared Redis clock for comparisons across gateway hosts.
const admissionNow = `
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
`

var acquireAdmission = redis.NewScript(admissionNow + `
local reclaimed = redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
local count = redis.call('ZCARD', KEYS[1])
if count >= tonumber(ARGV[1]) then return {0, count, reclaimed} end
local ttl = tonumber(ARGV[2])
redis.call('ZADD', KEYS[1], now + ttl, ARGV[3])
redis.call('PEXPIRE', KEYS[1], ttl * 2)
return {1, count + 1, reclaimed}
`)

var renewAdmission = redis.NewScript(admissionNow + `
local expiry = redis.call('ZSCORE', KEYS[1], ARGV[2])
if not expiry or tonumber(expiry) <= now then return 0 end
local ttl = tonumber(ARGV[1])
redis.call('ZADD', KEYS[1], 'XX', now + ttl, ARGV[2])
redis.call('PEXPIRE', KEYS[1], ttl * 2)
return 1
`)

var releaseAdmission = redis.NewScript(`return redis.call('ZREM', KEYS[1], ARGV[1])`)
var errAdmissionLeaseLost = errors.New("distributed admission lease expired")

func newDistributedAdmission(opts DistributedAdmissionOptions) *distributedAdmission {
	if opts.GatewayID == "" {
		opts.GatewayID = rand.Text()
	}
	ctx, cancel := context.WithCancel(context.Background())
	client := redis.NewClient(&redis.Options{
		Addr: opts.Addr, Password: opts.Password, DB: opts.DB,
		DialTimeout: opts.Timeout, ReadTimeout: opts.Timeout, WriteTimeout: opts.Timeout,
		PoolTimeout: opts.Timeout, MaxRetries: -1, DialerRetries: 1,
		ContextTimeoutEnabled: true, DisableIdentity: true,
	})
	return &distributedAdmission{client: client, opts: opts, ctx: ctx, cancel: cancel,
		events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routecache_distributed_admission_total", Help: "Distributed backend admission lease events.",
		}, []string{"model", "instance", "outcome"}),
		active: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "routecache_distributed_admission_inflight", Help: "Active shared Redis admission leases owned by this gateway.",
		}),
	}
}

func (d *distributedAdmission) acquire(model, id string, limit int64) (*distributedAdmissionLease, bool) {
	key, member := d.opts.KeyPrefix+model+":"+id, d.opts.GatewayID+":"+rand.Text()
	started := time.Now()
	ctx, cancel := context.WithTimeout(d.ctx, d.opts.Timeout)
	defer cancel()
	vals, err := acquireAdmission.Run(ctx, d.client, []string{key}, limit, d.opts.TTL.Milliseconds(), member).Int64Slice()
	if err != nil || len(vals) != 3 {
		if d.opts.FailOpen {
			d.events.WithLabelValues(model, id, "fallback").Inc()
			return nil, true
		}
		d.events.WithLabelValues(model, id, "rejected").Inc()
		return nil, false
	}
	if vals[2] > 0 {
		d.events.WithLabelValues(model, id, "reclaimed").Add(float64(vals[2]))
	}
	if vals[0] == 0 {
		d.events.WithLabelValues(model, id, "rejected").Inc()
		return nil, false
	}
	d.events.WithLabelValues(model, id, "acquired").Inc()
	leaseCtx, stop := context.WithCancelCause(d.ctx)
	l := &distributedAdmissionLease{owner: d, model: model, id: id, key: key, member: member, ctx: leaseCtx, cancel: stop}
	d.active.Inc()
	go l.heartbeat(started.Add(d.opts.TTL))
	return l, true
}

func (l *distributedAdmissionLease) heartbeat(validUntil time.Time) {
	d := l.owner
	defer d.active.Dec()
	ticker := time.NewTicker(d.opts.Heartbeat)
	defer ticker.Stop()
	expiry := time.NewTimer(time.Until(validUntil))
	defer expiry.Stop()
	keys := []string{l.key}
	for {
		select {
		case <-l.ctx.Done():
			return
		case <-expiry.C:
			l.cancel(errAdmissionLeaseLost)
			return
		case <-ticker.C:
			started := time.Now()
			deadline := started.Add(d.opts.Timeout)
			if validUntil.Before(deadline) {
				deadline = validUntil
			}
			ctx, cancel := context.WithDeadline(l.ctx, deadline)
			renewed, err := renewAdmission.Run(ctx, d.client, keys, d.opts.TTL.Milliseconds(), l.member).Int64()
			cancel()
			if err != nil {
				continue
			}
			if renewed == 0 {
				l.cancel(errAdmissionLeaseLost)
				return
			}
			d.events.WithLabelValues(l.model, l.id, "renewed").Inc()
			validUntil = started.Add(d.opts.TTL)
			expiry.Reset(time.Until(validUntil))
		}
	}
}

func (l *distributedAdmissionLease) release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		l.cancel(context.Canceled)
		d := l.owner
		ctx, cancel := context.WithTimeout(d.ctx, d.opts.Timeout)
		defer cancel()
		if n, err := releaseAdmission.Run(ctx, d.client, []string{l.key}, l.member).Int64(); err == nil && n == 1 {
			d.events.WithLabelValues(l.model, l.id, "released").Inc()
		}
	})
}

// WorkContext stops an in-flight upstream call if its lease can no longer be renewed.
func (l *Lease) WorkContext(parent context.Context) context.Context {
	if l == nil || l.distributed == nil {
		return parent
	}
	leaseCtx := l.distributed.ctx
	ctx, cancel := context.WithCancelCause(parent)
	stop := context.AfterFunc(leaseCtx, func() { cancel(context.Cause(leaseCtx)) })
	context.AfterFunc(ctx, func() { stop() })
	if cause := context.Cause(leaseCtx); cause != nil {
		cancel(cause)
	}
	return ctx
}

func (s *Scheduler) RegisterDistributedAdmissionMetrics(r prometheus.Registerer) {
	if s != nil && s.distributedAdmission != nil {
		r.MustRegister(s.distributedAdmission.events, s.distributedAdmission.active)
	}
}
