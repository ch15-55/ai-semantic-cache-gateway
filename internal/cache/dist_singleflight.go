// 模块边界声明
// 职责 用 Redis 租约、通知及安静回读合并跨网关缓存未命中。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

type DistributedSingleflightOptions struct {
	LockTTL, WaitTimeout, PollFallback time.Duration
	UsePubSub                          bool
}

type distributedSingleflight struct {
	opts   DistributedSingleflightOptions
	store  *redisStore
	lock   *redisLock
	events *prometheus.CounterVec
}

type distributedFlightLease struct {
	owner      *distributedSingleflight
	key, token string
	stop       context.CancelFunc
}

type distributedFlightResult struct {
	entry   *Entry
	lease   *distributedFlightLease
	outcome string
}

const flightRedisTimeout = 800 * time.Millisecond

var errDistributedFlightRead = errors.New("distributed singleflight could not read Redis L2")

func newDistributedSingleflight(store *redisStore, opts DistributedSingleflightOptions) *distributedSingleflight {
	return &distributedSingleflight{opts: opts, store: store, lock: newRedisLock(store.client, store.prefix, opts.LockTTL),
		events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routecache_singleflight_distributed_total", Help: "Distributed exact-cache singleflight events.",
		}, []string{"role", "outcome"}),
	}
}

func distributedFlightChannel(key string) string { return "rc:sf:{" + key + "}" }

func (d *distributedSingleflight) acquire(ctx context.Context, key string) (*distributedFlightLease, error) {
	op, cancel := context.WithTimeout(ctx, flightRedisTimeout)
	defer cancel()
	token := newLockToken()
	acquired, err := d.lock.Acquire(op, key, token)
	if err != nil || !acquired {
		return nil, err
	}
	heartbeat, stop := context.WithCancel(context.Background())
	l := &distributedFlightLease{owner: d, key: key, token: token, stop: stop}
	go l.heartbeat(heartbeat)
	return l, nil
}

func (l *distributedFlightLease) heartbeat(ctx context.Context) {
	interval := l.owner.opts.LockTTL / 3
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			op, cancel := context.WithTimeout(ctx, min(interval, flightRedisTimeout))
			renewed, err := l.owner.lock.renew(op, l.key, l.token)
			cancel()
			if err == nil && !renewed {
				return
			}
		}
	}
}

func (l *distributedFlightLease) finish(ready, countLeader bool) {
	l.stop()
	d := l.owner
	channel, message := "", "failed"
	if d.opts.UsePubSub {
		channel = distributedFlightChannel(l.key)
	}
	if ready {
		message = "ready"
	}
	ctx, cancel := context.WithTimeout(context.Background(), flightRedisTimeout)
	defer cancel()
	released, err := d.lock.finish(ctx, l.key, l.token, channel, message)
	if countLeader {
		outcome := "leader_fail"
		if ready && released && err == nil {
			outcome = "leader_ok"
		}
		d.events.WithLabelValues("leader", outcome).Inc()
	}
}

func (o *Orchestrator) readDistributedEntry(ctx context.Context, key Key, in *SemanticInput) (*Entry, error) {
	op, cancel := context.WithTimeout(ctx, flightRedisTimeout)
	defer cancel()
	e, found, failed := o.distributed.store.getContext(op, key.String(), false, key.tags)
	if failed {
		return nil, errDistributedFlightRead
	}
	if found && (key.tags == nil || o.tags.current(op, key.tags)) && o.completeReplayAllowed(key, in, e) {
		return e, nil
	}
	return nil, nil
}

func (o *Orchestrator) confirmDistributedLeader(ctx context.Context, key Key, in *SemanticInput, lease *distributedFlightLease, takeover bool) distributedFlightResult {
	d := o.distributed
	e, err := o.readDistributedEntry(ctx, key, in)
	switch {
	case err != nil || ctx.Err() != nil || !o.isCurrentVersion(key):
		lease.finish(false, false)
		if err != nil && ctx.Err() == nil {
			d.events.WithLabelValues("leader", "fallback").Inc()
		}
		return distributedFlightResult{}
	case e != nil:
		// A prior leader can finish between our last read and acquiring.
		lease.finish(true, false)
		if takeover {
			d.events.WithLabelValues("follower", "follower_poll_hit").Inc()
			return distributedFlightResult{entry: e, outcome: "follower_poll_hit"}
		}
		return distributedFlightResult{entry: e, outcome: "stored"}
	default:
		if takeover {
			d.events.WithLabelValues("follower", "follower_takeover").Inc()
		}
		return distributedFlightResult{lease: lease}
	}
}

func (o *Orchestrator) coordinateDistributedFlight(ctx context.Context, key Key, in *SemanticInput) distributedFlightResult {
	d := o.distributed
	storeKey := key.String()
	lease, err := d.acquire(ctx, storeKey)
	if err != nil {
		if ctx.Err() == nil {
			d.events.WithLabelValues("leader", "fallback").Inc()
		}
		return distributedFlightResult{}
	}
	if lease != nil {
		return o.confirmDistributedLeader(ctx, key, in, lease, false)
	}

	wait, cancelWait := context.WithTimeout(ctx, d.opts.WaitTimeout)
	defer cancelWait()
	var stream <-chan *redis.Message
	if d.opts.UsePubSub {
		op, cancel := context.WithTimeout(wait, flightRedisTimeout)
		channel := distributedFlightChannel(storeKey)
		sub := d.store.client.Subscribe(op)
		if err := sub.Subscribe(op, channel); err == nil {
			// Receive the subscription ACK before reading L2. If the writer
			// finished before the ACK, the result is already visible in L2.
			if ack, err := sub.Receive(op); err == nil {
				if s, ok := ack.(*redis.Subscription); ok && s.Kind == "subscribe" && s.Channel == channel {
					stream = sub.Channel()
				}
			}
		}
		cancel()
		if stream == nil {
			_ = sub.Close()
		} else {
			defer sub.Close()
		}
	}

	ticker := time.NewTicker(d.opts.PollFallback)
	defer ticker.Stop()
	outcome := "follower_poll_hit"
	for wait.Err() == nil && o.isCurrentVersion(key) {
		e, err := o.readDistributedEntry(wait, key, in)
		if e != nil {
			d.events.WithLabelValues("follower", outcome).Inc()
			return distributedFlightResult{entry: e, outcome: outcome}
		}
		if err == nil {
			lease, err = d.acquire(wait, storeKey)
			if lease != nil {
				return o.confirmDistributedLeader(ctx, key, in, lease, true)
			}
		}
		if err != nil && wait.Err() == nil {
			d.events.WithLabelValues("follower", "fallback").Inc()
			return distributedFlightResult{}
		}
		outcome = "follower_poll_hit"
		select {
		case <-wait.Done():
		case <-ticker.C:
		case notice, ok := <-stream:
			if !ok {
				stream = nil
			} else if notice.Payload == "ready" {
				outcome = "follower_pubsub_hit"
			}
			// A "failed" notice also loops immediately and attempts takeover.
		}
	}
	if ctx.Err() == nil && errors.Is(wait.Err(), context.DeadlineExceeded) {
		d.events.WithLabelValues("follower", "follower_timeout").Inc()
		o.crossReplicaTimeouts.Add(1)
	}
	return distributedFlightResult{}
}

func (o *Orchestrator) joinDistributed(ctx context.Context, key Key, in *SemanticInput, liveOpts *FanoutOptions,
	flight *singleflight, storeKey string, unlockKey func(),
) JoinResult {
	if e, ok := o.l1.Get(storeKey); ok && o.completeReplayAllowed(key, in, e) {
		return o.storedJoinResult(key, e, "L1")
	}
	if ctx.Err() != nil {
		return JoinResult{Status: JoinNotApplicable, Err: ctx.Err()}
	}
	c := &call{done: make(chan struct{}), startedAt: time.Now()}
	flight.mu.Lock()
	flight.installReplayLocked(c, ctx, nil)
	flight.calls[storeKey] = c
	flight.mu.Unlock()
	unlockKey()

	// Only the local coordinator uses Redis. Local waiters attach to the
	// provisional complete-result flight while its cross-gateway role is decided.
	result := o.coordinateDistributedFlight(c.replay.ctx, key, in)
	flight.mu.Lock()
	if result.entry != nil || c.replay.ctx.Err() != nil || !o.isCurrentVersion(key) {
		c.result = result.entry
		c.finishReplay()
		o.removeFlightLocked(flight, storeKey, c)
		close(c.done)
		flight.mu.Unlock()
		if result.lease != nil {
			result.lease.finish(false, false)
		}
		if result.entry == nil || ctx.Err() != nil || !o.isCurrentVersion(key) {
			return JoinResult{Status: JoinNotApplicable, Err: ctx.Err()}
		}
		if result.outcome == "stored" {
			return o.storedJoinResult(key, result.entry, "L2")
		}
		o.hits.Add(1)
		o.layerHits[2].Add(1)
		o.singleflightOK.Add(1)
		o.crossReplicaMerged.Add(1)
		return JoinResult{Status: JoinWaiter, Entry: result.entry, DeliveryMode: deliveryMode(liveOpts, nil)}
	}
	var sub *LiveSubscription
	if ctx.Err() == nil {
		c.live, sub = o.newLiveFanout(liveOpts)
	}
	flight.mu.Unlock()
	return JoinResult{Status: JoinLeader, DeliveryMode: deliveryMode(liveOpts, sub), Subscription: sub,
		Handle: &JoinHandle{orchestrator: o, flight: flight, key: key, storeKey: storeKey, call: c, distributed: result.lease},
	}
}

func (o *Orchestrator) RegisterCoordinationMetrics(r prometheus.Registerer) {
	if o.distributed != nil {
		r.MustRegister(o.distributed.events)
	}
	if o.semantic != nil && o.semantic.poolMetrics != nil {
		r.MustRegister(o.semantic.poolMetrics.requests, o.semantic.poolMetrics.states)
	}
}
