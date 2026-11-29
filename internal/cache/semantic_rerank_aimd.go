package cache

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"time"
)

const semanticRerankLatencySamples = 16

type semanticRerankHTTPError int

func (e semanticRerankHTTPError) Error() string { return "reranker HTTP " + strconv.Itoa(int(e)) }

type semanticRerankAIMD struct {
	limit, ceiling, good int
	target, cooldown     time.Duration
	hold                 time.Time
	samples              [semanticRerankLatencySamples]time.Duration
	used, next           int
	latency, timeouts    float64
}

func newSemanticRerankAIMD(ceiling int, timeout time.Duration) *semanticRerankAIMD {
	return &semanticRerankAIMD{limit: ceiling, ceiling: ceiling, target: max(time.Millisecond, timeout*2/3),
		cooldown: min(250*time.Millisecond, max(time.Millisecond, timeout/2))}
}

func (a *semanticRerankAIMD) allows(now time.Time, active int) bool {
	return a == nil || (active < a.limit && !now.Before(a.hold))
}

func (a *semanticRerankAIMD) complete(now, started time.Time, active int, err error) {
	if a == nil || errors.Is(err, context.Canceled) || errors.Is(err, errSemanticRerankBreakerOpen) {
		return
	}
	status, _ := err.(semanticRerankHTTPError)
	timedOut := isSemanticTimeout(err) || status == 504
	overloaded := status == 429 || status == 503
	latency := now.Sub(started)
	a.samples[a.next] = latency
	a.next = (a.next + 1) % len(a.samples)
	a.used = min(a.used+1, len(a.samples))
	if a.used == 1 {
		a.latency = float64(latency)
	} else {
		a.latency += .2 * (float64(latency) - a.latency)
	}
	a.timeouts *= .8
	if timedOut {
		a.timeouts += .2
	}
	ordered := a.samples
	slices.Sort(ordered[:a.used])
	p90 := ordered[(9*a.used+9)/10-1]
	congested := timedOut || overloaded ||
		(latency >= a.target && (p90 >= a.target || a.latency >= float64(a.target) || a.timeouts >= .15))
	if congested {
		// One slow burst halves once per cooldown. Its other completions
		// cannot repeatedly halve the window or prolong the dispatch embargo.
		if !started.Before(a.hold) {
			a.limit = max(1, a.limit/2)
			a.hold = now.Add(a.cooldown)
		}
		a.good = 0
		return
	}
	if err != nil || p90 >= a.target || a.latency >= float64(a.target) || a.timeouts >= .05 {
		a.good = 0
		return
	}
	if active >= a.limit && a.limit < a.ceiling {
		a.good++
		if a.good >= max(4, a.limit) {
			a.limit++
			a.good = 0
		}
	}
}

// Single endpoints use the same algorithm as pools. The mutex covers only
// local measurements and in-flight accounting.
type semanticRerankLimiter struct {
	mu         sync.Mutex
	controller *semanticRerankAIMD
	active     int
}

func (l *semanticRerankLimiter) saturated(now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.controller.allows(now, l.active)
}

func (l *semanticRerankLimiter) acquire(now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.controller.allows(now, l.active) {
		return false
	}
	l.active++
	return true
}

func (l *semanticRerankLimiter) finish(started time.Time, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.controller.complete(time.Now(), started, l.active, err)
	l.active--
}
