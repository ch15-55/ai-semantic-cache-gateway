package cache

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
)

var ErrFanoutLimit = errors.New("live fanout resource limit reached")

// FanoutOptions bounds retained prefix and pending subscriber references.
type FanoutOptions struct {
	MaxJournalBytes         int
	MaxSubscribers          int
	MaxSubscriberQueueBytes int
	MaxTotalQueueBytes      int
	MaxActiveFlights        int
	budget                  *fanoutBudget
}

type fanoutBudget struct {
	max  int64
	used atomic.Int64
}

func newFanoutBudget(max int) *fanoutBudget { return &fanoutBudget{max: int64(max)} }

func (b *fanoutBudget) reserve(n int) bool {
	if b == nil || n <= 0 {
		return true
	}
	for {
		used := b.used.Load()
		if b.max > 0 && int64(n) > b.max-used {
			return false
		}
		if b.used.CompareAndSwap(used, used+int64(n)) {
			return true
		}
	}
}

func (b *fanoutBudget) release(n int) {
	if b != nil && n > 0 {
		b.used.Add(-int64(n))
	}
}

type streamEvent struct {
	sequence uint64
	data     []byte
}

type liveFanout struct {
	mu             sync.Mutex
	origin         AnswerOrigin
	prefix         []*streamEvent
	prefixBytes    int
	accepting      bool
	maxBytes       int
	maxSubs        int
	maxSubQueue    int
	maxQueue       int
	queueBytes     int
	budget         *fanoutBudget
	prefixReleased bool
	subs           map[uint64]*LiveSubscription
	nextSub        uint64
	nextSeq        uint64
	terminal       bool
	terminalErr    error
	changed        chan struct{}
	ctx            context.Context
	cancel         context.CancelFunc
}

// LiveSubscription reads the complete generation prefix and then its live
// tail. A subscriber has an independent cursor and bounded queue.
type LiveSubscription struct {
	flight    *liveFanout
	id        uint64
	cursor    uint64
	tail      []*streamEvent
	tailBytes int
	err       error
	once      sync.Once
}

func (s *LiveSubscription) AnswerOrigin() AnswerOrigin {
	s.flight.mu.Lock()
	defer s.flight.mu.Unlock()
	return s.flight.origin
}

func newLiveFanout(opts FanoutOptions) *liveFanout {
	ctx, cancel := context.WithCancel(context.Background())
	return &liveFanout{
		accepting:   true,
		maxBytes:    opts.MaxJournalBytes,
		maxSubs:     opts.MaxSubscribers,
		maxSubQueue: opts.MaxSubscriberQueueBytes,
		maxQueue:    opts.MaxTotalQueueBytes,
		budget:      opts.budget,
		subs:        make(map[uint64]*LiveSubscription),
		changed:     make(chan struct{}),
		ctx:         ctx,
		cancel:      cancel,
	}
}

func (f *liveFanout) subscribe() (*LiveSubscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.terminal || !f.accepting || (f.maxSubs > 0 && len(f.subs) >= f.maxSubs) {
		return nil, ErrFanoutLimit
	}
	f.nextSub++
	s := &LiveSubscription{flight: f, id: f.nextSub}
	f.subs[s.id] = s
	return s, nil
}

// publish is non-blocking. Once the replay prefix fills, no later subscriber
// can join live; existing subscribers continue on bounded independent queues.
func (f *liveFanout) publish(frame []byte) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.terminal {
		return false
	}
	f.nextSeq++
	e := &streamEvent{sequence: f.nextSeq, data: append([]byte(nil), frame...)}
	if f.accepting && (f.maxBytes <= 0 || f.prefixBytes+len(frame) <= f.maxBytes) && f.budget.reserve(len(frame)) {
		f.prefix = append(f.prefix, e)
		f.prefixBytes += len(frame)
		f.wakeLocked()
		return true
	}
	f.accepting = false
	ids := make([]uint64, 0, len(f.subs))
	for id := range f.subs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		s := f.subs[id]
		if f.budget != nil && !f.budget.reserve(len(frame)) {
			s.err = ErrFanoutLimit
			f.queueBytes -= s.tailBytes
			f.budget.release(s.tailBytes)
			s.tail = nil
			s.tailBytes = 0
			delete(f.subs, id)
			continue
		}
		if (f.maxSubQueue > 0 && s.tailBytes+len(frame) > f.maxSubQueue) ||
			(f.maxQueue > 0 && f.queueBytes+len(frame) > f.maxQueue) {
			if f.budget != nil {
				f.budget.release(len(frame))
			}
			s.err = ErrFanoutLimit
			f.queueBytes -= s.tailBytes
			if f.budget != nil {
				f.budget.release(s.tailBytes)
			}
			s.tail = nil
			s.tailBytes = 0
			delete(f.subs, id)
			continue
		}
		s.tail = append(s.tail, e)
		s.tailBytes += len(frame)
		f.queueBytes += len(frame)
	}
	if len(f.subs) == 0 {
		f.cancel()
		f.releasePrefixLocked()
	}
	f.wakeLocked()
	return len(f.subs) > 0
}

func (f *liveFanout) finish(err error) {
	f.mu.Lock()
	if !f.terminal {
		f.terminal = true
		f.terminalErr = err
		f.cancel()
		if len(f.subs) == 0 {
			f.releasePrefixLocked()
		}
		f.wakeLocked()
	}
	f.mu.Unlock()
}

func (f *liveFanout) wakeLocked() {
	close(f.changed)
	f.changed = make(chan struct{})
}

func (s *LiveSubscription) Next(ctx context.Context) ([]byte, bool, error) {
	if s == nil || s.flight == nil {
		return nil, false, context.Canceled
	}
	f := s.flight
	for {
		f.mu.Lock()
		if s.cursor < uint64(len(f.prefix)) {
			e := f.prefix[s.cursor]
			if e.sequence != s.cursor+1 {
				f.mu.Unlock()
				return nil, false, errors.New("live fanout event sequence gap")
			}
			s.cursor++
			data := append([]byte(nil), e.data...)
			f.mu.Unlock()
			return data, true, nil
		}
		if len(s.tail) > 0 {
			e := s.tail[0]
			if e.sequence != s.cursor+1 {
				f.mu.Unlock()
				return nil, false, errors.New("live fanout event sequence gap")
			}
			s.tail[0] = nil
			s.tail = s.tail[1:]
			s.cursor++
			s.tailBytes -= len(e.data)
			f.queueBytes -= len(e.data)
			if f.budget != nil {
				f.budget.release(len(e.data))
			}
			data := append([]byte(nil), e.data...)
			f.mu.Unlock()
			return data, true, nil
		}
		if s.err != nil {
			err := s.err
			f.mu.Unlock()
			return nil, false, err
		}
		if f.terminal {
			err := f.terminalErr
			f.mu.Unlock()
			return nil, false, err
		}
		changed := f.changed
		f.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}
}

func (s *LiveSubscription) Close() {
	if s == nil || s.flight == nil {
		return
	}
	s.once.Do(func() {
		f := s.flight
		f.mu.Lock()
		if f.subs[s.id] == s {
			delete(f.subs, s.id)
			f.queueBytes -= s.tailBytes
			if f.budget != nil {
				f.budget.release(s.tailBytes)
			}
		}
		s.tail = nil
		s.tailBytes = 0
		if len(f.subs) == 0 && !f.terminal {
			f.cancel()
		}
		if len(f.subs) == 0 {
			f.releasePrefixLocked()
		}
		f.wakeLocked()
		f.mu.Unlock()
	})
}

func (f *liveFanout) releasePrefixLocked() {
	if f.prefixReleased {
		return
	}
	f.prefixReleased = true
	if f.budget != nil {
		f.budget.release(f.prefixBytes)
	}
	f.prefix = nil
	f.prefixBytes = 0
}
