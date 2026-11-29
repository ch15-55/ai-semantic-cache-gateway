package cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"
)

type ExactWritebackOptions struct {
	Capacity int
	MaxBytes int64
	Workers  int
}

type WritebackStatus string

const (
	WriteSkipped WritebackStatus = "skipped"
	WriteStored  WritebackStatus = "stored"
	WriteQueued  WritebackStatus = "queued"
	WriteDropped WritebackStatus = "dropped"
	WriteFailed  WritebackStatus = "failed"
)

type exactWriteTask struct {
	size       int64
	generation uint64
	run        func(write bool)
}

type exactWriteback struct {
	opts       ExactWritebackOptions
	lanes      []chan exactWriteTask
	mu         sync.Mutex
	closed     bool
	pending    int
	bytes      int64
	start      sync.Once
	resetGate  sync.RWMutex
	generation atomic.Uint64
}

func newExactWriteback(opts ExactWritebackOptions) *exactWriteback {
	if opts.Capacity <= 0 || opts.MaxBytes <= 0 || opts.Workers <= 0 {
		return nil
	}
	p := &exactWriteback{opts: opts, lanes: make([]chan exactWriteTask, opts.Workers)}
	for i := range p.lanes {
		p.lanes[i] = make(chan exactWriteTask, (opts.Capacity+opts.Workers-1)/opts.Workers)
	}
	return p
}

func (p *exactWriteback) submit(key string, size int64, generation uint64, run func(bool)) WritebackStatus {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.pending >= p.opts.Capacity || size > p.opts.MaxBytes-p.bytes {
		return WriteDropped
	}
	lane := p.lanes[xxhash.Sum64String(key)%uint64(len(p.lanes))]
	task := exactWriteTask{size, generation, run}
	select {
	case lane <- task:
		p.pending++
		p.bytes += size
		return WriteQueued
	default:
		return WriteDropped
	}
}

// StoreDeferred queues an exact answer when enabled, otherwise storing inline.
func (o *Orchestrator) StoreDeferred(key Key, value []byte, contentType string, bypassOnly bool, origin ...AnswerOrigin) (WritebackStatus, error) {
	if o == nil || bypassOnly || o.readOnly || !o.policy.Enabled || len(value) == 0 {
		return WriteSkipped, nil
	}
	if p := o.exactWrites; p != nil {
		return p.submit(key.String(), int64(cap(value)), p.generation.Load(), func(write bool) {
			if write {
				_ = o.Store(key, value, contentType, false, origin...)
			}
		}), nil
	}
	if err := o.Store(key, value, contentType, false, origin...); err != nil {
		if errors.Is(err, errTagStale) {
			return WriteSkipped, nil
		}
		return WriteFailed, err
	}
	return WriteStored, nil
}

// RunExactWriteback starts bounded workers once and drains ownership handoffs
// after cancellation. No new cache writes are started during shutdown.
func (o *Orchestrator) RunExactWriteback(ctx context.Context) {
	if o == nil || o.exactWrites == nil {
		return
	}
	p := o.exactWrites
	p.start.Do(func() {
		var workers sync.WaitGroup
		for _, lane := range p.lanes {
			workers.Go(func() {
				for task := range lane {
					p.resetGate.RLock()
					task.run(ctx.Err() == nil && task.generation == p.generation.Load())
					p.resetGate.RUnlock()
					p.mu.Lock()
					p.bytes -= task.size
					p.pending--
					p.mu.Unlock()
				}
			})
		}
		<-ctx.Done()
		p.mu.Lock()
		p.closed = true
		for _, lane := range p.lanes {
			close(lane)
		}
		p.mu.Unlock()
		workers.Wait()
	})
}
