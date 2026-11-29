// --- 模块边界声明 ---
// 模块: M11 接入层 (internal/api/)
// 职责: 普通 SSE 的同步读取、同 reader 收尾及资源交还屏障。
// 允许修改: 本模块；M3 能力只经 docs/interfaces/backend.md 调用。
// 接口文档: docs/interfaces/api.md
// ---

package api

import (
	"bufio"
	"context"
	"sync"
	"sync/atomic"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// Hooks are request-local fixture seams, never routing or training inputs.
// Event observes without blocking. BeforeRead and BeforePumpExit allow tests
// to hold the handler at a read or at the cleanup barrier.
type ordinaryLifecycleHooks struct {
	Event          func(ordinaryLifecycleEvent)
	BeforeRead     func(*ordinarySSEPump, uint64)
	BeforePumpExit func(*ordinarySSEPump)
}

type ordinaryLifecycleHooksKey struct{}

type ordinaryLifecycleEvent struct {
	Kind     string
	Pump     *ordinarySSEPump
	Reader   *bufio.Reader
	Response *backend.Response
	Instance *registry.Instance
	Work     *registry.WorkTicket
	Guard    *inflightTicket
	Lease    *routing.Lease
}

func ordinaryHooksOf(ctx context.Context) *ordinaryLifecycleHooks {
	hooks, _ := ctx.Value(ordinaryLifecycleHooksKey{}).(*ordinaryLifecycleHooks)
	return hooks
}

func ordinaryEvent(ctx context.Context, event ordinaryLifecycleEvent) {
	if hooks := ordinaryHooksOf(ctx); hooks != nil && hooks.Event != nil {
		hooks.Event(event)
	}
}

// The handler owns all reads, including the final drain. The cancellation
// callback only interrupts the body and runs only when the context is canceled.
type ordinarySSEPump struct {
	ctx            context.Context
	resp           *backend.Response
	reader         *bufio.Reader
	hooks          *ordinaryLifecycleHooks
	stopCancel     func() bool
	cancelDone     chan struct{}
	abortOnce      sync.Once
	sourceComplete atomic.Bool
	readSeq        uint64
	closed         bool
}

func newOrdinarySSEPump(ctx context.Context, resp *backend.Response, reader *bufio.Reader) *ordinarySSEPump {
	p := &ordinarySSEPump{
		ctx: ctx, resp: resp, reader: reader,
		hooks: ordinaryHooksOf(ctx), cancelDone: make(chan struct{}),
	}
	p.emit("pump_started")
	p.stopCancel = context.AfterFunc(ctx, func() {
		defer close(p.cancelDone)
		if !p.sourceComplete.Load() {
			p.abort()
		}
	})
	return p
}

func (p *ordinarySSEPump) emit(kind string) {
	ordinaryEvent(p.ctx, ordinaryLifecycleEvent{Kind: kind, Pump: p, Reader: p.reader, Response: p.resp})
}

func (p *ordinarySSEPump) next() ([]byte, error) {
	if p.hooks != nil && p.hooks.BeforeRead != nil {
		p.readSeq++
		p.hooks.BeforeRead(p, p.readSeq)
	}
	if err := p.ctx.Err(); err != nil {
		return nil, err
	}
	return p.reader.ReadBytes('\n')
}

func (p *ordinarySSEPump) markComplete() {
	p.sourceComplete.Store(true)
	p.resp.MarkStreamComplete()
}

func (p *ordinarySSEPump) abort() {
	p.abortOnce.Do(func() {
		p.emit("abort_call")
		p.resp.Abort()
		p.emit("abort_api_return")
	})
}

// Close joins cancellation and the body cleanup before returning the reader.
// The handler settles upstream accounts only after this barrier.
func (p *ordinarySSEPump) close(abort bool) {
	if p.closed {
		return
	}
	p.closed = true
	if !p.stopCancel() {
		<-p.cancelDone
	}
	if abort {
		p.abort()
	}
	p.emit("cleanup_call")
	p.resp.CloseWithReader(p.reader)
	p.emit("cleanup_api_return")
	<-p.resp.CleanupDone()
	p.emit("cleanup_joined")
	if p.hooks != nil && p.hooks.BeforePumpExit != nil {
		p.hooks.BeforePumpExit(p)
	}
	p.emit("pump_joined")
	p.emit("reader_return_enter")
	backend.ReleaseSSEReader(p.reader)
	p.emit("reader_returned")
}
