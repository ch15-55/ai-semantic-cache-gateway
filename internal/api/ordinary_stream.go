// --- 模块边界声明 ---
// 模块: M11 接入层 (internal/api/)
// 职责: 普通 SSE 的唯一读取 pump、同 reader 收尾及资源交还屏障。
// 允许修改: 本模块；M3 能力只经 docs/interfaces/backend.md 调用。
// 接口文档: docs/interfaces/api.md
// ---

package api

import (
	"bufio"
	"context"
	"io"
	"sync"
	"sync/atomic"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// Hooks are request-local fixture seams, never routing or training inputs.
// Event must observe without blocking or changing resource state. BeforeRead
// and BeforePumpExit are deliberate fixture gates on the actual pump task.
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

// ReadBytes owns each returned slice. The handler never accesses the buffered
// reader while this pump is active. Separator/ready are snapshots, not another
// concurrent Peek by the handler. The rendezvous has no buffered queue.
type ordinarySSEPart struct {
	line          []byte
	separator     []byte
	err           error
	bufferedReady bool
}

type ordinarySSEPump struct {
	ctx            context.Context
	resp           *backend.Response
	reader         *bufio.Reader
	parts          chan ordinarySSEPart
	stop           chan struct{}
	done           chan struct{}
	watcherDone    chan struct{}
	stopOnce       sync.Once
	abortOnce      sync.Once
	closeOnce      sync.Once
	sourceComplete atomic.Bool
}

func newOrdinarySSEPump(ctx context.Context, resp *backend.Response, reader *bufio.Reader) *ordinarySSEPump {
	p := &ordinarySSEPump{
		ctx: ctx, resp: resp, reader: reader,
		parts: make(chan ordinarySSEPart), stop: make(chan struct{}),
		done: make(chan struct{}), watcherDone: make(chan struct{}),
	}
	go p.run()
	go func() {
		defer close(p.watcherDone)
		select {
		case <-ctx.Done():
			// Preserve M3's DONE handoff: client cancellation after protocol
			// completion must not interrupt normal bounded trailer cleanup.
			if !p.sourceComplete.Load() {
				p.requestStop(true)
			}
		case <-p.stop:
		}
	}()
	return p
}

func (p *ordinarySSEPump) emit(kind string) {
	ordinaryEvent(p.ctx, ordinaryLifecycleEvent{Kind: kind, Pump: p, Reader: p.reader, Response: p.resp})
}

func (p *ordinarySSEPump) run() {
	defer close(p.done)
	defer func() {
		// No further forwarding Read can occur here. Only M3's single drain
		// owner may now read this same reader. API return is not completion.
		p.emit("cleanup_call")
		p.resp.CloseInBackground(p.reader)
		p.emit("cleanup_api_return")
		<-p.resp.CleanupDone()
		p.emit("cleanup_joined")
		if hooks := ordinaryHooksOf(p.ctx); hooks != nil && hooks.BeforePumpExit != nil {
			hooks.BeforePumpExit(p)
		}
	}()
	defer close(p.parts)
	p.emit("pump_started")
	var readSeq uint64
	for {
		select {
		case <-p.stop:
			return
		default:
		}
		readSeq++
		if hooks := ordinaryHooksOf(p.ctx); hooks != nil && hooks.BeforeRead != nil {
			hooks.BeforeRead(p, readSeq)
		}
		select {
		case <-p.stop:
			return
		default:
		}
		line, err := p.reader.ReadBytes('\n')
		part := ordinarySSEPart{line: line, err: err}
		terminal := isSSEDoneLine(line)
		if !terminal && isSSEDataLine(line) && p.reader.Buffered() > 0 {
			if head, _ := p.reader.Peek(min(p.reader.Buffered(), 2)); isSSESeparatorPrefix(head) {
				part.separator, _ = p.reader.ReadBytes('\n')
			}
		}
		part.bufferedReady = bufferedSSELineReady(p.reader)
		select {
		case p.parts <- part:
		case <-p.stop:
			return
		}
		if err != nil || terminal {
			// DONE is not a license to read the HTTP tail concurrently with
			// handler writes. The handler chooses normal finish or abort.
			<-p.stop
			return
		}
	}
}

func (p *ordinarySSEPump) next() ordinarySSEPart {
	part, ok := <-p.parts
	if ok {
		return part
	}
	err := p.ctx.Err()
	if err == nil {
		err = io.ErrClosedPipe
	}
	return ordinarySSEPart{err: err}
}

func (p *ordinarySSEPump) markComplete() {
	p.sourceComplete.Store(true)
	p.resp.MarkStreamComplete()
}

func (p *ordinarySSEPump) requestStop(abort bool) {
	p.stopOnce.Do(func() { close(p.stop) })
	if abort {
		p.abortOnce.Do(func() {
			p.emit("abort_call")
			p.resp.Abort()
			p.emit("abort_api_return")
		})
	}
}

// close is called by the handler, never the pump itself. Neither cleanup nor
// join waits occur under the selection mutex. All handler resource settlement
// must follow this method, including panic fallback through the outer defers.
func (p *ordinarySSEPump) close(abort bool) {
	p.closeOnce.Do(func() {
		p.requestStop(abort)
		<-p.resp.CleanupDone()
		<-p.done
		p.emit("pump_joined")
		<-p.watcherDone
		p.emit("reader_return_enter")
		backend.ReleaseSSEReader(p.reader)
		p.emit("reader_returned")
	})
}
