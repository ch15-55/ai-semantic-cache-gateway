package api

import (
	"context"
	"errors"
	"net/http/httptrace"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
)

func TestRequestExecutionCompletedHitNeverInvokesAdapter(t *testing.T) {
	core := newRequestExecutionWithLookupPriority(context.Background(), func() cache.SemanticLookupResult {
		return cache.SemanticLookupResult{Hit: true}
	}, func() {}, true)
	defer core.close()
	if !core.wait().lookup.Hit {
		t.Fatal("fixture did not complete a legal cache decision")
	}
	calls := 0
	_, err, called := core.invoke(core.generationContext(), func() (*backend.Response, error) {
		calls++
		return nil, nil
	})
	if calls != 0 || called || !errors.Is(err, context.Canceled) || preAdapterSkipCause(core.generationContext(), context.Background()) != "cache_won" {
		t.Fatalf("completed HIT dispatched: calls=%d called=%t err=%v", calls, called, err)
	}
}

func TestRequestExecutionUnresolvedLookupDoesNotDelayInvocation(t *testing.T) {
	release := make(chan struct{})
	core := newRequestExecutionWithLookupPriority(context.Background(), func() cache.SemanticLookupResult {
		<-release
		return cache.SemanticLookupResult{Reason: "no_candidate"}
	}, func() {}, true)
	defer core.close()
	defer close(release)
	_, err, called := core.invoke(core.generationContext(), func() (*backend.Response, error) {
		select {
		case <-core.done:
			t.Fatal("fixture unexpectedly completed lookup before dispatch")
		default:
		}
		return nil, nil
	})
	if !called || err != nil {
		t.Fatalf("unresolved ordinary lookup delayed dispatch: called=%t err=%v", called, err)
	}
}

func TestRequestExecutionInvokeChecksFinalSendContext(t *testing.T) {
	core := &requestExecution{ctx: context.Background()}
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded, errSemanticCacheWon, errors.New("private cause must not be logged")} {
		sendCtx, cancel := context.WithCancelCause(context.Background())
		cancel(cause)
		observation := &scalarObservation{origin: time.Now()}
		sendCtx, record := observation.prepareAttempt(backend.WithRequestID(sendCtx, "request-test"))
		sendCtx = backend.WithConnWait(sendCtx, &backend.ConnWait{})
		if httptrace.ContextClientTrace(sendCtx) == nil {
			t.Fatal("test did not use the fully wrapped send context")
		}
		calls := 0
		resp, err, called := core.invoke(sendCtx, func() (*backend.Response, error) {
			calls++
			record(time.Now())
			return nil, nil
		})
		if called || calls != 0 || resp != nil || !errors.Is(err, context.Canceled) || core.ctx.Err() != nil {
			t.Fatalf("live core/canceled send: called=%v calls=%d err=%v", called, calls, err)
		}
		if got := observation.snapshot(time.Now()); len(got.Attempts) != 0 {
			t.Fatal("pre-adapter skip published a dispatch")
		}
		if got := preAdapterSkipCause(sendCtx, context.Background()); got != "cache_won" && got != "context_canceled" {
			t.Fatalf("unbounded or incorrect cause: %q", got)
		}
	}
}

func TestRequestExecutionInvokeCancellationAfterCallbackStaysCalled(t *testing.T) {
	core := &requestExecution{ctx: context.Background()}
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	_, err, called := core.invoke(ctx, func() (*backend.Response, error) {
		calls++
		cancel()
		return nil, ctx.Err()
	})
	if !called || calls != 1 || !errors.Is(err, context.Canceled) {
		t.Fatalf("entered callback changed to skip: called=%v calls=%d err=%v", called, calls, err)
	}
}

func TestRequestExecutionInvokePanicAfterCallbackIsNotSkip(t *testing.T) {
	core := &requestExecution{ctx: context.Background()}
	entered := 0
	defer func() {
		if recover() != "adapter panic" || entered != 1 {
			t.Fatalf("panic entry lost: entries=%d", entered)
		}
	}()
	core.invoke(context.Background(), func() (*backend.Response, error) {
		entered++
		panic("adapter panic")
	})
}

func TestRequestExecutionInvokeLegacyCanceledContextStillCalls(t *testing.T) {
	legacy := &semanticOverlap{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	_, _, called := legacy.invoke(ctx, func() (*backend.Response, error) { calls++; return nil, ctx.Err() })
	if !called || calls != 1 {
		t.Fatal("legacy dispatch behavior changed")
	}
}

func TestRequestExecutionPreparedTracePublishesOnlyCallbackEntry(t *testing.T) {
	core := &requestExecution{ctx: context.Background()}
	o := &scalarObservation{origin: time.Now()}
	ctx, record := o.prepareAttempt(context.Background())
	if len(o.snapshot(time.Now()).Attempts) != 0 {
		t.Fatal("preparation published a dispatch")
	}
	_, _, called := core.invoke(ctx, func() (*backend.Response, error) {
		record(time.Now())
		httptrace.ContextClientTrace(ctx).WroteRequest(httptrace.WroteRequestInfo{})
		return nil, nil
	})
	snapshot := o.snapshot(time.Now())
	if !called || len(snapshot.Attempts) != 1 || snapshot.Attempts[0].Writes != 1 {
		t.Fatalf("actual callback trace lost: %+v", snapshot)
	}
}

func TestRequestExecutionSkipCauseBoundedEnums(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	cancelParent()
	if preAdapterSkipCause(parent, parent) != "client_canceled" {
		t.Fatal("parent cancellation cause missing")
	}
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if preAdapterSkipCause(expired, context.Background()) != "deadline_exceeded" {
		t.Fatal("send deadline cause missing")
	}
}
