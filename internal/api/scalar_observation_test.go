package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptrace"
	"sync"
	"testing"
	"time"
)

func TestScalarObservationMissingZeroAndLateCallbacks(t *testing.T) {
	origin := time.Now()
	o := &scalarObservation{origin: origin}
	ctx := o.attempt(context.Background(), origin)
	trace := httptrace.ContextClientTrace(ctx)
	o.visible(origin)
	snap := o.snapshot(origin)
	if snap.FirstVisible == nil || snap.FirstVisible.ElapsedNS != 0 || snap.FirstFlush != nil || snap.ResponseTerminal != nil {
		t.Fatalf("measured zero and missing events conflated: %+v", snap)
	}
	before, _ := json.Marshal(snap)
	trace.WroteRequest(httptrace.WroteRequestInfo{Err: errors.New("private error must not be logged")})
	o.flushed(time.Now())
	after, _ := json.Marshal(snap)
	if string(before) != string(after) {
		t.Fatal("late callback mutated emitted snapshot")
	}
	latest := o.snapshot(time.Now())
	if latest.Attempts[0].Writes != 1 || latest.Attempts[0].WriteErrors != 1 || latest.Attempts[0].FirstWrite == nil {
		t.Fatalf("missing callback observation: %+v", latest.Attempts)
	}
	if string(before) == "" {
		t.Fatal("empty snapshot")
	}
}

func TestScalarObservationConcurrentSnapshotsAndBoundedAttempts(t *testing.T) {
	o := &scalarObservation{origin: time.Now()}
	ctx := o.attempt(context.Background(), time.Now())
	trace := httptrace.ContextClientTrace(ctx)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				trace.WroteRequest(httptrace.WroteRequestInfo{})
				o.visible(time.Now())
				o.flushed(time.Now())
				snap := o.snapshot(time.Now())
				if _, err := json.Marshal(snap); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	for i := 0; i < maxRetries+3; i++ {
		o.attempt(context.Background(), time.Now())
	}
	snap := o.snapshot(time.Now())
	if len(snap.Attempts) != maxRetries+1 || snap.Attempts[0].Writes != 400 {
		t.Fatalf("unbounded attempts or lost callbacks: %+v", snap.Attempts)
	}
	if snap.Attempts[0].FirstWrite.ElapsedNS > snap.Attempts[0].LastWrite.ElapsedNS {
		t.Fatal("callback endpoints out of order")
	}
}

func TestScalarObservationDisabledPreservesContext(t *testing.T) {
	ctx := context.Background()
	if scalarObservationOf(nil).attempt(ctx, time.Time{}) != ctx {
		t.Fatal("disabled observer changed context")
	}
	var o *scalarObservation
	o.visible(time.Time{})
	o.flushed(time.Time{})
	o.responseTerminal(time.Time{}, "")
}

func TestScalarObservationAttemptCallbacksStayIndependent(t *testing.T) {
	origin := time.Now()
	o := &scalarObservation{origin: origin}
	base := context.Background()
	first := o.attempt(base, origin)
	second := o.attempt(base, origin.Add(time.Millisecond))
	httptrace.ContextClientTrace(second).WroteRequest(httptrace.WroteRequestInfo{})
	snap := o.snapshot(time.Now())
	if snap.Attempts[0].Writes != 0 || snap.Attempts[1].Writes != 1 {
		t.Fatalf("attempt callbacks mixed: %+v", snap.Attempts)
	}
	httptrace.ContextClientTrace(first).WroteRequest(httptrace.WroteRequestInfo{})
	if snap.Attempts[0].FirstWrite != nil || snap.Attempts[1].Writes != 1 {
		t.Fatal("late first attempt changed copied snapshot")
	}
	latest := o.snapshot(time.Now())
	if latest.Attempts[0].Writes != 1 || latest.Attempts[1].Writes != 1 {
		t.Fatal("missing independent attempt callbacks")
	}
}
