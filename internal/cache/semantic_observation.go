package cache

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"sync/atomic"
	"time"
)

// SemanticObserver opts one lookup into bounded scalar observations. It holds no
// shared state; the returned snapshot belongs only to that lookup.
type SemanticObserver struct{}

type SemanticObservedDuration struct {
	NS       int64
	Observed bool
}

func (d SemanticObservedDuration) MarshalJSON() ([]byte, error) {
	if !d.Observed {
		return []byte("null"), nil
	}
	return strconv.AppendInt(nil, d.NS, 10), nil
}

type SemanticAdmissionObservation struct {
	Site      string                   `json:"site"`
	Subgate   string                   `json:"subgate"`
	Wait      SemanticObservedDuration `json:"wait_ns"`
	Remaining SemanticObservedDuration `json:"remaining_ns"`
}

type SemanticDependencyObservation struct {
	Mode                  string                   `json:"mode"`
	Status                string                   `json:"status"`
	Gate                  string                   `json:"gate"`
	Caller                SemanticObservedDuration `json:"caller_ns"`
	GateWait              SemanticObservedDuration `json:"gate_wait_ns"`
	SharedWait            SemanticObservedDuration `json:"shared_wait_ns"`
	Work                  SemanticObservedDuration `json:"work_ns"`
	Remaining             SemanticObservedDuration `json:"remaining_ns"`
	RerankDocuments       uint16                   `json:"documents,omitempty"`
	RerankUniqueDocuments uint16                   `json:"unique_documents,omitempty"`
	RerankConcurrentRPCs  uint8                    `json:"concurrent_rpcs_at_start,omitempty"`
	RPCStarted            bool                     `json:"-"`
	RPCCompleted          bool                     `json:"-"`
	RPCObserved           bool                     `json:"-"`
}

func (d SemanticDependencyObservation) MarshalJSON() ([]byte, error) {
	type scalar SemanticDependencyObservation
	var started, completed *bool
	if d.RPCObserved {
		started, completed = &d.RPCStarted, &d.RPCCompleted
	}
	return json.Marshal(struct {
		scalar
		Started   *bool `json:"rpc_started"`
		Completed *bool `json:"rpc_done"`
	}{scalar(d), started, completed})
}

type SemanticObservation struct {
	Version      int                           `json:"v"`
	Admission    SemanticAdmissionObservation  `json:"admission"`
	Embedding    SemanticDependencyObservation `json:"embedding"`
	Vector       SemanticDependencyObservation `json:"vector"`
	Rerank       SemanticDependencyObservation `json:"rerank"`
	Workflow     SemanticWorkflowObservation   `json:"workflow"`
	WorkflowPool SemanticPoolObservation       `json:"workflow_pool"`
	RerankPool   SemanticPoolObservation       `json:"rerank_pool"`
}

type SemanticWorkflowObservation struct {
	Limit, ActiveKeys              uint16
	Observed, MemoChecked, MemoHit bool
}

func (o SemanticWorkflowObservation) MarshalJSON() ([]byte, error) {
	if !o.Observed {
		return []byte("null"), nil
	}
	var memo *bool
	if o.MemoChecked {
		memo = &o.MemoHit
	}
	return json.Marshal(struct {
		Limit uint16 `json:"selected_limit"`
		Keys  uint16 `json:"active_keys"`
		Memo  *bool  `json:"memo_hit"`
	}{o.Limit, o.ActiveKeys, memo})
}

// A sequential sample at gate return, before this continuation unregisters.
// Used includes a successfully acquired token; Continuations includes self.
type SemanticPoolObservation struct {
	Used, Limit, Continuations int16
	Observed                   bool
}

func (o SemanticPoolObservation) MarshalJSON() ([]byte, error) {
	if !o.Observed {
		return []byte("null"), nil
	}
	return json.Marshal(struct {
		Used          int16 `json:"used"`
		Limit         int16 `json:"limit"`
		Continuations int16 `json:"continuations"`
	}{o.Used, o.Limit, o.Continuations})
}

func semanticObservedSince(started time.Time) SemanticObservedDuration {
	return SemanticObservedDuration{NS: time.Since(started).Nanoseconds(), Observed: true}
}

func semanticObservedRemaining(ctx context.Context) SemanticObservedDuration {
	if deadline, ok := ctx.Deadline(); ok {
		return SemanticObservedDuration{NS: time.Until(deadline).Nanoseconds(), Observed: true}
	}
	return SemanticObservedDuration{}
}

func semanticObservedContext(ctx context.Context) string {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "deadline"
	}
	return "canceled"
}

func semanticObserveAdmission(o *SemanticAdmissionObservation, ctx context.Context, site, subgate string, started time.Time) {
	if o != nil {
		o.Site, o.Subgate = site, subgate
		o.Wait, o.Remaining = semanticObservedSince(started), semanticObservedRemaining(ctx)
	}
}

func semanticObserveStatus(o *SemanticDependencyObservation, err error) {
	if o == nil {
		return
	}
	o.Status = "completed"
	if errors.Is(err, context.Canceled) {
		o.Status = "canceled"
	} else if isSemanticTimeout(err) || errors.Is(err, errSemanticSharedBudget) {
		o.Status = "deadline"
	} else if err != nil {
		o.Status = "failed"
	}
}

// A worker owns these facts. Only completed callers copy them, after done has
// closed; no shared worker ever retains a query's mutable observation receiver.
type semanticWorkObservation struct {
	phase struct {
		Gate                                  string
		GateWait, Work, Remaining             SemanticObservedDuration
		RPCStarted, RPCCompleted, RPCObserved bool
	}
	rerankDocuments, rerankUniqueDocuments uint16
	rerankConcurrentRPCs                   uint8
	pool                                   SemanticPoolObservation
	slot                                   *semanticSlotCounter
}

type semanticWorkObservationKey struct{}

func semanticObserveWork(ctx context.Context, enabled bool) (context.Context, *semanticWorkObservation) {
	if !enabled {
		return ctx, nil
	}
	w := &semanticWorkObservation{}
	w.phase.RPCObserved = true
	return context.WithValue(ctx, semanticWorkObservationKey{}, w), w
}

func semanticWorkObserver(ctx context.Context) *semanticWorkObservation {
	w, _ := ctx.Value(semanticWorkObservationKey{}).(*semanticWorkObservation)
	return w
}

func semanticObserveGate(ctx context.Context, gate string) {
	if w := semanticWorkObserver(ctx); w != nil {
		w.phase.Gate, w.phase.Remaining = gate, semanticObservedRemaining(ctx)
	}
}

func semanticCopyWork(o *SemanticDependencyObservation, w *semanticWorkObservation, pool ...*SemanticPoolObservation) {
	if o != nil && w != nil {
		o.Gate, o.GateWait, o.Work, o.Remaining = w.phase.Gate, w.phase.GateWait, w.phase.Work, w.phase.Remaining
		o.RPCStarted, o.RPCCompleted, o.RPCObserved = w.phase.RPCStarted, w.phase.RPCCompleted, w.phase.RPCObserved
		o.RerankDocuments, o.RerankUniqueDocuments = w.rerankDocuments, w.rerankUniqueDocuments
		o.RerankConcurrentRPCs = w.rerankConcurrentRPCs
		if len(pool) > 0 && pool[0] != nil {
			*pool[0] = w.pool
		}
	}
}

func semanticObservePool(ctx context.Context, slots chan struct{}, continuations int32) {
	if w := semanticWorkObserver(ctx); w != nil {
		w.pool = semanticPoolObservation(slots, continuations)
	}
}

func semanticPoolObservation(slots chan struct{}, continuations int32) SemanticPoolObservation {
	if slots == nil || cap(slots) > 32767 || continuations < -32768 || continuations > 32767 {
		return SemanticPoolObservation{}
	}
	return SemanticPoolObservation{Used: int16(len(slots)), Limit: int16(cap(slots)), Continuations: int16(continuations), Observed: true}
}

const (
	semanticSlotEmbedding = iota
	semanticSlotContinuation
	semanticSlotSpeculation
	semanticSlotProfile
	semanticSlotVector
	semanticSlotClasses
)

type semanticSlotCounter struct {
	calls, started, finished, active, holdNS atomic.Int64
	firstCall, lastCall                      atomic.Int64
}

type semanticSlotEpoch struct {
	id      uint64
	classes [semanticSlotClasses]semanticSlotCounter
}

type semanticSlotObservations struct {
	sequence atomic.Uint64
	current  atomic.Pointer[semanticSlotEpoch]
}

// Counts only explicitly observed gate calls/real slot owners, not requests,
// model RPCs or every worker launch. Reset detaches old releases from new data.
func (o *semanticSlotObservations) acquireCall(class int) *semanticSlotCounter {
	for {
		epoch := o.current.Load()
		if epoch == nil {
			fresh := &semanticSlotEpoch{id: o.sequence.Add(1)}
			if !o.current.CompareAndSwap(nil, fresh) {
				continue
			}
			epoch = fresh
		}
		counter := &epoch.classes[class]
		counter.calls.Add(1)
		stamp := time.Since(semanticStage2Clock).Nanoseconds() + 1
		counter.recordCallStamp(stamp)
		return counter
	}
}

func (counter *semanticSlotCounter) recordCallStamp(stamp int64) {
	// Concurrent callers can publish in a different order than they sampled.
	for first := counter.firstCall.Load(); first == 0 || stamp < first; first = counter.firstCall.Load() {
		if counter.firstCall.CompareAndSwap(first, stamp) {
			break
		}
	}
	for last := counter.lastCall.Load(); last < stamp; last = counter.lastCall.Load() {
		if counter.lastCall.CompareAndSwap(last, stamp) {
			break
		}
	}
}

func (s *semanticCache) observeSlotCall(ctx context.Context, class int) {
	if w := semanticWorkObserver(ctx); w != nil {
		w.slot = s.slotObservations.acquireCall(class)
	}
}

func semanticObservedSlotRelease(release func(), counter *semanticSlotCounter) func() {
	if counter == nil {
		return release
	}
	started := time.Now()
	counter.started.Add(1)
	counter.active.Add(1)
	var recorded atomic.Bool
	return func() {
		release()
		if recorded.CompareAndSwap(false, true) {
			counter.holdNS.Add(time.Since(started).Nanoseconds())
			counter.active.Add(-1)
			counter.finished.Add(1)
		}
	}
}

func semanticObservedContextSlotRelease(ctx context.Context, release func()) func() {
	if w := semanticWorkObserver(ctx); w != nil {
		return semanticObservedSlotRelease(release, w.slot)
	}
	return release
}

type SemanticSlotClassStats struct {
	Class        string                   `json:"class"`
	Pool         string                   `json:"pool"`
	AcquireCalls int64                    `json:"acquire_calls"`
	HoldStarted  int64                    `json:"hold_started"`
	HoldFinished int64                    `json:"hold_finished"`
	Active       int64                    `json:"active"`
	HoldNS       int64                    `json:"hold_ns"`
	FirstCall    SemanticObservedDuration `json:"first_acquire_call_elapsed_ns"`
	LastCall     SemanticObservedDuration `json:"last_acquire_call_elapsed_ns"`
}

type SemanticSlotObservationStats struct {
	Epoch    uint64                                      `json:"epoch"`
	Coverage string                                      `json:"coverage"`
	Classes  [semanticSlotClasses]SemanticSlotClassStats `json:"classes"`
}

func (o *semanticSlotObservations) snapshot() *SemanticSlotObservationStats {
	epoch := o.current.Load()
	if epoch == nil {
		return nil
	}
	result := &SemanticSlotObservationStats{Epoch: epoch.id, Coverage: "observer_workers_only"}
	names := [...]string{"embedding", "continuation", "speculation", "profile", "vector"}
	for i := range result.Classes {
		c := &epoch.classes[i]
		pool := "model"
		if i == semanticSlotVector {
			pool = "vector"
		}
		first, last := c.firstCall.Load(), c.lastCall.Load()
		result.Classes[i] = SemanticSlotClassStats{Class: names[i], Pool: pool, AcquireCalls: c.calls.Load(), HoldStarted: c.started.Load(), HoldFinished: c.finished.Load(), Active: c.active.Load(), HoldNS: c.holdNS.Load(), FirstCall: SemanticObservedDuration{NS: first, Observed: first != 0}, LastCall: SemanticObservedDuration{NS: last, Observed: last != 0}}
	}
	return result
}

func semanticObserveRPC(ctx context.Context) func() {
	if w := semanticWorkObserver(ctx); w != nil {
		w.phase.RPCObserved, w.phase.RPCStarted = true, true
		return func() { w.phase.RPCCompleted = true }
	}
	return func() {}
}

func semanticObserveRerankRPC(ctx context.Context, documents []string) func() {
	finish := semanticObserveRPC(ctx)
	var active *atomic.Int64
	var concurrent int64
	if state, ok := ctx.Value(semanticRPCContextKey{}).(semanticRPCContext); ok {
		active = &state.counters.rerankActive
		concurrent = active.Add(1)
	}
	if w := semanticWorkObserver(ctx); w != nil {
		unique := make(map[string]struct{}, len(documents))
		for _, doc := range documents {
			unique[doc] = struct{}{}
		}
		w.rerankDocuments = uint16(min(len(documents), math.MaxUint16))
		w.rerankUniqueDocuments = uint16(min(len(unique), math.MaxUint16))
		w.rerankConcurrentRPCs = uint8(min(concurrent, math.MaxUint8))
	}
	return func() {
		if active != nil {
			active.Add(-1)
		}
		finish()
	}
}

func semanticObserveTerminal(o *SemanticObservation, ctx context.Context, site string, phase *SemanticDependencyObservation, err error) {
	if o != nil && errors.Is(err, errSemanticDependencyBusy) {
		gate := phase.Gate
		if gate == "" {
			gate = "busy_unobserved"
		}
		o.Admission = SemanticAdmissionObservation{Site: site, Subgate: gate, Wait: phase.GateWait, Remaining: semanticObservedRemaining(ctx)}
	}
}
