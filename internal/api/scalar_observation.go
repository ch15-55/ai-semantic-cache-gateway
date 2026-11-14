// --- 模块边界声明 ---
// 模块: M11 接入层。仅记录有界、无正文的请求观测；不改变传输与取消。
// 接口文档: docs/interfaces/api.md
package api

import (
	"context"
	"net/http/httptrace"
	"sync"
	"time"

	"maas-smart-gateway/internal/registry"
)

const scalarObservationField = "_scalar_observation"

type scalarEvent struct {
	UnixNS    int64 `json:"unix_ns"`
	ElapsedNS int64 `json:"elapsed_ns"`
}

type scalarAttemptSnapshot struct {
	Capacity    *registry.CapacityDoSnapshot `json:"capacity,omitempty"`
	Dispatch    scalarEvent                  `json:"adapter_dispatch"`
	FirstWrite  *scalarEvent                 `json:"wrote_request_first"`
	LastWrite   *scalarEvent                 `json:"wrote_request_last"`
	Writes      int64                        `json:"wrote_request_count"`
	WriteErrors int64                        `json:"write_errors"`
}

type scalarSnapshot struct {
	CapacityChoices  []registry.CapacityChoiceSnapshot `json:"capacity_choices,omitempty"`
	CapacityUnknown  string                            `json:"capacity_unknown,omitempty"`
	Version          int                               `json:"v"`
	Attempts         []scalarAttemptSnapshot           `json:"attempts"`
	FirstVisible     *scalarEvent                      `json:"upstream_first_visible"`
	FirstFlush       *scalarEvent                      `json:"downstream_first_visible_flush_return"`
	ResponseTerminal *scalarEvent                      `json:"response_terminal"`
	TerminalKind     string                            `json:"response_terminal_kind"`
	Finalize         scalarEvent                       `json:"handler_finalize"`
}

// Request-local state can be shared by a live producer/subscriber. Transport
// callbacks own separate records; neither callbacks nor snapshots touch fields.
type scalarObservation struct {
	capacityEnabled                    bool
	capacityChoices                    [maxRetries + 1]*registry.CapacityAdmission
	capacityChoiceCount                int
	capacityUnknown                    string
	origin                             time.Time
	mu                                 sync.Mutex
	attempts                           [maxRetries + 1]*scalarAttemptObservation
	count                              int
	firstVisible, firstFlush, terminal time.Time
	terminalKind                       string
}

type scalarAttemptObservation struct {
	capacity                        *registry.CapacityDoSnapshot
	mu                              sync.Mutex
	dispatch, firstWrite, lastWrite time.Time
	writes, writeErrors             int64
}

func scalarObservationOf(fields map[string]any) *scalarObservation {
	o, _ := fields[scalarObservationField].(*scalarObservation)
	return o
}

func (o *scalarObservation) event(at time.Time) *scalarEvent {
	if at.IsZero() {
		return nil
	}
	return &scalarEvent{UnixNS: at.UnixNano(), ElapsedNS: at.Sub(o.origin).Nanoseconds()}
}

func (o *scalarObservation) attempt(ctx context.Context, at time.Time) context.Context {
	ctx, record := o.prepareAttempt(ctx)
	record(at)
	return ctx
}

// Build the final traced send context without publishing a dispatch. The
// handler commits this observation only on actual adapter callback entry.
func (o *scalarObservation) prepareAttempt(ctx context.Context, choice ...*registry.CapacityAdmission) (context.Context, func(time.Time)) {
	if o == nil {
		return ctx, func(time.Time) {}
	}
	a := &scalarAttemptObservation{}
	committed := false
	var entry *registry.CapacityDoEntry
	if o.capacityEnabled && len(choice) != 0 {
		entry = choice[0].PrepareDoEntry()
	}
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteRequest: a.wroteRequest}), func(at time.Time) {
		o.mu.Lock()
		defer o.mu.Unlock()
		current := a
		if o.capacityEnabled && committed {
			o.capacityUnknown = "duplicate_entry_notification"
			return
		}
		committed = true
		if o.capacityEnabled {
			current.capacity = entry.StartDo()
			if current.capacity == nil {
				current.capacity = &registry.CapacityDoSnapshot{Unknown: "missing_admission"}
			}
			current.capacity.AttemptInRequest = o.count + 1
			if o.count > 0 && current.capacity.Valid {
				current.capacity.Valid, current.capacity.Unknown = false, "retry_attempt"
			}
		}
		if o.count == len(o.attempts) {
			if o.capacityEnabled {
				o.capacityUnknown = "attempt_record_overflow"
			}
			return
		}
		current.dispatch = at
		o.attempts[o.count] = current
		o.count++
	}
}

// Choice records admission even when overlap/cancellation skips adapter.Do.
// The existing retry bound is also the capacity record bound.
func (o *scalarObservation) capacityChoice(choice *registry.CapacityAdmission) {
	if o == nil || !o.capacityEnabled || choice == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.capacityChoiceCount == len(o.capacityChoices) {
		o.capacityUnknown = "choice_record_overflow"
		return
	}
	o.capacityChoices[o.capacityChoiceCount] = choice
	o.capacityChoiceCount++
}

func (a *scalarAttemptObservation) wroteRequest(info httptrace.WroteRequestInfo) {
	at := time.Now()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.writes == 0 || at.Before(a.firstWrite) {
		a.firstWrite = at
	}
	if a.writes == 0 || at.After(a.lastWrite) {
		a.lastWrite = at
	}
	a.writes++
	if info.Err != nil {
		a.writeErrors++
	}
}

func (o *scalarObservation) visible(at time.Time) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.firstVisible.IsZero() {
		o.firstVisible = at
	}
}

func (o *scalarObservation) flushed(at time.Time) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.firstFlush.IsZero() {
		o.firstFlush = at
	}
}

func (o *scalarObservation) responseTerminal(at time.Time, kind string) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.terminal.IsZero() {
		o.terminal, o.terminalKind = at, kind
	}
}

// Snapshot contains only values and newly allocated event copies. Late
// transport callbacks cannot mutate a snapshot already handed to the logger.
func (o *scalarObservation) snapshot(at time.Time) scalarSnapshot {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := scalarSnapshot{Version: 1, Attempts: make([]scalarAttemptSnapshot, 0, o.count),
		FirstVisible: o.event(o.firstVisible), FirstFlush: o.event(o.firstFlush),
		ResponseTerminal: o.event(o.terminal), TerminalKind: o.terminalKind, Finalize: *o.event(at)}
	if o.capacityEnabled {
		out.CapacityUnknown = o.capacityUnknown
		for i, choice := range o.capacityChoices[:o.capacityChoiceCount] {
			v := choice.Snapshot()
			if i > 0 && v.Valid {
				v.Valid, v.Unknown = false, "retry_choice"
			}
			out.CapacityChoices = append(out.CapacityChoices, v)
		}
	}
	for _, a := range o.attempts[:o.count] {
		a.mu.Lock()
		var capacity *registry.CapacityDoSnapshot
		if a.capacity != nil {
			v := *a.capacity
			capacity = &v
		}
		out.Attempts = append(out.Attempts, scalarAttemptSnapshot{Dispatch: *o.event(a.dispatch), Capacity: capacity,
			FirstWrite: o.event(a.firstWrite), LastWrite: o.event(a.lastWrite), Writes: a.writes, WriteErrors: a.writeErrors})
		a.mu.Unlock()
	}
	return out
}
