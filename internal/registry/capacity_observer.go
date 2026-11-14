// --- Module boundary ---
// M4: bounded, passive capacity evidence; never consumed by routing scores.
// Contract: docs/interfaces/registry.md.
package registry

import (
	"crypto/rand"
	"encoding/hex"
	"sync"
	"sync/atomic"
	"time"
)

// CapacityIdentity is immutable for one registered backend incarnation.
// Epoch identifies both the registry and its monotonic clock origin.
type CapacityIdentity struct {
	Epoch        string `json:"epoch"`
	Model        string `json:"model"`
	BackendID    string `json:"backend_id"`
	BackendModel string `json:"backend_model"`
	Revision     string `json:"revision"`
	Generation   uint64 `json:"generation"`
}

// CapacityPoint brackets counters, not the remote exporter's sample instant.
type CapacityPoint struct {
	UnixNS    int64  `json:"unix_ns"`
	ElapsedNS int64  `json:"elapsed_ns"`
	Admitted  uint64 `json:"admitted"`
	DoStarted uint64 `json:"do_started"`
	Valid     bool   `json:"valid"`
	Unknown   string `json:"unknown,omitempty"`
}

type CapacitySample struct {
	Identity     CapacityIdentity `json:"identity"`
	Sequence     uint64           `json:"scrape_sequence"`
	Start        CapacityPoint    `json:"start"`
	Receive      CapacityPoint    `json:"receive"`
	Publish      CapacityPoint    `json:"publish"`
	Running      int64            `json:"running"`
	RunningValid bool             `json:"running_valid"`
	Queue        int64            `json:"queue"`
	QueueValid   bool             `json:"queue_valid"`
	Valid        bool             `json:"valid"`
	Unknown      string           `json:"unknown,omitempty"`
}

// CapacityObservation is copied with the same InstanceView as score inputs.
type CapacityObservation struct {
	Identity CapacityIdentity `json:"identity"`
	Captured CapacityPoint    `json:"captured"`
	Sample   CapacitySample   `json:"sample"`
}

type capacityClock struct {
	epoch   string
	origin  time.Time
	invalid atomic.Bool
}

type capacityLedger struct {
	mu                                  sync.Mutex
	clock                               *capacityClock
	identity                            CapacityIdentity
	admitted, doStarted, scrapeSequence uint64
	overflow, retired                   bool
	latest                              CapacitySample
}

func newCapacityClock(enabled bool) *capacityClock {
	if !enabled {
		return nil
	}
	c := &capacityClock{origin: time.Now()}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		c.invalid.Store(true)
	} else {
		c.epoch = hex.EncodeToString(b[:])
	}
	return c
}

func (c *capacityClock) newLedger(model, id, backend, revision string, generation uint64) *capacityLedger {
	if c == nil {
		return nil
	}
	if generation == 0 {
		c.invalid.Store(true)
	}
	l := &capacityLedger{clock: c, identity: CapacityIdentity{c.epoch, model, id, backend, revision, generation}}
	l.latest = CapacitySample{Identity: l.identity, Unknown: "missing_sample"}
	return l
}

func (r *Registry) CapacityObserverEnabled() bool { return r != nil && r.capacityClock != nil }

func (l *capacityLedger) pointLocked() CapacityPoint {
	at := time.Now()
	p := CapacityPoint{UnixNS: at.UnixNano(), ElapsedNS: at.Sub(l.clock.origin).Nanoseconds(), Admitted: l.admitted, DoStarted: l.doStarted, Valid: true}
	switch {
	case l.clock.invalid.Load() || l.identity.Epoch == "" || l.identity.Generation == 0:
		p.Valid, p.Unknown = false, "invalid_identity"
	case l.overflow:
		p.Valid, p.Unknown = false, "counter_overflow"
	case l.retired:
		p.Valid, p.Unknown = false, "retired_generation"
	case p.ElapsedNS < 0:
		p.Valid, p.Unknown = false, "invalid_clock"
	}
	return p
}

func (l *capacityLedger) incrementLocked(value *uint64) {
	if *value == ^uint64(0) {
		l.overflow = true
		return
	}
	*value++
}

func (l *capacityLedger) snapshot() *CapacityObservation {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return &CapacityObservation{Identity: l.identity, Captured: l.pointLocked(), Sample: l.latest}
}

func (l *capacityLedger) retire() {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.retired = true
	l.mu.Unlock()
}

// CapacityAdmission preserves the selected view. Its only mutable facts are
// monotonic admission/Do counters; it never rereads a newer sample by backend ID.
type CapacityAdmission struct {
	mu          sync.Mutex
	ledger      *capacityLedger
	observation CapacityObservation
	selected    CapacityPoint
	admitted    bool
	doCount     uint64
}

type CapacityChoiceSnapshot struct {
	Observation CapacityObservation `json:"observation"`
	Selected    CapacityPoint       `json:"selected"`
	DoCount     uint64              `json:"choice_do_count"`
	Valid       bool                `json:"valid"`
	Unknown     string              `json:"unknown,omitempty"`
}

type CapacityDoSnapshot struct {
	Identity         CapacityIdentity `json:"identity"`
	Selected         CapacityPoint    `json:"selected"`
	ActualDo         CapacityPoint    `json:"actual_do"`
	ChoiceDoOrdinal  uint64           `json:"choice_do_ordinal"`
	AttemptInRequest int              `json:"attempt_in_request"`
	Valid            bool             `json:"valid"`
	Unknown          string           `json:"unknown,omitempty"`
}

// CapacityDoEntry belongs to exactly one prepared adapter entry/trace. Repeated
// notification is idempotent; a separate real Do must prepare a separate entry.
type CapacityDoEntry struct {
	once      sync.Once
	admission *CapacityAdmission
	result    CapacityDoSnapshot
}

func (a *CapacityAdmission) PrepareDoEntry() *CapacityDoEntry {
	if a == nil {
		return nil
	}
	return &CapacityDoEntry{admission: a}
}

func (entry *CapacityDoEntry) StartDo() *CapacityDoSnapshot {
	if entry == nil {
		return nil
	}
	entry.once.Do(func() { entry.result = *entry.admission.startDo() })
	result := entry.result
	return &result
}

func (v InstanceView) PrepareCapacityAdmission() *CapacityAdmission {
	if v.capacityLedger == nil || v.Capacity == nil {
		return nil
	}
	return &CapacityAdmission{ledger: v.capacityLedger, observation: *v.Capacity}
}

// Admit is called ONLY after successful atomic M7 reservation, under its lock.
// Cancelled/no-Do choices remain admitted; this is not a running-work counter.
func (a *CapacityAdmission) Admit() {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.admitted {
		return
	}
	l := a.ledger
	l.mu.Lock()
	defer l.mu.Unlock()
	l.incrementLocked(&l.admitted)
	a.selected, a.admitted = l.pointLocked(), true
}

func (a *CapacityAdmission) Snapshot() CapacityChoiceSnapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := CapacityChoiceSnapshot{Observation: a.observation, Selected: a.selected, DoCount: a.doCount, Valid: a.admitted && a.selected.Valid}
	switch {
	case !a.admitted:
		out.Valid, out.Unknown = false, "missing_admission"
	case !a.selected.Valid:
		out.Valid, out.Unknown = false, a.selected.Unknown
	case a.doCount == 0:
		out.Valid, out.Unknown = false, "no_do"
	case a.doCount > 1:
		out.Valid, out.Unknown = false, "multiple_do_same_choice"
	}
	return out
}

// startDo counts a new actual-entry identity, including errors/cancellation.
// Only CapacityDoEntry.StartDo can call it, once per independent prepared trace.
func (a *CapacityAdmission) startDo() *CapacityDoSnapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	l := a.ledger
	l.mu.Lock()
	defer l.mu.Unlock()
	l.incrementLocked(&l.doStarted)
	l.incrementLocked(&a.doCount)
	out := &CapacityDoSnapshot{Identity: a.observation.Identity, Selected: a.selected, ActualDo: l.pointLocked(), ChoiceDoOrdinal: a.doCount, Valid: true}
	switch {
	case !a.admitted:
		out.Valid, out.Unknown = false, "missing_admission"
	case !a.selected.Valid:
		out.Valid, out.Unknown = false, a.selected.Unknown
	case !out.ActualDo.Valid:
		out.Valid, out.Unknown = false, out.ActualDo.Unknown
	case a.doCount != 1:
		out.Valid, out.Unknown = false, "multiple_do_same_choice"
	}
	return out
}

// CapacityScrape spans the SAME metrics HTTP request already used by M5.
// No timestamps claim to be the backend's internal export instant.
type CapacityScrape struct {
	mu                 sync.Mutex
	ledger             *capacityLedger
	sample             CapacitySample
	received, finished bool
}

func (v InstanceView) BeginCapacityScrape() *CapacityScrape {
	l := v.capacityLedger
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.incrementLocked(&l.scrapeSequence)
	return &CapacityScrape{ledger: l, sample: CapacitySample{Identity: l.identity, Sequence: l.scrapeSequence, Start: l.pointLocked()}}
}

// Received means the complete primary HTTP body is available, before parsing.
func (s *CapacityScrape) Received() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.received || s.finished {
		return
	}
	s.ledger.mu.Lock()
	s.sample.Receive = s.ledger.pointLocked()
	s.ledger.mu.Unlock()
	s.received = true
}

// Fail is safe to defer. A late failed scrape cannot replace a newer result.
func (s *CapacityScrape) Fail() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished {
		return
	}
	l := s.ledger
	l.mu.Lock()
	defer l.mu.Unlock()
	s.finished = true
	s.sample.Publish, s.sample.Unknown = l.pointLocked(), "scrape_failed"
	if s.sample.Sequence > l.latest.Sequence {
		l.latest = s.sample
	}
}

// Called with Instance.mu held, immediately after the legacy metrics update.
func (in *Instance) publishCapacityLocked(m BackendMetrics, s *CapacityScrape) {
	l := in.capacityLedger
	if l == nil {
		return
	}
	if s == nil {
		l.mu.Lock()
		l.latest.Valid, l.latest.Unknown = false, "missing_scrape_metadata"
		l.mu.Unlock()
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished {
		return
	}
	s.finished = true
	l.mu.Lock()
	defer l.mu.Unlock()
	if s.ledger != l {
		l.latest.Valid, l.latest.Unknown = false, "generation_mismatch"
		return
	}
	sample := s.sample
	sample.Publish = l.pointLocked()
	sample.Running, sample.RunningValid = m.Running.Value, m.Running.Valid
	sample.Queue, sample.QueueValid = m.Waiting.Value, m.Waiting.Valid
	sample.Valid = true
	switch {
	case sample.Sequence <= l.latest.Sequence:
		l.latest.Valid, l.latest.Unknown = false, "out_of_order_publication"
		return
	case !sample.Start.Valid:
		sample.Valid, sample.Unknown = false, sample.Start.Unknown
	case !s.received:
		sample.Valid, sample.Unknown = false, "missing_receive"
	case !sample.Receive.Valid:
		sample.Valid, sample.Unknown = false, sample.Receive.Unknown
	case !sample.Publish.Valid:
		sample.Valid, sample.Unknown = false, sample.Publish.Unknown
	case sample.Start.ElapsedNS > sample.Receive.ElapsedNS || sample.Receive.ElapsedNS > sample.Publish.ElapsedNS:
		sample.Valid, sample.Unknown = false, "invalid_interval"
	case !sample.QueueValid || !sample.RunningValid:
		sample.Valid, sample.Unknown = false, "missing_capacity_metric"
	case sample.Queue < 0 || sample.Running < 0:
		sample.Valid, sample.Unknown = false, "invalid_capacity_metric"
	}
	l.latest = sample
}

func (in *Instance) retireCapacity() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.capacityLedger.retire()
}
