package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

func capacityAPIRegistry() *registry.Registry {
	return registry.New(&config.Config{Models: []config.ModelConfig{{Name: "model", BackendModel: "backend", MaxContext: 32768,
		Endpoints: []config.EndpointConfig{{ID: "node", URL: "http://node", Weight: 1}}}}}, registry.Options{CapacityObserverEnabled: true})
}

func capacityAPIChoice() *registry.CapacityAdmission {
	r := capacityAPIRegistry()
	a := r.Get("node").Snapshot().PrepareCapacityAdmission()
	a.Admit()
	return a
}

func TestCapacityObserverScalarNoDoRetryMissingAndFrozen(t *testing.T) {
	o := &scalarObservation{origin: time.Now(), capacityEnabled: true}
	first := capacityAPIChoice()
	o.capacityChoice(first)
	_, skipped := o.prepareAttempt(context.Background(), first)
	_ = skipped // cancellation/overlap skip never calls this callback
	before := o.snapshot(time.Now())
	if len(before.Attempts) != 0 || len(before.CapacityChoices) != 1 || before.CapacityChoices[0].Unknown != "no_do" {
		t.Fatal("prepare recorded a Do")
	}
	encoded, _ := json.Marshal(before)
	_, actual := o.prepareAttempt(context.Background(), first)
	actual(time.Now())
	second := capacityAPIChoice()
	o.capacityChoice(second)
	_, retry := o.prepareAttempt(context.Background(), second)
	retry(time.Now())
	after := o.snapshot(time.Now())
	if !after.Attempts[0].Capacity.Valid || after.Attempts[0].Capacity.AttemptInRequest != 1 || after.Attempts[1].Capacity.Unknown != "retry_attempt" || after.CapacityChoices[1].Unknown != "retry_choice" {
		t.Fatalf("attempts lost choice identity: %+v", after)
	}
	again, _ := json.Marshal(before)
	if string(encoded) != string(again) {
		t.Fatal("future Do mutated published noDo snapshot")
	}
	missing := &scalarObservation{origin: time.Now(), capacityEnabled: true}
	_, call := missing.prepareAttempt(context.Background())
	call(time.Now())
	if missing.snapshot(time.Now()).Attempts[0].Capacity.Unknown != "missing_admission" {
		t.Fatal("missing admission treated as zero")
	}
}

func TestCapacityObserverScalarOffAndBounds(t *testing.T) {
	off := &scalarObservation{origin: time.Now()}
	_, call := off.prepareAttempt(context.Background())
	call(time.Now())
	b, _ := json.Marshal(off.snapshot(time.Now()))
	if strings.Contains(string(b), "capacity") {
		t.Fatal("default log schema changed")
	}
	o := &scalarObservation{origin: time.Now(), capacityEnabled: true}
	a := capacityAPIChoice()
	adapter := &capacityHandlerAdapter{}
	for i := 0; i < maxRetries+3; i++ {
		o.capacityChoice(a)
		ctx, call := o.prepareAttempt(context.Background(), a)
		call(time.Now())
		_, _ = adapter.Do(ctx, "node", "http://node", nil, false)
	}
	s := o.snapshot(time.Now())
	if len(s.Attempts) != maxRetries+1 || len(s.CapacityChoices) != maxRetries+1 || s.CapacityUnknown != "attempt_record_overflow" || a.Snapshot().DoCount != uint64(maxRetries+3) || adapter.calls != maxRetries+3 {
		t.Fatal("bounded logger lost actual Do counts")
	}
}

func TestCapacityObserverDuplicateNotificationAndIndependentRealEntries(t *testing.T) {
	r := capacityAPIRegistry()
	in := r.Get("node")
	o := &scalarObservation{origin: time.Now(), capacityEnabled: true}
	a := in.Snapshot().PrepareCapacityAdmission()
	a.Admit()
	o.capacityChoice(a)
	ctx, callback := o.prepareAttempt(context.Background(), a)
	adapter := &capacityHandlerAdapter{writeEvents: 1}
	callback(time.Now())
	_, _ = adapter.Do(ctx, "node", "http://node", nil, false)
	first := o.snapshot(time.Now())
	callback(time.Now())
	duplicate := o.snapshot(time.Now())
	if len(duplicate.Attempts) != 1 || duplicate.CapacityUnknown != "duplicate_entry_notification" || a.Snapshot().DoCount != 1 {
		t.Fatal("duplicate notification polluted actual Do denominator")
	}
	probe := in.Snapshot().BeginCapacityScrape()
	probe.Received()
	in.UpdateMetricsObserved(registry.BackendMetrics{Running: registry.Some(int64(0)), Waiting: registry.Some(int64(0))}, probe)
	if sample := in.Snapshot().Capacity.Sample; sample.Start.DoStarted != 1 || sample.Publish.DoStarted != 1 {
		t.Fatal("duplicate notification polluted the next shared sample")
	}
	secondCtx, secondCall := o.prepareAttempt(context.Background(), a)
	secondCall(time.Now())
	_, _ = adapter.Do(secondCtx, "node", "http://node", nil, false)
	second := o.snapshot(time.Now())
	if adapter.calls != 2 || len(second.Attempts) != 2 || second.Attempts[0].Capacity.ChoiceDoOrdinal != 1 || second.Attempts[1].Capacity.ChoiceDoOrdinal != 2 || second.Attempts[0].Writes != 1 || second.Attempts[1].Writes != 1 || a.Snapshot().DoCount != 2 || second.Attempts[1].Capacity.Valid || second.Attempts[1].Capacity.Unknown != "multiple_do_same_choice" {
		t.Fatal("independent actual entries/transport traces conflated")
	}
	if first.Attempts[0].Capacity.ActualDo.DoStarted != 1 {
		t.Fatal("late duplicate mutated copied first attempt")
	}
	probe = in.Snapshot().BeginCapacityScrape()
	probe.Received()
	in.UpdateMetricsObserved(registry.BackendMetrics{Running: registry.Some(int64(0)), Waiting: registry.Some(int64(0))}, probe)
	view := in.Snapshot()
	nextChoice := view.PrepareCapacityAdmission()
	nextChoice.Admit()
	next := &scalarObservation{origin: time.Now(), capacityEnabled: true}
	next.capacityChoice(nextChoice)
	_, notCalled := next.prepareAttempt(context.Background(), nextChoice)
	_ = notCalled
	nextSnapshot := next.snapshot(time.Now())
	if view.Capacity.Sample.Publish.DoStarted != 2 || nextChoice.Snapshot().Selected.DoStarted != 2 || in.Snapshot().Capacity.Captured.DoStarted != 2 || len(nextSnapshot.Attempts) != 0 || nextSnapshot.CapacityChoices[0].Unknown != "no_do" || adapter.calls != 2 {
		t.Fatal("next request/prepare changed shared actual Do baseline")
	}
}

type capacityHandlerAdapter struct {
	scalarStaticAdapter
	calls       int
	writeEvents int
	writeError  bool
	doError     error
}

func (a *capacityHandlerAdapter) Do(ctx context.Context, id, url string, body []byte, stream bool) (*backend.Response, error) {
	a.calls++
	trace := httptrace.ContextClientTrace(ctx)
	if trace != nil && trace.WroteRequest != nil {
		for i := 0; i < a.writeEvents; i++ {
			info := httptrace.WroteRequestInfo{}
			if a.writeError && i == a.writeEvents-1 {
				info.Err = errors.New("fixture write failure")
			}
			trace.WroteRequest(info)
		}
	}
	if a.doError != nil {
		return nil, a.doError
	}
	return a.scalarStaticAdapter.Do(ctx, id, url, body, stream)
}

func TestCapacityObserverRealHandlerOffOnWithoutLegacyObservation(t *testing.T) {
	var response string
	for _, enabled := range []bool{false, true} {
		name := "OFF"
		if enabled {
			name = "ON"
		}
		t.Run(name, func(t *testing.T) {
			cfg := &config.Config{Models: []config.ModelConfig{{Name: "m1", BackendModel: "backend", MaxContext: 32768,
				Endpoints: []config.EndpointConfig{{ID: "node", URL: "http://node", Weight: 1}}}}}
			cfg.Auth.APIKeys = []string{"sk-test"}
			logDecisions := false
			cfg.Routing.LogDecisions = &logDecisions
			cfg.Routing.CapacityObserver.Enabled = enabled
			r := registry.New(cfg, registry.Options{CapacityObserverEnabled: cfg.Routing.CapacityObserver.Enabled})
			in := r.Get("node")
			in.ForceHealthy()
			scrape := in.Snapshot().BeginCapacityScrape()
			scrape.Received()
			in.UpdateMetricsObserved(registry.BackendMetrics{Running: registry.Some(int64(0)), Waiting: registry.Some(int64(0))}, scrape)
			sched, err := routing.NewScheduler(routing.DefaultConfig(), r, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(sched.Close)
			adapter := &capacityHandlerAdapter{}
			s := New(cfg, nil, adapter, routing.NewWeightedRoundRobin())
			s.EnableScheduler(r, sched, registry.BreakerConfig{FailureThreshold: 3, SuccessThreshold: 2})
			var log bytes.Buffer
			s.log = accesslog.New(&log, accesslog.LevelInfo)
			request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(chatBody))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer sk-test")
			writer := httptest.NewRecorder()
			s.Handler().ServeHTTP(writer, request)
			if writer.Code != http.StatusOK || adapter.calls != 1 || s.phaseStats != nil {
				t.Fatalf("handler/legacy observer changed: status=%d calls=%d", writer.Code, adapter.calls)
			}
			if enabled && response != writer.Body.String() {
				t.Fatal("observer changed actual handler response")
			}
			response = writer.Body.String()
			account := in.Snapshot()
			if account.Total != 1 || account.Failures != 0 || account.Signals.Concurrency != 0 || account.Signals.TokensInflight != 0 {
				t.Fatalf("request account changed: %+v", account)
			}
			var record scalarAccessRecord
			requests := 0
			for _, line := range bytes.Split(log.Bytes(), []byte{'\n'}) {
				if len(line) == 0 {
					continue
				}
				var item scalarAccessRecord
				if err := json.Unmarshal(line, &item); err != nil {
					t.Fatal(err)
				}
				if item.Message == "request" {
					record = item
					requests++
				}
			}
			if requests != 1 {
				t.Fatal("expected exactly one access record")
			}
			if !enabled {
				if record.Observation != nil || bytes.Contains(log.Bytes(), []byte("\"capacity_choices\"")) {
					t.Fatal("OFF emitted observer data")
				}
				return
			}
			o := record.Observation
			if o == nil || len(o.CapacityChoices) != 1 || len(o.Attempts) != 1 || o.Attempts[0].Capacity == nil {
				t.Fatal("ON handler failed to wire capacity evidence")
			}
			choice, actual := o.CapacityChoices[0], o.Attempts[0].Capacity
			if !choice.Valid || !choice.Observation.Sample.Valid || !actual.Valid || actual.Identity != choice.Observation.Identity || actual.Identity != choice.Observation.Sample.Identity || actual.Selected != choice.Selected || choice.Selected.Admitted != 1 || actual.ActualDo.DoStarted != 1 || choice.Observation.Sample.Publish.DoStarted != 0 {
				t.Fatalf("handler binding incomplete: choice=%+v actual=%+v", choice, actual)
			}
			if record.HandlerEnter != 0 || bytes.Contains(log.Bytes(), []byte("\"route_decision_evidence\"")) || bytes.Contains(log.Bytes(), []byte("\"semantic_observation\"")) {
				t.Fatal("capacity-only enabled phase/log fields in this no-cache fixture")
			}
		})
	}
}

func TestCapacityObserverTraceNotificationsDoNotCountDo(t *testing.T) {
	for _, fail := range []bool{false, true} {
		name := "Success"
		if fail {
			name = "AdapterError"
		}
		t.Run(name, func(t *testing.T) {
			r := capacityAPIRegistry()
			in := r.Get("node")
			a := in.Snapshot().PrepareCapacityAdmission()
			a.Admit()
			o := &scalarObservation{origin: time.Now(), capacityEnabled: true}
			o.capacityChoice(a)
			ctx, record := o.prepareAttempt(context.Background(), a)
			trace := httptrace.ContextClientTrace(ctx)
			trace.WroteRequest(httptrace.WroteRequestInfo{}) // deliberate pre-commit fault notification
			if a.Snapshot().DoCount != 0 || in.Snapshot().Capacity.Captured.DoStarted != 0 || len(o.snapshot(time.Now()).Attempts) != 0 {
				t.Fatal("trace/prepare manufactured Do")
			}
			adapter := &capacityHandlerAdapter{writeEvents: 2, writeError: true}
			if fail {
				adapter.doError = errors.New("fixture adapter failure")
			}
			record(time.Now())
			_, err := adapter.Do(ctx, "node", "http://node", nil, false)
			if (err != nil) != fail {
				t.Fatal("adapter oracle did not exercise expected result")
			}
			frozen := o.snapshot(time.Now())
			if adapter.calls != 1 || a.Snapshot().DoCount != 1 || in.Snapshot().Capacity.Captured.DoStarted != 1 || len(frozen.Attempts) != 1 || frozen.Attempts[0].Writes != 3 || frozen.Attempts[0].WriteErrors != 1 {
				t.Fatal("write attempts/error confused with logical Do")
			}
			before, _ := json.Marshal(frozen)
			trace.WroteRequest(httptrace.WroteRequestInfo{})
			after, _ := json.Marshal(frozen)
			if !bytes.Equal(before, after) || o.snapshot(time.Now()).Attempts[0].Writes != 4 || in.Snapshot().Capacity.Captured.DoStarted != 1 {
				t.Fatal("late trace changed frozen snapshot or shared Do")
			}
		})
	}
}

func TestCapacityObserverParentTraceCanReenterSnapshot(t *testing.T) {
	r := capacityAPIRegistry()
	a := r.Get("node").Snapshot().PrepareCapacityAdmission()
	a.Admit()
	o := &scalarObservation{origin: time.Now(), capacityEnabled: true}
	o.capacityChoice(a)
	parentCalls := 0
	parent := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) {
		parentCalls++
		_ = o.snapshot(time.Now())
	}})
	ctx, record := o.prepareAttempt(parent, a)
	adapter := &capacityHandlerAdapter{writeEvents: 1}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		record(time.Now())
		_, _ = adapter.Do(ctx, "node", "http://node", nil, false)
	}()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("fixture watchdog: parent trace reentry blocked")
	}
	if parentCalls != 1 || adapter.calls != 1 || a.Snapshot().DoCount != 1 || o.snapshot(time.Now()).Attempts[0].Writes != 1 {
		t.Fatal("parent trace or actual-entry oracle missing")
	}
}

func BenchmarkCapacityObserverScalar(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		name := "OFF"
		if enabled {
			name = "ON"
		}
		b.Run(name, func(b *testing.B) {
			r := registry.New(&config.Config{Models: []config.ModelConfig{{Name: "model", BackendModel: "backend", MaxContext: 32768,
				Endpoints: []config.EndpointConfig{{ID: "node", URL: "http://node", Weight: 1}}}}}, registry.Options{CapacityObserverEnabled: enabled})
			ctx := context.Background()
			var bytes int64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				o := &scalarObservation{origin: time.Now(), capacityEnabled: enabled}
				a := r.Get("node").Snapshot().PrepareCapacityAdmission()
				a.Admit()
				o.capacityChoice(a)
				_, callback := o.prepareAttempt(ctx, a)
				callback(time.Now())
				encoded, err := json.Marshal(o.snapshot(time.Now()))
				if err != nil {
					b.Fatal(err)
				}
				bytes += int64(len(encoded))
			}
			b.ReportMetric(float64(bytes)/float64(b.N), "logbytes/op")
		})
	}
}
