package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	reasoningTTFTHeader = "X-RouteCache-Reasoning-TTFT-MS"
	contentTTFTHeader   = "X-RouteCache-Content-TTFT-MS"
)

func omitReplayReasoning(r *http.Request) bool {
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("X-RouteCache-Include-Reasoning")), "false")
}

type reasoningTiming struct {
	data           sseDataLines
	dropEvent      bool
	firstReasoning time.Time
	firstContent   time.Time
}

func (t *reasoningTiming) observeLine(line []byte) {
	if t == nil || !t.firstReasoning.IsZero() && !t.firstContent.IsZero() {
		return
	}
	line = bytes.TrimSuffix(line, []byte{'\n'})
	if t.dropEvent {
		if len(bytes.TrimSuffix(line, []byte{'\r'})) == 0 {
			t.dropEvent = false
		}
		return
	}
	data, err := t.data.line(line, 1<<20)
	if err != nil {
		t.data = nil
		t.dropEvent = true
		return
	}
	if len(data) > 0 {
		t.observeJSON(data, time.Now())
	}
}

func (t *reasoningTiming) observeJSON(raw []byte, at time.Time) {
	var event protocolChatEnvelope
	if json.Unmarshal(raw, &event) != nil {
		return
	}
	for _, choice := range event.Choices {
		t.observeTracks(choice.Delta, at)
		t.observeTracks(choice.Message, at)
	}
}

func (t *reasoningTiming) observeTracks(value *protocolChatTracks, at time.Time) {
	if value == nil {
		return
	}
	if t.firstReasoning.IsZero() && value.Reasoning != "" {
		t.firstReasoning = at
	}
	if t.firstContent.IsZero() && value.Content != "" {
		t.firstContent = at
	}
}

func (s *Server) beginReasoningStream(w http.ResponseWriter) *reasoningTiming {
	if !s.cfg.Load().Metrics.ReasoningTTFTEnabled {
		return nil
	}
	w.Header().Add("Trailer", reasoningTTFTHeader)
	w.Header().Add("Trailer", contentTTFTHeader)
	return &reasoningTiming{}
}

func (s *Server) observeNonstreamReasoning(call chatIngress, body []byte) {
	if !call.cfg.Metrics.ReasoningTTFTEnabled {
		return
	}
	var timing reasoningTiming
	timing.observeJSON(body, time.Now())
	s.publishReasoningTiming(call.w, call.fields, call.start, &timing)
}

func (s *Server) publishReasoningTiming(w http.ResponseWriter, fields map[string]any, start time.Time, timing *reasoningTiming) {
	if timing == nil {
		return
	}
	model, _ := fields["model"].(string)
	for _, track := range []struct {
		at            time.Time
		field, header string
		reasoning     bool
	}{
		{timing.firstReasoning, "first_reasoning_ttft_ms", reasoningTTFTHeader, true},
		{timing.firstContent, "first_content_ttft_ms", contentTTFTHeader, false},
	} {
		if track.at.IsZero() {
			continue
		}
		elapsed := track.at.Sub(start)
		ms := float64(elapsed) / float64(time.Millisecond)
		fields[track.field] = ms
		w.Header().Set(track.header, strconv.FormatFloat(ms, 'f', 3, 64))
		s.metrics.ObserveReasoningTTFT(model, track.reasoning, elapsed)
	}
}
