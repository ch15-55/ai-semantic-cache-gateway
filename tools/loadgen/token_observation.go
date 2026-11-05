package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"hash"
	"math"
	"strconv"
	"unicode/utf8"
)

const verifiedTokenProfile = "visible-logprobs-bytes-v1"
const tokenObservationByteLimit = 4 << 20
const tokenObservationCountLimit = 1 << 20

type tokenObservationReport struct {
	Profile                 string   `json:"profile"`
	State                   string   `json:"state"`
	Reason                  string   `json:"reason"`
	TokenCountSource        string   `json:"token_count_source"`
	UsageCompletionTokens   *int     `json:"usage_completion_tokens"`
	VisibleLogprobTokens    int      `json:"visible_logprob_tokens"`
	ContentBytes            int64    `json:"content_bytes"`
	TokenBytes              int64    `json:"token_bytes"`
	ContentSHA256           string   `json:"content_sha256"`
	TokenBytesSHA256        string   `json:"token_bytes_sha256"`
	ContentEvents           int      `json:"content_events"`
	FirstContentEventTokens int      `json:"first_content_event_tokens"`
	TimingBasis             string   `json:"timing_basis"`
	TPOTMS                  *float64 `json:"tpot_ms"`
}
type tokenObserver struct {
	report              tokenObservationReport
	content, tokenBytes hash.Hash
	usagePrompt         *int
	blocked             string
}

func newTokenObserver(profile string) *tokenObserver {
	if profile != verifiedTokenProfile {
		return nil
	}
	return &tokenObserver{content: sha256.New(), tokenBytes: sha256.New(), report: tokenObservationReport{Profile: profile, State: "unavailable", TokenCountSource: "upstream_usage_verified_visible_logprobs", TimingBasis: "content_event_receive_estimate"}}
}
func (o *tokenObserver) reject(reason string) {
	if o != nil && o.blocked == "" {
		o.blocked = reason
	}
}
func nonemptyJSON(b json.RawMessage) bool {
	b = bytes.TrimSpace(b)
	return len(b) > 0 && !bytes.Equal(b, []byte("null")) && !bytes.Equal(b, []byte(`""`)) && !bytes.Equal(b, []byte("[]")) && !bytes.Equal(b, []byte("{}"))
}

// Optional observation runs after the frozen content clocks. It counts actual
// generated-token records, never SSE events or re-tokenized final text. Hashes
// prove byte coverage without retaining private real-model output.
func strictTokenJSON(b []byte) bool {
	if !utf8.Valid(b) {
		return false
	}
	for i := 0; i < len(b); i++ {
		if b[i] != '\\' {
			continue
		}
		if i+1 >= len(b) {
			return false
		}
		if b[i+1] != 'u' {
			i++
			continue
		}
		if i+6 > len(b) {
			return false
		}
		v, e := strconv.ParseUint(string(b[i+2:i+6]), 16, 16)
		if e != nil {
			return false
		}
		if v >= 0xD800 && v <= 0xDBFF {
			if i+12 > len(b) || string(b[i+6:i+8]) != "\\u" {
				return false
			}
			low, e := strconv.ParseUint(string(b[i+8:i+12]), 16, 16)
			if e != nil || low < 0xDC00 || low > 0xDFFF {
				return false
			}
			i += 11
		} else if v >= 0xDC00 && v <= 0xDFFF {
			return false
		} else {
			i += 5
		}
	}
	return true
}
func (o *tokenObserver) observe(payload []byte) {
	if o == nil || o.blocked != "" || bytes.Equal(payload, []byte("[DONE]")) {
		return
	}
	if len(payload) > tokenObservationByteLimit || !strictTokenJSON(payload) {
		o.reject("invalid_or_oversized_token_event")
		return
	}
	var event struct {
		Mock  json.RawMessage `json:"mock_diagnostic"`
		Usage *struct {
			Prompt     *int `json:"prompt_tokens"`
			Completion *int `json:"completion_tokens"`
			Details    *struct {
				Reasoning int `json:"reasoning_tokens"`
				Audio     int `json:"audio_tokens"`
				Accepted  int `json:"accepted_prediction_tokens"`
				Rejected  int `json:"rejected_prediction_tokens"`
			} `json:"completion_tokens_details"`
		} `json:"usage"`
		Choices []struct {
			Index        *int    `json:"index"`
			FinishReason *string `json:"finish_reason"`
			Delta        struct {
				Content          *string         `json:"content"`
				Reasoning        json.RawMessage `json:"reasoning"`
				ReasoningContent json.RawMessage `json:"reasoning_content"`
				ToolCalls        json.RawMessage `json:"tool_calls"`
				FunctionCall     json.RawMessage `json:"function_call"`
				Audio            json.RawMessage `json:"audio"`
				Refusal          json.RawMessage `json:"refusal"`
			} `json:"delta"`
			Logprobs *struct {
				Content []struct {
					Token string `json:"token"`
					Bytes []*int `json:"bytes"`
				} `json:"content"`
			} `json:"logprobs"`
		} `json:"choices"`
	}
	if json.Unmarshal(payload, &event) != nil {
		o.reject("invalid_token_event")
		return
	}
	if nonemptyJSON(event.Mock) {
		o.reject("mock_work_units")
		return
	}
	if event.Usage != nil {
		u := event.Usage
		if u.Prompt == nil || u.Completion == nil || *u.Prompt < 0 || *u.Completion < 0 || *u.Completion > tokenObservationCountLimit {
			o.reject("invalid_usage")
			return
		}
		if d := u.Details; d != nil {
			if d.Reasoning != 0 {
				o.reject("reasoning_tokens_present")
				return
			}
			if d.Audio != 0 {
				o.reject("audio_tokens_present")
				return
			}
			if d.Accepted != 0 || d.Rejected != 0 {
				o.reject("prediction_tokens_present")
				return
			}
		}
		if o.report.UsageCompletionTokens != nil && (*o.report.UsageCompletionTokens != *u.Completion || *o.usagePrompt != *u.Prompt) {
			o.reject("contradictory_usage")
			return
		}
		p, c := *u.Prompt, *u.Completion
		o.usagePrompt = &p
		o.report.UsageCompletionTokens = &c
	}
	if len(event.Choices) > 1 {
		o.reject("multiple_choices")
		return
	}
	if len(event.Choices) == 0 {
		return
	}
	choice := event.Choices[0]
	if choice.Index != nil && *choice.Index != 0 {
		o.reject("multiple_choices")
		return
	}
	if choice.FinishReason != nil && (*choice.FinishReason == "tool_calls" || *choice.FinishReason == "function_call") {
		o.reject("tool_tokens_present")
		return
	}
	d := choice.Delta
	if nonemptyJSON(d.Reasoning) || nonemptyJSON(d.ReasoningContent) {
		o.reject("reasoning_content_present")
		return
	}
	if nonemptyJSON(d.ToolCalls) || nonemptyJSON(d.FunctionCall) {
		o.reject("tool_tokens_present")
		return
	}
	if nonemptyJSON(d.Audio) {
		o.reject("audio_content_present")
		return
	}
	if nonemptyJSON(d.Refusal) {
		o.reject("refusal_content_present")
		return
	}
	count := 0
	eventTokenBytes := sha256.New()
	eventTokenSize := 0
	if choice.Logprobs != nil {
		for _, token := range choice.Logprobs.Content {
			if token.Token == "" || len(token.Bytes) == 0 {
				o.reject("missing_token_bytes")
				return
			}
			if o.report.VisibleLogprobTokens >= tokenObservationCountLimit {
				o.reject("token_observation_limit")
				return
			}
			b := make([]byte, len(token.Bytes))
			for i, v := range token.Bytes {
				if v == nil || *v < 0 || *v > 255 {
					o.reject("invalid_token_bytes")
					return
				}
				b[i] = byte(*v)
			}
			o.report.TokenBytes += int64(len(b))
			if o.report.TokenBytes > tokenObservationByteLimit {
				o.reject("token_observation_limit")
				return
			}
			_, _ = o.tokenBytes.Write(b)
			_, _ = eventTokenBytes.Write(b)
			eventTokenSize += len(b)
			o.report.VisibleLogprobTokens++
			count++
		}
	}
	if d.Content != nil && *d.Content != "" {
		b := []byte(*d.Content)
		if count == 0 {
			o.reject("missing_token_bytes")
			return
		}
		// A stream-wide hash alone cannot bind token records to content clocks:
		// delayed logprobs could otherwise qualify a different receive window.
		contentSum := sha256.Sum256(b)
		if eventTokenSize != len(b) || !bytes.Equal(eventTokenBytes.Sum(nil), contentSum[:]) {
			o.reject("token_bytes_mismatch")
			return
		}
		o.report.ContentBytes += int64(len(b))
		if o.report.ContentBytes > tokenObservationByteLimit {
			o.reject("token_observation_limit")
			return
		}
		_, _ = o.content.Write(b)
		if o.report.ContentEvents == 0 {
			o.report.FirstContentEventTokens = count
		}
		o.report.ContentEvents++
	} else if count > 0 {
		o.reject("unaligned_content_token_events")
	}
}

func (o *tokenObserver) finish(s Sample, stream bool) *tokenObservationReport {
	if o == nil {
		return nil
	}
	r := o.report
	r.ContentSHA256 = hex.EncodeToString(o.content.Sum(nil))
	r.TokenBytesSHA256 = hex.EncodeToString(o.tokenBytes.Sum(nil))
	reason := o.blocked
	switch {
	case !stream:
		reason = "non_streaming"
	case s.CacheState == "HIT" || s.CacheState == "MERGED":
		reason = "cache_replay"
	case s.MockDecodeDiagnostic:
		reason = "mock_work_units"
	case s.StatusCode != 200:
		reason = "http_error"
	case !s.ResponseComplete || s.Error != "":
		reason = "incomplete_response"
	}
	if reason == "" {
		switch {
		case r.UsageCompletionTokens == nil:
			reason = "missing_usage"
		case r.VisibleLogprobTokens == 0:
			reason = "missing_token_bytes"
		case r.ContentBytes == 0 || r.ContentBytes != r.TokenBytes || r.ContentSHA256 != r.TokenBytesSHA256:
			reason = "token_bytes_mismatch"
		case *r.UsageCompletionTokens != r.VisibleLogprobTokens:
			reason = "token_count_mismatch"
		case *r.UsageCompletionTokens <= 1:
			reason = "insufficient_tokens"
		case r.ContentEvents <= 1:
			reason = "single_content_event"
		case r.FirstContentEventTokens != 1:
			reason = "ambiguous_content_event_tokens"
		case !s.FirstContentObserved || s.LastContentElapsedNS <= s.FirstContentElapsedNS:
			reason = "unresolved_content_clock"
		}
	}
	if reason == "" && s.CompletionTokens != *r.UsageCompletionTokens {
		reason = "token_count_mismatch"
	}
	if reason != "" {
		r.Reason = reason
		return &r
	}
	// The stream measurement already used these content clocks and usage.
	// Verification qualifies that value; this observer only projects it.
	v := s.TPOTMS
	if v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		r.Reason = "unresolved_content_clock"
		return &r
	}
	r.State = "valid"
	r.TPOTMS = &v
	return &r
}
