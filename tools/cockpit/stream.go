package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"maas-smart-gateway/internal/api"
)

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func requestPayload(model, system, prompt string, maxTokens int, stream bool) []byte {
	msgs := make([]chatMessage, 0, 2)
	if system != "" {
		msgs = append(msgs, chatMessage{"system", system})
	}
	msgs = append(msgs, chatMessage{"user", prompt})
	b, _ := json.Marshal(chatPayload(model, msgs, maxTokens, stream))
	return b
}

func chatPayload(model string, msgs []chatMessage, maxTokens int, stream bool) map[string]any {
	body := map[string]any{
		"model": model, "messages": msgs, "stream": stream, "max_tokens": maxTokens, "temperature": 0,
		"chat_template_kwargs": map[string]bool{"enable_thinking": false},
	}
	if stream {
		body["stream_options"] = map[string]bool{"include_usage": true}
	}
	return body
}

func digest(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

type chatHeaders struct {
	RequestID     string `json:"request_id,omitempty"`
	CacheStatus   string `json:"cache_status,omitempty"`
	CacheLayer    string `json:"cache_layer,omitempty"`
	CacheOutcome  string `json:"cache_outcome,omitempty"`
	BackendID     string `json:"backend_id,omitempty"`
	RouteStrategy string `json:"route_strategy,omitempty"`
	SemanticMS    string `json:"semantic_query_ms,omitempty"`
}

func responseHeaders(h http.Header) chatHeaders {
	return chatHeaders{
		RequestID: h.Get("X-Request-Id"), CacheStatus: h.Get("X-Cache-Status"),
		CacheLayer: h.Get("X-Cache-Layer"), CacheOutcome: h.Get("X-Cache-Outcome"),
		BackendID: h.Get("X-Backend-Id"), RouteStrategy: h.Get("X-Route-Strategy"),
		SemanticMS: h.Get("X-Semantic-Query-Ms"),
	}
}

func (h chatHeaders) safe(mask *redactor) chatHeaders {
	return chatHeaders{
		mask.text(h.RequestID), mask.text(h.CacheStatus), mask.text(h.CacheLayer), mask.text(h.CacheOutcome),
		mask.text(h.BackendID), mask.text(h.RouteStrategy), mask.text(h.SemanticMS),
	}
}

func (h chatHeaders) pureOrigin() bool {
	return h.BackendID != "" && (h.CacheStatus == "MISS" || h.CacheStatus == "BYPASS" || h.CacheStatus == "DISABLED")
}

type streamSample struct {
	Status int `json:"http_status"`
	chatHeaders
	TTFT         *float64 `json:"ttft_ms"`
	Last         *float64 `json:"last_visible_ms"`
	TPOT         *float64 `json:"tpot_ms"`
	Tokens       int      `json:"completion_tokens"`
	PromptTokens int      `json:"prompt_tokens,omitempty"`
	Finish       string   `json:"finish_reason,omitempty"`
	Done         bool     `json:"done"`
	OK           bool     `json:"ok"`
	Reason       string   `json:"tpot_reason"`
	Duration     float64  `json:"elapsed_ms"`
}

type upstreamChunk struct {
	Choices []struct {
		Index  int    `json:"index"`
		Finish string `json:"finish_reason"`
		Delta  struct {
			Content          string            `json:"content"`
			Reasoning        string            `json:"reasoning"`
			ReasoningContent string            `json:"reasoning_content"`
			Tools            []json.RawMessage `json:"tool_calls"`
			Function         json.RawMessage   `json:"function_call"`
		} `json:"delta"`
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
	Usage *struct {
		Prompt     int `json:"prompt_tokens"`
		Completion int `json:"completion_tokens"`
	} `json:"usage"`
	Error json.RawMessage `json:"error"`
}

func reported(value json.RawMessage) bool {
	return len(value) > 0 && !bytes.Equal(value, []byte("null"))
}

type streamCallbacks struct {
	tier    string
	headers func(int, chatHeaders)
	content func(string)
}

func upstream(ctx context.Context, client *http.Client, url, key string, body []byte, stream bool, cb streamCallbacks) (s streamSample) {
	start := time.Now()
	defer func() { s.Duration = elapsed(start) }()
	req, err := http.NewRequestWithContext(ctx, "POST", url+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		s.Reason = "invalid_request"
		return
	}
	authorized(req, key)
	if cb.tier != "" {
		req.Header.Set("X-RouteCache-Tier", cb.tier)
	}
	req.Header.Set("Content-Type", "application/json")
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	}
	resp, err := client.Do(req)
	if err != nil {
		switch ctx.Err() {
		case context.Canceled:
			s.Reason = "canceled"
		case context.DeadlineExceeded:
			s.Reason = "timeout"
		default:
			s.Reason = "transport"
		}
		return
	}
	defer resp.Body.Close()
	s.Status, s.chatHeaders = resp.StatusCode, responseHeaders(resp.Header)
	if cb.headers != nil {
		cb.headers(s.Status, s.chatHeaders)
	}
	if resp.StatusCode != 200 {
		s.Reason = "http_status"
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return
	}
	if !stream {
		var payload upstreamChunk
		if json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&payload) != nil || reported(payload.Error) || len(payload.Choices) == 0 {
			s.Reason = "invalid_response"
			return
		}
		s.OK = true
		s.Reason = "non_stream"
		s.Finish = payload.Choices[0].Finish
		if payload.Usage != nil {
			s.PromptTokens = payload.Usage.Prompt
			s.Tokens = payload.Usage.Completion
		}
		if cb.content != nil {
			cb.content(payload.Choices[0].Message.Content)
		}
		return
	}
	if !strings.HasPrefix(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		s.Reason = "non_sse_response"
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return
	}
	var first, last time.Time
	usesOtherChannels := false
	var parseError string
	scan := bufio.NewScanner(io.LimitReader(resp.Body, 24<<20))
	scan.Buffer(make([]byte, 16<<10), 2<<20)
	var data []byte
	for scan.Scan() {
		line := scan.Bytes()
		if len(line) != 0 {
			if value, ok := bytes.CutPrefix(line, []byte("data:")); ok {
				if len(data) > 0 {
					data = append(data, '\n')
				}
				data = append(data, bytes.TrimPrefix(value, []byte(" "))...)
				if len(data) > 2<<20 {
					parseError = "invalid_sse"
					break
				}
			}
			continue
		}
		if len(data) == 0 {
			continue
		}
		event := bytes.TrimSpace(data)
		if bytes.Equal(event, []byte("[DONE]")) {
			s.Done = true
			break
		}
		var chunk upstreamChunk
		err := json.Unmarshal(event, &chunk)
		data = data[:0]
		if err != nil || event[0] != '{' {
			parseError = "invalid_sse"
			break
		}
		if reported(chunk.Error) {
			parseError = "upstream_error"
			break
		}
		if chunk.Usage != nil {
			s.Tokens = chunk.Usage.Completion
		}
		for _, choice := range chunk.Choices {
			if choice.Index != 0 {
				usesOtherChannels = true
				continue
			}
			d := choice.Delta
			usesOtherChannels = usesOtherChannels || d.Reasoning != "" || d.ReasoningContent != "" || len(d.Tools) > 0 || reported(d.Function)
			if d.Content != "" {
				now := time.Now()
				if first.IsZero() && strings.TrimSpace(d.Content) != "" {
					first = now
				}
				if !first.IsZero() {
					last = now
				}
				if cb.content != nil {
					cb.content(d.Content)
				}
			}
			if choice.Finish != "" {
				s.Finish = choice.Finish
			}
		}
	}
	if !first.IsZero() {
		s.TTFT = finite(float64(first.Sub(start).Microseconds()) / 1000)
		s.Last = finite(float64(last.Sub(start).Microseconds()) / 1000)
	}
	s.OK = s.Done && parseError == "" && (s.Finish == "stop" || s.Finish == "length") && s.TTFT != nil && !usesOtherChannels
	switch {
	case parseError != "":
		s.Reason = parseError
	case !s.Done && ctx.Err() == context.Canceled:
		s.Reason = "canceled"
	case !s.Done && ctx.Err() == context.DeadlineExceeded:
		s.Reason = "timeout"
	case !s.Done:
		s.Reason = "missing_done"
	case usesOtherChannels:
		s.Reason = "reasoning_or_tools"
	case s.Finish != "stop" && s.Finish != "length":
		s.Reason = "invalid_finish"
	case first.IsZero():
		s.Reason = "no_visible_content"
	case s.Tokens <= 1:
		s.Reason = "completion_tokens_le_1_or_missing"
	case !last.After(first):
		s.Reason = "gen_ms_le_0"
	default:
		s.Reason = "ok"
		tpot, _ := api.MeanTokenIntervalMS(float64(last.Sub(first).Nanoseconds())/float64(time.Millisecond), int64(s.Tokens))
		s.TPOT = finite(tpot)
	}
	return
}

type demoInput struct {
	Preset string `json:"preset"`
	Prompt string `json:"prompt"`
}

type demoStep struct {
	label, prompt, system, want string
}

func demoPlan(in demoInput) ([]demoStep, error) {
	const anchor = "答辩演示工单 RC-C17：归档区的配额是 128 GiB。只回答配额的整数数值，单位用 GiB。"
	const equivalent = "演示工单 RC-C17 写明归档区可用额度为 128 GiB。请仅用数字和 GiB 给出该配额。"
	const negative = "答辩演示工单 RC-C17：归档区的配额是 256 GiB。只回答配额的整数数值，单位用 GiB。"
	long := strings.Repeat("RouteCache 现场调度使用首字时延、在线并发与前缀亲和调整四个推理副本的请求分配。请依据这段共享的运维说明回答末尾的单个问题。\n", 44)
	switch in.Preset {
	case "anchor":
		return []demoStep{{"原始问句", anchor, "", "128"}}, nil
	case "repeat":
		return []demoStep{{"重复原文", anchor, "", "128"}}, nil
	case "paraphrase":
		return []demoStep{{"同义改写", equivalent, "", "128"}}, nil
	case "negative":
		return []demoStep{{"困难负例", negative, "", "256"}}, nil
	case "prefix":
		return []demoStep{{"共享前缀 · 建立", "运维说明中有几个推理副本？简答。", long, ""}, {"共享前缀 · 同前缀请求", "运维说明中有哪些选路信号？简答。", long, ""}}, nil
	case "custom":
		if strings.TrimSpace(in.Prompt) == "" || len(in.Prompt) > 128<<10 {
			return nil, fmt.Errorf("自定义问句为空或过长")
		}
		return []demoStep{{"自定义问句", in.Prompt, "", ""}}, nil
	default:
		return nil, fmt.Errorf("未知演示预设")
	}
}

func correctNumber(answer, want string) bool {
	answer = strings.ToLower(strings.TrimSpace(answer))
	return answer == want || answer == want+" gib" || answer == want+"gib"
}

func (a *app) semanticReason(ctx context.Context, requestID string) string {
	if requestID == "" || !a.process.view().Running {
		return ""
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for pass := 0; pass < 7; pass++ {
		lines, _ := a.process.log.snapshot()
		for i := len(lines) - 1; i >= 0; i-- {
			line := lines[i].Text
			if strings.Contains(line, requestID) && jsonString([]byte(line), "request_id") == requestID {
				if reason := jsonString([]byte(line), "semantic_reason"); reason != "" {
					return reason
				}
				if reason := jsonString([]byte(line), "cache_reason"); reason != "" {
					return "缓存判断 · " + reason
				}
				return ""
			}
		}
		select {
		case <-ctx.Done():
			return ""
		case <-ticker.C:
		}
	}
	return ""
}

func (a *app) chat(w http.ResponseWriter, r *http.Request) {
	var in demoInput
	if !readInput(w, r, &in) {
		return
	}
	steps, err := demoPlan(in)
	if err != nil {
		problem(w, 400, err.Error())
		return
	}
	if !a.idle(w) {
		return
	}
	defer a.ops.Unlock()
	s := a.siteView()
	send := beginEvents(w)
	for _, step := range steps {
		if !send("start", map[string]string{"label": step.label, "prompt": a.mask.text(step.prompt)}) {
			return
		}
		var full strings.Builder
		ctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
		body := requestPayload(s.Model, step.system, step.prompt, 64, true)
		sample := upstream(ctx, a.probe, s.Gateway, s.GatewayKey, body, true, streamCallbacks{
			headers: func(status int, h chatHeaders) {
				if !send("headers", map[string]any{"http_status": status, "headers": h.safe(a.mask)}) {
					cancel()
				}
			},
			content: func(value string) {
				if full.Len()+len(value) > 256<<10 {
					cancel()
					return
				}
				full.WriteString(value)
				if !send("text", a.mask.answer(full.String(), false)) {
					cancel()
				}
			},
		})
		reason := a.semanticReason(ctx, sample.RequestID)
		cancel()
		sample.chatHeaders = sample.chatHeaders.safe(a.mask)
		var correct *bool
		if step.want != "" && sample.OK {
			out := correctNumber(full.String(), step.want)
			correct = &out
		}
		reading := "当前网关响应未提供逐请求语义原因"
		if reason != "" {
			reading = a.mask.text(reason)
		} else if sample.CacheLayer == "L3" && sample.CacheStatus == "HIT" {
			reading = "响应头确认 L3 交付"
		}
		var guardReturn *bool
		if in.Preset == "negative" && sample.OK {
			origin := sample.pureOrigin()
			guardReturn = &origin
		}
		if !send("text", a.mask.answer(full.String(), true)) ||
			!send("result", map[string]any{"sample": sample, "semantic_reason": reading, "answer_correct": correct, "negative_returned_to_origin": guardReturn}) {
			return
		}
		if !sample.OK {
			return
		}
	}
}
