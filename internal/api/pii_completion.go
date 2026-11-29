// 模块边界声明
// 职责 非流式生成内容和错误正文脱敏。
// 接口文档 docs/interfaces/api.md

package api

import (
	"bytes"
	"encoding/json"
	"net/http"

	"maas-smart-gateway/internal/backend"
)

var piiTextFields = []string{"content", "reasoning_content", "reasoning", "refusal", "text"}

func piiJSONObject(payload []byte) (map[string]any, bool) {
	if !json.Valid(payload) {
		return nil, false
	}
	var event map[string]any
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber()
	err := dec.Decode(&event)
	return event, err == nil && event != nil
}

func (p *piiRedactor) upstreamResponse(resp *backend.Response) {
	if p == nil {
		return
	}
	resp.Header.Del("Content-Length")
	if body, ok := p.completion(resp.Body); ok {
		resp.Body = body
		return
	}
	if resp.StatusCode < 400 {
		resp.StatusCode = http.StatusBadGateway
	}
	if resp.Header == nil {
		resp.Header = make(http.Header)
	}
	resp.Header.Set("Content-Type", "application/json; charset=utf-8")
	resp.Body = []byte(`{"error":{"message":"Invalid upstream response","type":"upstream_error","code":"invalid_upstream_response"}}`)
}

func (p *piiRedactor) completion(payload []byte) ([]byte, bool) {
	if p == nil {
		return payload, true
	}
	answer, ok := piiJSONObject(payload)
	if !ok {
		return nil, false
	}
	if value, ok := answer["error"]; ok {
		answer["error"] = p.scrubValue(value)
	}
	choices, _ := answer["choices"].([]any)
	for _, raw := range choices {
		if choice, ok := raw.(map[string]any); ok {
			if message, ok := choice["message"].(map[string]any); ok {
				p.scrubMessage(message)
			}
			if text, ok := choice["text"]; ok {
				choice["text"] = p.scrubValue(text)
			}
		}
	}
	body, err := json.Marshal(answer)
	return body, err == nil
}

func (p *piiRedactor) scrubMessage(message map[string]any) {
	for _, field := range piiTextFields {
		if value, ok := message[field]; ok {
			message[field] = p.scrubValue(value)
		}
	}
	if function, ok := message["function_call"].(map[string]any); ok {
		p.scrubArguments(function)
	}
	calls, _ := message["tool_calls"].([]any)
	for _, raw := range calls {
		call, _ := raw.(map[string]any)
		if function, ok := call["function"].(map[string]any); ok {
			p.scrubArguments(function)
		}
	}
}

func (p *piiRedactor) scrubArguments(function map[string]any) {
	if args, ok := function["arguments"]; ok {
		function["arguments"] = p.scrubValue(args)
	}
}

func (p *piiRedactor) scrubValue(value any) any {
	switch v := value.(type) {
	case string:
		return p.redact(v)
	case []any:
		for i, part := range v {
			v[i] = p.scrubValue(part)
		}
	case map[string]any:
		for key, part := range v {
			v[key] = p.scrubValue(part)
		}
	}
	return value
}
