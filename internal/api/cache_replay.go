// 模块边界声明
// 职责 将完整缓存响应转换成 SSE 回放。
// 接口文档 docs/interfaces/api.md

package api

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"time"
)

// replayAsStream 把缓存的非流式响应体按 SSE 形式回放。
//
// 场景：客户端以 stream=true 请求，但该请求此前已被以非流式或流式形式
// 缓存过完整内容。SSE 回放依次发送正文与结束原因、可选的 usage 和 [DONE]。
//
// 这个取舍的代价是"命中缓存时没有逐 token 的流式体验"，收益是
// 省掉一次完整推理。对一个以降低 TTFT 为目标的网关来说，
// 一次性拿到全部内容在延迟上严格优于逐步生成，因此是划算的。
func replayAsStream(w http.ResponseWriter, contentType string, payload []byte, includeUsage *bool, onFirstWrite func(), readOnlyTools ...bool) error {
	flusher, ok := w.(http.Flusher)
	if !ok {
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(http.StatusOK)
		return writeCacheBody(w, payload, onFirstWrite)
	}

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	// 缓存中存的是完整的 OpenAI chat.completion 对象；
	// 这里包成 chat.completion.chunk 形状，保持与真实流式一致的结构。
	chunk, usage := wrapAsChunks(payload, includeUsage, readOnlyTools...)
	for i, data := range [][]byte{chunk, usage, []byte("[DONE]")} {
		if len(data) == 0 {
			continue
		}
		frame := backendFormatSSE(data)
		n, err := w.Write(frame)
		if i == 0 && n > 0 && onFirstWrite != nil {
			onFirstWrite()
		}
		if err != nil {
			return err
		}
		if n < len(frame) {
			return io.ErrShortWrite
		}
	}
	flusher.Flush()
	return nil
}

// wrapAsChunks 将完整响应转换成正文帧和可选的 usage 帧。
//
// 若包装失败（例如字节不是合法 JSON），返回原始字节：
// 宁可结构不完全标准，也不要因为包装失败而丢内容。
func wrapAsChunks(payload []byte, includeUsage *bool, readOnlyTools ...bool) ([]byte, []byte) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(payload, &obj); err != nil {
		return payload, nil
	}

	// 取出 choices[0].message.content 与 finish_reason。
	var choices []struct {
		Message struct {
			Role      string          `json:"role"`
			Content   any             `json:"content"`
			Reasoning json.RawMessage `json:"reasoning_content"`
		} `json:"message"`
		FinishReason *string `json:"finish_reason"`
	}
	if raw, ok := obj["choices"]; ok {
		if err := json.Unmarshal(raw, &choices); err != nil || len(choices) == 0 {
			return payload, nil
		}
	} else {
		return payload, nil
	}

	finish := "stop"
	if choices[0].FinishReason != nil {
		finish = *choices[0].FinishReason
	}

	delta := map[string]any{"role": "assistant", "content": choices[0].Message.Content}
	if reasoning := choices[0].Message.Reasoning; len(reasoning) > 0 && !bytes.Equal(reasoning, []byte("null")) {
		delta["reasoning_content"] = reasoning
	}
	if len(readOnlyTools) > 0 && readOnlyTools[0] && finish == "tool_calls" {
		var exact []struct {
			Message struct {
				Calls []map[string]json.RawMessage `json:"tool_calls"`
			} `json:"message"`
		}
		if json.Unmarshal(obj["choices"], &exact) == nil && len(exact) == 1 {
			for i, call := range exact[0].Message.Calls {
				call["index"], _ = json.Marshal(i)
			}
			delta["tool_calls"] = exact[0].Message.Calls
		}
	}
	chunk := map[string]any{
		"id":      json.RawMessage(`"cached"`),
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"model":   json.RawMessage(`"cached"`),
		"choices": []map[string]any{{
			"index":         0,
			"delta":         delta,
			"finish_reason": finish,
		}},
	}
	if v, ok := obj["id"]; ok {
		chunk["id"] = v
	}
	if v, ok := obj["model"]; ok {
		chunk["model"] = v
	}
	usage := obj["usage"]
	// Preserve existing replay for clients that omit stream_options.include_usage.
	if includeUsage == nil && len(usage) > 0 {
		chunk["usage"] = usage
	}
	out, err := json.Marshal(chunk)
	if err != nil {
		return payload, nil
	}
	if includeUsage == nil || !*includeUsage || len(usage) == 0 || bytes.Equal(usage, []byte("null")) {
		return out, nil
	}
	chunk["choices"] = []any{}
	chunk["usage"] = usage
	tail, _ := json.Marshal(chunk)
	return out, tail
}

// backendFormatSSE 把数据封装为一条 SSE 事件。
func backendFormatSSE(data []byte) []byte {
	var buf bytes.Buffer
	buf.Grow(len(data) + 8)
	buf.WriteString("data: ")
	buf.Write(data)
	buf.WriteString("\n\n")
	return buf.Bytes()
}
