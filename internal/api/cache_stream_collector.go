package api

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

// streamCollector 把流式响应的分片收集起来，供写入缓存使用。
//
// 说明：这里收集的是**原始 SSE 文本**。写缓存时我们保存的是完整内容，
// 而不是分片序列——因为分片边界是实现细节，不同引擎的切分方式不同，
// 保存分片序列会让命中回放变得脆弱。回放时统一包装成单个分片
// （见 replayAsStream），结构上仍然合法。
//
// 收集器同时承担"提取 usage"的职责：TPOT 需要输出 Token 数才能计算，
// 而 usage 通常只出现在流末尾的那个分片里。让收集器顺带记录 usage，
// 可以避免为了这一项再遍历一遍全部字节。
type streamCollector struct {
	buf                     bytes.Buffer
	allowLengthFinishReason bool
	allowReasoning          bool
	// limit 是收集上限，防止超长响应把内存吃满。
	limit int
	// overflow 表示已超限，此时放弃缓存该响应。
	overflow bool

	// completionTokens 是从 usage 分片中解析出的输出 Token 数。
	completionTokens int
	// promptTokens 是输入 Token 数。
	promptTokens int
	// usageSeen 表示是否成功解析到 usage。
	usageSeen bool

	// timingsChunk 是流里**最后一个**含 `timings` 的完整 SSE 事件 data 载荷。
	//
	// 为什么保留"最后一个"而不是第一个：实测 llama.cpp `:9101` 的 15 个 chunk 里
	// **只有末块**（带 finish_reason 的那一个）携带 `timings`，中间块一个都没有。
	// 取最后一次见到的，对"只在末块出现"与"每块都带且为累计值"两种后端都成立。
	//
	// 为什么不在热路径上直接解析：中间事件不需要解析，收尾时只解析一次。
	timingsChunk []byte
	// mockDiagnosticChunk preserves the distinct, explicitly Mock-only timing
	// envelope. It must never be parsed as llama.cpp `timings`.
	mockDiagnosticChunk []byte
	sseLine             []byte
	sseEventData        []byte
}

// newStreamCollector 创建收集器。
func newStreamCollector(limit int) *streamCollector {
	if limit <= 0 {
		limit = 1 << 20 // 1 MiB
	}
	return &streamCollector{limit: limit}
}

// Write 收集一个分片，并顺带解析其中的 usage。
func (c *streamCollector) Write(p []byte) {
	if c.overflow {
		return
	}
	if c.buf.Len()+len(p) > c.limit {
		c.overflow = true
		return
	}
	c.buf.Write(p)
	c.sseLine = append(c.sseLine, p...)
	for {
		nl := bytes.IndexByte(c.sseLine, '\n')
		if nl < 0 {
			break
		}
		line := bytes.TrimSuffix(c.sseLine[:nl], []byte{'\r'})
		line = append([]byte(nil), line...)
		c.sseLine = append(c.sseLine[:0], c.sseLine[nl+1:]...)
		if len(line) == 0 {
			c.scanEventData(c.sseEventData)
			c.sseEventData = c.sseEventData[:0]
			continue
		}
		if bytes.HasPrefix(line, []byte("data:")) {
			value := line[len("data:"):]
			if len(value) > 0 && value[0] == ' ' {
				value = value[1:]
			}
			if len(c.sseEventData) > 0 {
				c.sseEventData = append(c.sseEventData, '\n')
			}
			c.sseEventData = append(c.sseEventData, value...)
		}
	}
}

func (c *streamCollector) scanEventData(payload []byte) {
	if len(payload) == 0 || bytes.Equal(bytes.TrimSpace(payload), []byte("[DONE]")) {
		return
	}
	if !c.usageSeen && bytes.Contains(payload, []byte(`"usage"`)) {
		prompt, completion, ok := parseUsage(payload)
		if ok {
			c.promptTokens, c.completionTokens, c.usageSeen = prompt, completion, true
		}
	}
	if bytes.Contains(payload, []byte(`"timings"`)) {
		c.timingsChunk = append(c.timingsChunk[:0], payload...)
	}
	if bytes.Contains(payload, []byte(`"mock_diagnostic"`)) {
		c.mockDiagnosticChunk = append(c.mockDiagnosticChunk[:0], payload...)
	}
}

// 完整 SSE 事件收齐后只保留最后一个携带 `timings` 的 data payload。
//
// ⚠️ **"末块必须被解析、中间块不需要"是刻意分开的两件事**，后来者不要为了
// 省一次 `bytes.Contains` 把这里也短路掉：
//
//	中间块：`timings` 整块不存在（9101 实测 13/14 个内容块都没有），
//	        一次 `bytes.Contains` 就返回，**不做 JSON 解析**；
//	末块  ：`timings.predicted_n` 是 llama.cpp 上**唯一**可得的输出 Token 数
//	        （它默认不发 `usage`），少了它整条纯解码 TPOT 链路就没有样本。
//
// 因此这里只做两件事：廉价预筛 + 保存原文。真正的解析发生在流式收尾，
// 每次请求**恰好一次**，而不是每个事件解析一次。
// Event data is joined with the SSE-required newline before JSON parsing so
// valid payloads split across multiple data lines remain recognizable.

// ExtractChatCompletion 从收集到的 SSE 文本中还原完整响应体。
// 若无法还原（例如没有 content），返回 nil。
func (c *streamCollector) ExtractChatCompletion(guarded bool) []byte {
	if c.overflow {
		return nil
	}
	var payloads [][]byte
	if guarded {
		payloads = cacheStreamEnvelopeFor(c.buf.Bytes(), c.allowLengthFinishReason, false, c.allowReasoning)
		if payloads == nil {
			return nil
		}
	} else {
		// Preserve the default-off transport contract. Guarded admission must
		// inspect the original events before this legacy normalization.
		var data sseDataLines
		for _, line := range bytes.Split(c.buf.Bytes(), []byte{'\n'}) {
			payload, err := data.line(line, c.limit+1)
			if err != nil {
				return nil
			}
			if len(payload) > 0 && !bytes.Equal(bytes.TrimSpace(payload), []byte("[DONE]")) {
				payloads = append(payloads, bytes.Clone(payload))
			}
		}
	}

	var (
		id        string
		model     string
		content   strings.Builder
		reasoning strings.Builder
		usage     json.RawMessage
		finish    string
		created   int64
	)

	for _, payload := range payloads {
		var chunk struct {
			ID      string          `json:"id"`
			Model   string          `json:"model"`
			Created int64           `json:"created"`
			Usage   json.RawMessage `json:"usage"`
			Choices []struct {
				Delta struct {
					Content   string `json:"content"`
					Reasoning string `json:"reasoning_content"`
				} `json:"delta"`
				Message struct {
					Content   string `json:"content"`
					Reasoning string `json:"reasoning_content"`
				} `json:"message"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(payload, &chunk); err != nil {
			if guarded {
				return nil
			}
			continue
		}

		if chunk.ID != "" {
			id = chunk.ID
		}
		if chunk.Model != "" {
			model = chunk.Model
		}
		if chunk.Created != 0 {
			created = chunk.Created
		}
		if len(chunk.Usage) > 0 && string(chunk.Usage) != "null" {
			usage = chunk.Usage
		}
		for _, ch := range chunk.Choices {
			content.WriteString(ch.Delta.Content)
			content.WriteString(ch.Message.Content)
			reasoning.WriteString(ch.Delta.Reasoning)
			reasoning.WriteString(ch.Message.Reasoning)
			if ch.FinishReason != nil {
				finish = *ch.FinishReason
			}
		}
	}

	if content.Len() == 0 {
		// 没有正文（例如纯工具调用）：放弃缓存，避免缓存一份空答。
		return nil
	}
	if finish == "" {
		finish = "stop" // Reachable only in the legacy, guard-disabled path.
	}
	if created == 0 {
		created = time.Now().Unix()
	}

	message := map[string]any{"role": "assistant", "content": content.String()}
	if reasoning.Len() != 0 {
		message["reasoning_content"] = reasoning.String()
	}
	full := map[string]any{
		"id":      id,
		"object":  "chat.completion",
		"created": created,
		"model":   model,
		"choices": []map[string]any{{
			"index":         0,
			"message":       message,
			"finish_reason": finish,
		}},
	}
	if len(usage) > 0 {
		full["usage"] = usage
	}

	out, err := json.Marshal(full)
	if err != nil {
		return nil
	}
	return out
}

// itoa64 是 strconv.FormatInt 的本地封装。
func itoa64(n int64) string {
	return strconv.FormatInt(n, 10)
}
