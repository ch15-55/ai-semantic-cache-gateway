package api

import (
	"encoding/json"
	"strings"

	"maas-smart-gateway/internal/cache"
)

type cacheToolDelta struct {
	Index    *int   `json:"index"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type cachedToolCall struct {
	id, kind        string
	name, arguments strings.Builder
}

func (c *streamCollector) extractToolCompletion() []byte {
	if c.overflow {
		return nil
	}
	payloads := cacheStreamEnvelopeFor(c.buf.Bytes(), false, true, c.allowReasoning)
	if len(payloads) == 0 {
		return nil
	}
	var (
		content   strings.Builder
		reasoning strings.Builder
		calls     [128]*cachedToolCall
		maxIndex  = -1
		id, model string
		created   int64
		usage     json.RawMessage
	)
	for _, payload := range payloads {
		if !cache.ToolJSONUnambiguous(payload) {
			return nil
		}
		var chunk struct {
			ID      string          `json:"id"`
			Model   string          `json:"model"`
			Created int64           `json:"created"`
			Usage   json.RawMessage `json:"usage"`
			Choices []struct {
				Delta struct {
					Content   string            `json:"content"`
					Reasoning string            `json:"reasoning_content"`
					Calls     []json.RawMessage `json:"tool_calls"`
				} `json:"delta"`
				Message struct {
					Content   string `json:"content"`
					Reasoning string `json:"reasoning_content"`
				} `json:"message"`
			} `json:"choices"`
		}
		if json.Unmarshal(payload, &chunk) != nil {
			return nil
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
		if !cache.EmptyCompletionField(chunk.Usage) {
			usage = chunk.Usage
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		choice := chunk.Choices[0]
		content.WriteString(choice.Delta.Content)
		content.WriteString(choice.Message.Content)
		reasoning.WriteString(choice.Delta.Reasoning)
		reasoning.WriteString(choice.Message.Reasoning)
		for _, raw := range choice.Delta.Calls {
			var part cacheToolDelta
			fields, ok := cacheStreamObject(raw, "index", "id", "type", "function")
			if !ok || json.Unmarshal(raw, &part) != nil || part.Index == nil || *part.Index < 0 || *part.Index >= len(calls) {
				return nil
			}
			if function := fields["function"]; function != nil {
				if _, ok := cacheStreamObject(function, "name", "arguments"); !ok {
					return nil
				}
			}
			i := *part.Index
			if calls[i] == nil {
				calls[i] = &cachedToolCall{}
			}
			if !calls[i].append(part) {
				return nil
			}
			maxIndex = max(maxIndex, i)
		}
	}
	complete := make([]map[string]any, 0, maxIndex+1)
	for i := 0; i <= maxIndex; i++ {
		call := calls[i]
		if call == nil || call.id == "" || call.kind != "function" {
			return nil
		}
		complete = append(complete, map[string]any{
			"id": call.id, "type": call.kind, "function": map[string]string{
				"name": call.name.String(), "arguments": call.arguments.String(),
			},
		})
	}
	message := map[string]any{"role": "assistant", "content": nil, "tool_calls": complete}
	if content.Len() != 0 {
		message["content"] = content.String()
	}
	if reasoning.Len() != 0 {
		message["reasoning_content"] = reasoning.String()
	}
	answer := map[string]any{
		"id": id, "object": "chat.completion", "created": created, "model": model,
		"choices": []map[string]any{{"index": 0, "message": message, "finish_reason": "tool_calls"}},
	}
	if len(usage) > 0 {
		answer["usage"] = usage
	}
	out, _ := json.Marshal(answer)
	return out
}

func (c *cachedToolCall) append(part cacheToolDelta) bool {
	if part.Type != "" && part.Type != "function" || part.ID != "" && c.id != "" && part.ID != c.id {
		return false
	}
	if part.ID != "" {
		c.id = part.ID
	}
	if part.Type != "" {
		c.kind = part.Type
	}
	c.name.WriteString(part.Function.Name)
	c.arguments.WriteString(part.Function.Arguments)
	return true
}
