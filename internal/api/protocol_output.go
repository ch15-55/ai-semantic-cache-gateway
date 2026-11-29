package api

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
)

var errProtocolPayload = errors.New("unsupported upstream chat payload")

type protocolChatTracks struct {
	Content   string           `json:"content"`
	Reasoning string           `json:"reasoning_content"`
	Calls     []cacheToolDelta `json:"tool_calls"`
}

type protocolChatEnvelope struct {
	ID      string             `json:"id"`
	Model   string             `json:"model"`
	Created int64              `json:"created"`
	Error   json.RawMessage    `json:"error"`
	Usage   *protocolChatUsage `json:"usage"`
	Choices []struct {
		Index   int                 `json:"index"`
		Delta   *protocolChatTracks `json:"delta"`
		Message *protocolChatTracks `json:"message"`
		Finish  string              `json:"finish_reason"`
	} `json:"choices"`
}

type protocolChatUsage struct {
	Input         int `json:"prompt_tokens"`
	Output        int `json:"completion_tokens"`
	Total         int `json:"total_tokens"`
	PromptDetails struct {
		Cached int `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	OutputDetails struct {
		Reasoning int `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
}

type protocolBlock struct {
	kind  string
	index int
	text  strings.Builder
}

type protocolOutput struct {
	protocol                     inferenceProtocol
	send                         func(string, map[string]any) error
	requestID, id, model, finish string
	created                      int64
	usage                        *protocolChatUsage
	size, sequence               int
	stream, started, terminal    bool
	active                       *protocolBlock
	blocks                       []*protocolBlock
	calls                        [128]*cachedToolCall
}

func (o *protocolOutput) accept(raw []byte) error {
	if len(raw) > protocolOutputLimit-o.size {
		return errProtocolPayload
	}
	o.size += len(raw)
	var payload protocolChatEnvelope
	if json.Unmarshal(raw, &payload) != nil || !protocolNull(payload.Error) || len(payload.Choices) > 1 {
		return errProtocolPayload
	}
	if payload.ID != "" && o.id == "" {
		o.id = payload.ID
	}
	if payload.Model != "" && o.model == "" {
		o.model = payload.Model
	}
	if payload.Created != 0 && o.created == 0 {
		o.created = payload.Created
	}
	if payload.Usage != nil {
		o.usage = payload.Usage
	}
	if len(payload.Choices) == 0 {
		return nil
	}
	ch := payload.Choices[0]
	if ch.Index != 0 || o.finish != "" {
		return errProtocolPayload
	}
	if ch.Finish != "" {
		o.finish = ch.Finish
	}
	if ch.Delta != nil && ch.Message != nil {
		return errProtocolPayload
	}
	tracks := ch.Delta
	if ch.Message != nil {
		tracks = ch.Message
	}
	if err := o.start(); err != nil || tracks == nil {
		return err
	}
	if tracks.Reasoning != "" {
		if err := o.addText("reasoning", tracks.Reasoning); err != nil {
			return err
		}
	}
	if tracks.Content != "" {
		if err := o.addText("text", tracks.Content); err != nil {
			return err
		}
	}
	for i, part := range tracks.Calls {
		index := i
		if part.Index != nil {
			index = *part.Index
		}
		if index < 0 || index >= len(o.calls) {
			return errProtocolPayload
		}
		if o.calls[index] == nil {
			o.calls[index] = &cachedToolCall{}
		}
		if !o.calls[index].append(part) {
			return errProtocolPayload
		}
	}
	return nil
}

func (o *protocolOutput) start() error {
	if o.started {
		return nil
	}
	o.started = true
	if o.id == "" {
		o.id = o.requestID
	}
	if o.created == 0 {
		o.created = time.Now().Unix()
	}
	if !o.stream {
		return nil
	}
	if o.protocol == protocolAnthropic {
		return o.sendEvent("message_start", map[string]any{"message": o.result(true)})
	}
	return o.sendEvent("response.created", map[string]any{"response": o.result(true)})
}

func (o *protocolOutput) finishedChoice() bool {
	return o.started && o.finish != ""
}

func (o *protocolOutput) sendEvent(kind string, fields map[string]any) error {
	if o.protocol == protocolResponses {
		fields["sequence_number"] = o.sequence
		o.sequence++
	}
	return o.send(kind, fields)
}

func (o *protocolOutput) addText(kind, text string) error {
	if o.active == nil || o.active.kind != kind {
		if err := o.closeBlock(); err != nil {
			return err
		}
		o.active = &protocolBlock{kind: kind, index: len(o.blocks)}
		o.blocks = append(o.blocks, o.active)
		if o.stream {
			if err := o.beginBlock(o.active); err != nil {
				return err
			}
		}
	}
	o.active.text.WriteString(text)
	if o.stream {
		return o.delta(o.active, text)
	}
	return nil
}

func (o *protocolOutput) closeBlock() error {
	if o.active == nil {
		return nil
	}
	block := o.active
	o.active = nil
	if !o.stream {
		return nil
	}
	return o.endBlock(block)
}

func (o *protocolOutput) finishCalls() error {
	for _, call := range o.calls {
		if call == nil {
			continue
		}
		if call.id == "" || call.name.Len() == 0 {
			return errProtocolPayload
		}
		if o.protocol == protocolAnthropic {
			if _, ok := anthropicToolInput(call.arguments.String()); !ok {
				return errProtocolPayload
			}
		}
	}
	return nil
}

func (o *protocolOutput) complete() error {
	if err := o.finishCalls(); err != nil {
		return err
	}
	if err := o.closeBlock(); err != nil {
		return err
	}
	index := len(o.blocks)
	for _, call := range o.calls {
		if call != nil {
			if err := o.emitCall(index, call); err != nil {
				return err
			}
			index++
		}
	}
	o.terminal = true
	if o.protocol == protocolAnthropic {
		delta := map[string]any{"stop_reason": o.anthropicStop(), "stop_sequence": nil}
		if err := o.sendEvent("message_delta", map[string]any{"delta": delta, "usage": o.anthropicUsage(false)}); err != nil {
			return err
		}
		return o.sendEvent("message_stop", map[string]any{})
	}
	return o.sendEvent("response."+o.responseStatus(), map[string]any{"response": o.result(false)})
}

func (o *protocolOutput) blockID(block *protocolBlock) string {
	prefix := "msg_"
	if block.kind == "reasoning" {
		prefix = "rs_"
	}
	return prefix + o.id + "_" + strconv.Itoa(block.index)
}

func (o *protocolOutput) result(initial bool) map[string]any {
	output := make([]any, 0, len(o.blocks))
	if !initial {
		for _, block := range o.blocks {
			output = append(output, o.blockItem(block, false))
		}
		for _, call := range o.calls {
			if call != nil {
				output = append(output, o.callItem(call, false))
			}
		}
	}
	if o.protocol == protocolAnthropic {
		var stop any
		if !initial {
			stop = o.anthropicStop()
		}
		return map[string]any{
			"id": "msg_" + o.id, "type": "message", "role": "assistant", "model": o.model,
			"content": output, "stop_reason": stop, "stop_sequence": nil, "usage": o.anthropicUsage(initial),
		}
	}
	status := "in_progress"
	var usage, incomplete, completedAt any
	if !initial {
		status = o.responseStatus()
		usage = o.responsesUsage()
		completedAt = time.Now().Unix()
		if status == "incomplete" {
			reason := "max_output_tokens"
			if o.finish == "content_filter" {
				reason = "content_filter"
			}
			incomplete = map[string]string{"reason": reason}
		}
	}
	return map[string]any{
		"id": "resp_" + o.id, "object": "response", "status": status, "model": o.model, "output": output, "usage": usage,
		"created_at": o.created, "completed_at": completedAt, "error": nil, "incomplete_details": incomplete,
		"instructions": nil, "metadata": map[string]string{}, "parallel_tool_calls": true, "temperature": nil,
		"tool_choice": "auto", "tools": []any{}, "top_p": nil, "store": false, "previous_response_id": nil,
	}
}

func (o *protocolOutput) responseStatus() string {
	switch o.finish {
	case "length", "content_filter":
		return "incomplete"
	default:
		return "completed"
	}
}

func (o *protocolOutput) anthropicStop() string {
	switch o.finish {
	case "length":
		return "max_tokens"
	case "tool_calls", "function_call":
		return "tool_use"
	case "content_filter":
		return "refusal"
	default:
		return "end_turn"
	}
}

func (o *protocolOutput) anthropicUsage(initial bool) map[string]int {
	input, output := 0, 0
	if o.usage != nil {
		input = o.usage.Input
		if !initial {
			output = o.usage.Output
		}
	}
	return map[string]int{"input_tokens": input, "output_tokens": output}
}

func (o *protocolOutput) responsesUsage() any {
	if u := o.usage; u != nil {
		return map[string]any{
			"input_tokens": u.Input, "output_tokens": u.Output, "total_tokens": max(u.Total, u.Input+u.Output),
			"input_tokens_details":  map[string]int{"cached_tokens": u.PromptDetails.Cached},
			"output_tokens_details": map[string]int{"reasoning_tokens": u.OutputDetails.Reasoning},
		}
	}
	return nil
}
