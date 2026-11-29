package api

import "encoding/json"

func (o *protocolOutput) blockItem(block *protocolBlock, initial bool) map[string]any {
	text := ""
	if !initial {
		text = block.text.String()
	}
	if o.protocol == protocolAnthropic {
		if block.kind == "reasoning" {
			return map[string]any{"type": "thinking", "thinking": text, "signature": ""}
		}
		return map[string]any{"type": "text", "text": text}
	}
	parts := make([]any, 0, 1)
	if !initial {
		parts = append(parts, o.responsePart(block, text))
	}
	item := map[string]any{"id": o.blockID(block), "content": parts}
	if block.kind == "reasoning" {
		item["type"], item["summary"] = "reasoning", []any{}
		return item
	}
	item["type"], item["role"], item["status"] = "message", "assistant", o.responseStatus()
	if initial {
		item["status"] = "in_progress"
	}
	return item
}

func (o *protocolOutput) responsePart(block *protocolBlock, text string) map[string]any {
	if block.kind == "reasoning" {
		return map[string]any{"type": "reasoning_text", "text": text}
	}
	return map[string]any{"type": "output_text", "text": text, "annotations": []any{}, "logprobs": []any{}}
}

func (o *protocolOutput) responseBlockFields(block *protocolBlock) map[string]any {
	return map[string]any{"output_index": block.index, "content_index": 0, "item_id": o.blockID(block)}
}

func (o *protocolOutput) beginBlock(block *protocolBlock) error {
	if o.protocol == protocolAnthropic {
		return o.sendEvent("content_block_start", map[string]any{"index": block.index, "content_block": o.blockItem(block, true)})
	}
	if err := o.sendEvent("response.output_item.added", map[string]any{"output_index": block.index, "item": o.blockItem(block, true)}); err != nil {
		return err
	}
	if block.kind == "reasoning" {
		return nil
	}
	fields := o.responseBlockFields(block)
	fields["part"] = o.responsePart(block, "")
	return o.sendEvent("response.content_part.added", fields)
}

func (o *protocolOutput) delta(block *protocolBlock, text string) error {
	if o.protocol == protocolAnthropic {
		delta := map[string]string{"type": "text_delta", "text": text}
		if block.kind == "reasoning" {
			delta = map[string]string{"type": "thinking_delta", "thinking": text}
		}
		return o.sendEvent("content_block_delta", map[string]any{"index": block.index, "delta": delta})
	}
	fields := o.responseBlockFields(block)
	fields["delta"] = text
	if block.kind == "reasoning" {
		return o.sendEvent("response.reasoning_text.delta", fields)
	}
	fields["logprobs"] = []any{}
	return o.sendEvent("response.output_text.delta", fields)
}

func (o *protocolOutput) endBlock(block *protocolBlock) error {
	if o.protocol == protocolAnthropic {
		return o.sendEvent("content_block_stop", map[string]any{"index": block.index})
	}
	fields := o.responseBlockFields(block)
	text := block.text.String()
	fields["text"] = text
	kind := "response.output_text.done"
	if block.kind == "reasoning" {
		kind = "response.reasoning_text.done"
	} else {
		fields["logprobs"] = []any{}
	}
	if err := o.sendEvent(kind, fields); err != nil {
		return err
	}
	if block.kind == "text" {
		fields := o.responseBlockFields(block)
		fields["part"] = o.responsePart(block, text)
		if err := o.sendEvent("response.content_part.done", fields); err != nil {
			return err
		}
	}
	return o.sendEvent("response.output_item.done", map[string]any{"output_index": block.index, "item": o.blockItem(block, false)})
}

func (o *protocolOutput) callItem(call *cachedToolCall, initial bool) map[string]any {
	arguments := call.arguments.String()
	if o.protocol == protocolAnthropic {
		var input json.RawMessage
		if initial {
			input = json.RawMessage("{}")
		} else {
			input, _ = anthropicToolInput(arguments)
		}
		return map[string]any{"type": "tool_use", "id": call.id, "name": call.name.String(), "input": input}
	}
	status := "completed"
	if initial {
		status, arguments = "in_progress", ""
	}
	return map[string]any{"type": "function_call", "id": "fc_" + call.id, "call_id": call.id, "name": call.name.String(), "arguments": arguments, "status": status}
}

func (o *protocolOutput) emitCall(index int, call *cachedToolCall) error {
	if o.protocol == protocolAnthropic {
		if err := o.sendEvent("content_block_start", map[string]any{"index": index, "content_block": o.callItem(call, true)}); err != nil {
			return err
		}
		delta := map[string]string{"type": "input_json_delta", "partial_json": call.arguments.String()}
		if err := o.sendEvent("content_block_delta", map[string]any{"index": index, "delta": delta}); err != nil {
			return err
		}
		return o.sendEvent("content_block_stop", map[string]any{"index": index})
	}
	if err := o.sendEvent("response.output_item.added", map[string]any{"output_index": index, "item": o.callItem(call, true)}); err != nil {
		return err
	}
	id, arguments := "fc_"+call.id, call.arguments.String()
	if err := o.sendEvent("response.function_call_arguments.delta", map[string]any{"output_index": index, "item_id": id, "delta": arguments}); err != nil {
		return err
	}
	if err := o.sendEvent("response.function_call_arguments.done", map[string]any{"output_index": index, "item_id": id, "arguments": arguments, "name": call.name.String()}); err != nil {
		return err
	}
	return o.sendEvent("response.output_item.done", map[string]any{"output_index": index, "item": o.callItem(call, false)})
}
