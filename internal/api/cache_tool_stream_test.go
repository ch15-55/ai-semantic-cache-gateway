package api

import (
	"bytes"
	"encoding/json"
	"testing"

	"maas-smart-gateway/internal/cache"
)

func TestReadOnlyToolStreamCachesCompleteCallAndPreservesReplay(t *testing.T) {
	collector := newStreamCollector(4096)
	for _, data := range []string{
		`{"id":"c","model":"m","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_x","type":"function","function":{"name":"lookup","arguments":"{\"id\":"}}]}}]}`,
		`{"id":"c","model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}}]}`,
		`{"id":"c","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
	} {
		collector.Write(backendFormatSSE([]byte(data)))
	}
	if got := collector.extractToolCompletion(); got != nil {
		t.Fatal("tool call entered cache before [DONE]")
	}
	collector.Write(backendFormatSSE([]byte("[DONE]")))
	answer := collector.extractToolCompletion()
	if len(answer) == 0 {
		t.Fatal("completed tool call was lost")
	}
	opts := cache.DefaultOptions()
	opts.Policy.ReadOnlyTools = []string{"lookup"}
	opts.StrictCompletion = true
	orchestrator, err := cache.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	params, err := cache.ExtractParams([]byte(`{"temperature":0,"tools":[{"type":"function","function":{"name":"lookup"}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	in := cache.KeyInput{Model: "m", NormalizedMessages: []byte(`[{"role":"user","content":"lookup"}]`), Parameters: params}
	check := cache.CheckInput{Temperature: params.Temperature}
	miss, err := orchestrator.Lookup(in, check)
	if err != nil || miss.Hit || miss.Decision.ToolOutcome != cache.ToolAllowedReadOnly {
		t.Fatalf("tool input did not enter the exact cache: %+v %v", miss, err)
	}
	input := cache.SemanticInputFromKeyInput(miss.Input)
	if verdict := orchestrator.ValidateCacheAnswer(input, answer, "application/json"); !verdict.Allowed {
		t.Fatalf("valid tool response rejected: %+v", verdict)
	}
	if verdict := orchestrator.ValidateCacheAnswer(input, bytes.ReplaceAll(answer, []byte(`"lookup"`), []byte(`"write"`)), "application/json"); verdict.Allowed {
		t.Fatal("undeclared tool response accepted")
	}
	if err := orchestrator.Store(miss.Key, answer, "application/json", false); err != nil {
		t.Fatal(err)
	}
	hit, err := orchestrator.Lookup(in, check)
	if err != nil || !hit.Hit || !bytes.Equal(hit.Entry.Value, answer) {
		t.Fatalf("exact tool replay failed: %+v %v", hit, err)
	}
	chunk, _ := wrapAsChunks(hit.Entry.Value, nil, true)
	var result struct {
		Choices []struct {
			Delta struct {
				Calls []cacheToolDelta `json:"tool_calls"`
			} `json:"delta"`
			Finish string `json:"finish_reason"`
		}
	}
	if json.Unmarshal(chunk, &result) != nil || len(result.Choices) != 1 ||
		len(result.Choices[0].Delta.Calls) != 1 || result.Choices[0].Finish != "tool_calls" {
		t.Fatalf("tool delta lost in replay: %s", chunk)
	}
	call := result.Choices[0].Delta.Calls[0]
	if call.Index == nil || *call.Index != 0 || call.ID != "call_x" || call.Type != "function" ||
		call.Function.Name != "lookup" || call.Function.Arguments != `{"id":1}` {
		t.Fatalf("replayed tool call changed: %+v", call)
	}
}
