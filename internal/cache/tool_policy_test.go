package cache

import "testing"

func TestReadOnlyToolPolicyFailsClosed(t *testing.T) {
	p := DefaultPolicy()
	p.ReadOnlyTools = []string{"lookup"}
	zero := 0.0
	readonly := `[{"type":"function","function":{"name":" lookup ","parameters":{"type":"object"}}}]`
	write := `{"type":"function","function":{"name":"update"}}`
	for _, tc := range []struct {
		name, tools, choice, history string
		outcome                      ToolPolicyOutcome
	}{
		{"declaration", readonly, "", "", ToolAllowedReadOnly},
		{"named", readonly, `{"type":"function","function":{"name":"lookup"}}`, "", ToolAllowedReadOnly},
		{"special", readonly, `"required"`, "", ToolAllowedReadOnly},
		{"invalid", `{}`, "", "", ToolDeniedInvalid},
		{"empty", `[]`, "", "", ToolDeniedInvalid},
		{"mixed", readonly[:len(readonly)-1] + "," + write + "]", "", "", ToolDeniedWrite},
		{"write", "[" + write + "]", "", "", ToolDeniedWrite},
		{"invalid_choice", readonly, `null`, "", ToolDeniedInvalid},
		{"write_choice", readonly, `{"type":"function","function":{"name":"update"}}`, "", ToolDeniedWrite},
		{"unbound_result", readonly, "", `[{"role":"tool","tool_call_id":"c","content":"result"}]`, ToolDeniedInvalid},
		{"history", readonly, "", `[{"role":"assistant","tool_calls":[{"id":"c","type":"function","function":{"name":"lookup","arguments":"{}"}}]},{"role":"tool","tool_call_id":"c","content":"result"}]`, ToolAllowedReadOnly},
		{"ambiguous_history", readonly, "", `[{"role":"assistant","Tool_Calls":[],"content":"past"}]`, ToolDeniedInvalid},
		{"write_history", readonly, "", `[{"role":"assistant","tool_calls":[{"id":"c","type":"function","function":{"name":"update","arguments":"{}"}}]}]`, ToolDeniedWrite},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := p.Check(CheckInput{Temperature: &zero, Tools: []byte(tc.tools), ToolChoice: []byte(tc.choice),
				HasToolChoice: tc.choice != "", Messages: []byte(tc.history)})
			if got.ToolOutcome != tc.outcome || got.Allowed != (tc.outcome == ToolAllowedReadOnly) {
				t.Fatalf("decision = %+v, want %s", got, tc.outcome)
			}
		})
	}
	p.ReadOnlyTools = nil
	if got := p.Check(CheckInput{Temperature: &zero, Tools: []byte(readonly)}); got.Allowed || got.ToolOutcome != ToolDeniedAll {
		t.Fatalf("empty allowlist decision = %+v", got)
	}
}

func TestExactKeySeparatesToolSchemaAndToolChoice(t *testing.T) {
	key := func(tool, choice string) Key {
		t.Helper()
		params, err := ExtractParams([]byte(`{"tools":[{"type":"function","function":{"name":"lookup","parameters":` + tool + `}}],"tool_choice":` + choice + `}`))
		if err != nil {
			t.Fatal(err)
		}
		got, err := BuildKey(KeyInput{TenantID: "tenant", Model: "m", NormalizedMessages: []byte(`[{"role":"user","content":"lookup"}]`), Parameters: params})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	a := key(`{"type":"object","properties":{}}`, `"auto"`)
	if b := key(`{"properties":{},"type":"object"}`, `"auto"`); a != b {
		t.Fatal("equivalent tool definitions failed to canonicalize")
	}
	if a == key(`{"type":"object"}`, `"auto"`) || a == key(`{"type":"object","properties":{}}`, `"none"`) {
		t.Fatal("tool schema or selection was omitted from the exact key")
	}
}
