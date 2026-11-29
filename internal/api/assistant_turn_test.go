package api

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/prefix"
)

func TestAssistantTurnObservationRaisesSecondAndThirdTurnCoverage(t *testing.T) {
	body := func(messages []map[string]string) []byte {
		t.Helper()
		raw, err := json.Marshal(map[string]any{"model": "m", "messages": messages})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	candidates := [2]*Server{}
	for i := range candidates {
		cfg := &config.Config{Prefix: config.PrefixConf{ObserveAssistantTurn: i == 1}}
		candidates[i] = &Server{affinity: newAffinityProvider(prefix.NewDirectory(prefix.Options{BlockRunes: 32, TTL: time.Hour}))}
		candidates[i].cfg.Store(cfg)
	}
	messages := []map[string]string{{"role": "user", "content": "review the project"}}
	fields := map[string]any{"model": "m"}
	reply := strings.Repeat("verified same prior reply ", 15)
	completion, _ := json.Marshal(map[string]any{"choices": []any{
		map[string]any{"finish_reason": "stop", "message": map[string]string{"role": "assistant", "content": reply}},
	}})
	for turn := 1; turn <= 2; turn++ {
		for _, server := range candidates {
			server.observeAffinity(body(messages), "replica", fields)
			if server.assistantObservationEnabled(fields) {
				server.observeAssistantTurn(body(messages), completion, "replica", fields)
			}
		}
		messages = append(messages, map[string]string{"role": "assistant", "content": reply}, map[string]string{"role": "user", "content": "summarize"})
		off := candidates[0].affinity.Affinity("m", "replica", body(messages))
		on := candidates[1].affinity.Affinity("m", "replica", body(messages))
		if on < .85 || on-off < .3 {
			t.Fatalf("turn %d coverage %.3f vs %.3f", turn+1, off, on)
		}
	}
}

func TestAssistantTurnStreamRequiresStopAndDone(t *testing.T) {
	cfg := &config.Config{Prefix: config.PrefixConf{ObserveAssistantTurn: true}}
	body := []byte(`{"messages":[{"role":"user","content":"first"}]}`)
	next := []byte(`{"messages":[{"role":"user","content":"first"},{"role":"assistant","content":"reply"},{"role":"user","content":"second"}]}`)
	for _, finish := range []string{"stop", "length", ""} {
		dir := prefix.NewDirectory(prefix.Options{BlockRunes: 512, TTL: time.Hour})
		s := &Server{affinity: newAffinityProvider(dir)}
		s.cfg.Store(cfg)
		c := newStreamCollector(4096)
		c.Write([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"reply\"}}]}\n\n"))
		if finish != "" {
			c.Write([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"" + finish + "\"}]}\n\n"))
		}
		done := []byte("data: [DONE]\n")
		c.Write(done)
		s.observeStreamAssistantTurn(body, c, done, "replica", map[string]any{"model": "m"})
		if got := s.affinity.Affinity("m", "replica", next); (got > .5) != (finish == "stop") {
			t.Fatalf("finish %q produced coverage %.3f", finish, got)
		}
	}
}
