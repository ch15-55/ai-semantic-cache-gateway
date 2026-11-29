package api

import (
	"encoding/json"
	"strings"

	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
)

func (s *Server) assistantObservationEnabled(fields map[string]any) bool {
	return s.affinity != nil && s.affinity.dir.BlockMode() && s.cfg.Load().Prefix.ObserveAssistantTurn &&
		fields["gateway_mode"] != string(config.GatewayBaseline) && fields["pd_mode"] != pdDisaggregated
}

func (s *Server) observeAssistantTurn(body, answer []byte, instanceID string, fields map[string]any) {
	var response struct {
		Choices []struct {
			Message map[string]json.RawMessage `json:"message"`
			Finish  string                     `json:"finish_reason"`
		} `json:"choices"`
		Error json.RawMessage `json:"error"`
	}
	if instanceID == "" || json.Unmarshal(answer, &response) != nil ||
		!cache.EmptyCompletionField(response.Error) || len(response.Choices) != 1 {
		return
	}
	choice := response.Choices[0]
	var reply string
	if choice.Finish != "stop" || string(choice.Message["role"]) != `"assistant"` ||
		!cache.PlainCompletionMessage(choice.Message) ||
		json.Unmarshal(choice.Message["content"], &reply) != nil || strings.TrimSpace(reply) == "" {
		return
	}
	normalized, err := normalizeMessages(body)
	if err != nil {
		return
	}
	model, _ := fields["model"].(string)
	s.affinity.dir.ObserveContinuation(normalized, cache.NormalizeAssistantTurn(reply), model, instanceID)
}

func (s *Server) observeStreamAssistantTurn(body []byte, collector *streamCollector, terminal []byte, instanceID string, fields map[string]any) {
	if collector.overflow {
		return
	}
	// The forwarding path has recognized the terminal data line. Add its
	// pending event separator without changing the cache collector.
	var completed streamCollector
	completed.buf.Write(collector.buf.Bytes())
	completed.buf.Write(terminalSSEBlankLine(terminal))
	s.observeAssistantTurn(body, completed.ExtractChatCompletion(true), instanceID, fields)
}
