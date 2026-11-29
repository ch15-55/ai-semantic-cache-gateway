package config

import (
	"fmt"
	"math"
	"strings"
	"time"
)

type EndpointRole string

const (
	EndpointPrefill EndpointRole = "prefill"
	EndpointDecode  EndpointRole = "decode"
	EndpointBoth    EndpointRole = "both"
)

func (r EndpointRole) valid() bool {
	return r == "" || r == EndpointBoth || r == EndpointPrefill || r == EndpointDecode
}

type DisaggregatedPDConfig struct {
	Enabled           bool   `yaml:"enabled"`
	MinPromptTokens   int    `yaml:"min_prompt_tokens"`
	PrefillTimeoutMS  int    `yaml:"prefill_timeout_ms"`
	KVTransferField   string `yaml:"kv_transfer_field"`
	FallbackToUnified *bool  `yaml:"fallback_to_unified"`
}

func (c DisaggregatedPDConfig) PrefillTimeout() time.Duration {
	if c.PrefillTimeoutMS == 0 {
		return 30 * time.Second
	}
	return time.Duration(c.PrefillTimeoutMS) * time.Millisecond
}

func (c DisaggregatedPDConfig) TransferField() string {
	if c.KVTransferField == "" {
		return "kv_transfer_params"
	}
	return c.KVTransferField
}

func (c DisaggregatedPDConfig) AllowsFallback() bool {
	return c.FallbackToUnified == nil || *c.FallbackToUnified
}

func (m *ModelConfig) UsesDisaggregatedPD() bool {
	if m == nil {
		return false
	}
	for _, e := range m.Endpoints {
		if e.Role == EndpointPrefill || e.Role == EndpointDecode {
			return true
		}
	}
	return false
}

// ValidateTopology is also used when applying runtime model updates.
func (c DisaggregatedPDConfig) ValidateTopology(models []ModelConfig) error {
	if !c.Enabled || c.AllowsFallback() {
		return nil
	}
	for _, model := range models {
		var prefill, decode bool
		for _, e := range model.Endpoints {
			prefill = prefill || e.Role == EndpointPrefill
			decode = decode || e.Role == EndpointDecode
		}
		if prefill != decode {
			return fmt.Errorf("routing.disaggregated_pd: model %q needs prefill and decode endpoints when fallback is disabled", model.Name)
		}
	}
	return nil
}

func (c DisaggregatedPDConfig) validate(mode GatewayMode, models []ModelConfig) error {
	if c.MinPromptTokens < 0 || c.PrefillTimeoutMS < 0 || int64(c.PrefillTimeoutMS) > math.MaxInt64/int64(time.Millisecond) {
		return fmt.Errorf("routing.disaggregated_pd: invalid prompt threshold or prefill timeout")
	}
	field := c.TransferField()
	if strings.TrimSpace(field) == "" {
		return fmt.Errorf("routing.disaggregated_pd.kv_transfer_field must contain a field name")
	}
	switch strings.ToLower(field) {
	case "model", "messages", "stream", "stream_options", "max_tokens", "max_completion_tokens", "min_tokens",
		"n", "tools", "tool_choice", "response_format", "temperature", "top_p", "stop", "seed", "user":
		return fmt.Errorf("routing.disaggregated_pd.kv_transfer_field collides with a chat request field")
	}
	if c.Enabled && mode == GatewayBaseline {
		return fmt.Errorf("routing.disaggregated_pd requires dynamic routing outside baseline mode")
	}
	return c.ValidateTopology(models)
}
