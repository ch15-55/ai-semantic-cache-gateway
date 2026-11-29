package config

// ProtocolsConfig enables optional public inference endpoints at startup.
type ProtocolsConfig struct {
	OpenAIResponses   bool `yaml:"openai_responses"`
	AnthropicMessages bool `yaml:"anthropic_messages"`
}

type ToolResultConfig struct {
	Enabled    bool `yaml:"enabled"`
	TTLSeconds int  `yaml:"ttl_seconds"`
	MaxEntries int  `yaml:"max_entries"`
}
