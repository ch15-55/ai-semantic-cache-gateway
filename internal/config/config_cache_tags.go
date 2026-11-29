package config

import "errors"

type CacheTagConfig struct {
	Enabled           bool   `yaml:"enabled"`
	MaxTagsPerRequest int    `yaml:"max_tags_per_request"`
	MaxTagLength      int    `yaml:"max_tag_length"`
	MaxKeysPerTag     int    `yaml:"max_keys_per_tag"`
	InvalidPolicy     string `yaml:"invalid_policy"`
}

func (c CacheTagConfig) validate() error {
	if c.MaxTagsPerRequest < 0 || c.MaxTagLength < 0 || c.MaxKeysPerTag < 0 {
		return errors.New("cache.tags limits must be positive or zero for the default")
	}
	switch c.InvalidPolicy {
	case "", "reject", "ignore":
		return nil
	default:
		return errors.New("cache.tags.invalid_policy must be reject or ignore")
	}
}
