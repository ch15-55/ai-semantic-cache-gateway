package config

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestCapacityObserverConfigDefaultAndNormalYAML(t *testing.T) {
	for _, item := range []struct {
		body string
		want bool
	}{
		{"{}", false},
		{"capacity_observer: {enabled: false}", false},
		{"capacity_observer: {enabled: true}", true},
	} {
		var cfg RoutingConfig
		decoder := yaml.NewDecoder(strings.NewReader(item.body))
		decoder.KnownFields(true)
		if err := decoder.Decode(&cfg); err != nil {
			t.Fatal(err)
		}
		if cfg.CapacityObserver.Enabled != item.want {
			t.Fatal("observer flag/default lost")
		}
	}
	var cfg RoutingConfig
	if err := yaml.Unmarshal([]byte("capacity_observer: {enabled: definitely-not-a-bool}"), &cfg); err == nil {
		t.Fatal("malformed observer flag accepted")
	}
}
