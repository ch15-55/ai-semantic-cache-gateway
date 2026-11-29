package config

import (
	"strings"
	"testing"
	"time"
)

func TestKVEventsConfig(t *testing.T) {
	cfg, err := Load(writeTemp(t, validConfig))
	if err != nil || cfg.Prefix.KVEvents.Enabled {
		t.Fatalf("implicit KV events should be off: %v", err)
	}
	document := validConfig + "        kv_events_url: http://127.0.0.1:9500/events\n"
	cfg, err = Load(writeTemp(t, document+"prefix: {kv_events: {enabled: true, mode: push, reconnect_ms: 50, stale_after_ms: 1200}}\n"))
	if err != nil {
		t.Fatal(err)
	}
	kv := cfg.Prefix.KVEvents
	if !kv.Enabled || kv.Mode != "push" || kv.ReconnectInterval() != 50*time.Millisecond ||
		kv.StaleInterval() != 1200*time.Millisecond || cfg.Models[0].Endpoints[0].KVEventsURL != "http://127.0.0.1:9500/events" {
		t.Fatalf("unexpected decoded settings: %+v", kv)
	}
	for _, bad := range []string{
		validConfig + "        kv_events_url: file:///events\n",
		validConfig + "prefix: {kv_events: {mode: bad}}\n",
		validConfig + "prefix: {kv_events: {reconnect_ms: -1}}\n",
		validConfig + "prefix: {kv_events: {stale_after_ms: 99}}\n",
		validConfig + "prefix: {kv_events: {max_confirmed_blocks: 65537}}\n",
		validConfig + "prefix: {block_runes: 0, kv_events: {enabled: true}}\n",
	} {
		if _, err := Load(writeTemp(t, bad)); err == nil || !strings.Contains(err.Error(), "kv_events") {
			t.Errorf("invalid configuration returned %v", err)
		}
	}
}
