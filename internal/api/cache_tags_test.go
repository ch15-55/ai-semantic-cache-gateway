package api

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestCacheTagMetadataStrippingRetainsOtherFields(t *testing.T) {
	raw := []byte(`{"model":"fixture","metadata":{"routecache_cache_tag\u0073":["doc:a"],"keep":"x"},"routecache_cache_tags":["doc:b"],"temperature":0,"temperature":0.2}`)
	var seen []string
	stripped, changed := stripCacheTagFields(raw, true, func(value []byte) {
		var tags []string
		if err := json.Unmarshal(value, &tags); err != nil {
			t.Fatal(err)
		}
		seen = append(seen, tags...)
	})
	if !changed || len(seen) != 2 || seen[0] != "doc:a" || seen[1] != "doc:b" ||
		bytes.Contains(stripped, []byte("routecache")) || bytes.Count(stripped, []byte(`"temperature"`)) != 2 ||
		!bytes.Contains(stripped, []byte(`"metadata":{"keep":"x"}`)) || !json.Valid(stripped) {
		t.Fatalf("stripped = %s, seen = %v", stripped, seen)
	}
}
