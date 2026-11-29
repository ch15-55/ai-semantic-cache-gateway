package prefix

import (
	"testing"
	"time"
)

func TestEngineeringPrefixPartialMatchAndKVDecay(t *testing.T) {
	d := NewDirectory(Options{TTL: time.Minute, BlockRunes: 8, AdaptiveTTL: true})
	a := d.Blocks([]byte(`[{"role":"system","content":"合作规则及示例"},{"role":"user","content":"相同前缀中的甲问题"}]`), "m1")
	b := d.Blocks([]byte(`[{"role":"system","content":"合作规则及示例"},{"role":"user","content":"相同前缀中的乙问题"}]`), "m1")
	d.ObserveBlocks(a, "a")
	if w := d.BlockWeight(b, "a", 0); !(w > 0 && w < 1) {
		t.Fatalf("expected a partial UTF-8 match, got %f", w)
	}
	other := d.Blocks([]byte(`[{"role":"system","content":"合作规则及示例"},{"role":"user","content":"相同前缀中的甲问题"}]`), "m2")
	if w := d.BlockWeight(other, "a", 0); w != 0 {
		t.Fatalf("cross-model prefix hit: %f", w)
	}
	d.mu.Lock()
	for _, block := range a.blocks {
		d.entries[block.key]["a"] = time.Now().Add(-30 * time.Second)
	}
	d.mu.Unlock()
	if d.BlockWeight(b, "a", 0) == 0 || d.BlockWeight(b, "a", 1) != 0 {
		t.Fatal("KV pressure did not shorten the usable prefix lifetime")
	}
}
