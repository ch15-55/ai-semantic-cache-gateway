package prefix

import (
	"reflect"
	"strings"
	"testing"

	"maas-smart-gateway/internal/cache"
)

func TestV34ImageFingerprintsPartitionPrefixAndExactKeys(t *testing.T) {
	base := `[{"role":"system","content":"shared prefix ahead of the image"},{"role":"user","content":[{"type":"text","text":"identical caption"},{"type":"image_url","image_url":{"url":"data:image/png;base64,YQ==","detail":"low"}}]}]`
	variants := []string{
		base,
		strings.Replace(base, "YQ==", "YQ", 1),
		strings.Replace(base, "YQ==", "Yg==", 1),
		strings.Replace(base, "low", "high", 1),
	}
	normalized := make([][]byte, len(variants))
	chains := make([]BlockChain, len(variants))
	keys := make([]cache.Key, len(variants))
	for i, variant := range variants {
		var err error
		normalized[i], err = cache.NormalizeMessages([]byte(variant))
		if err != nil {
			t.Fatal(err)
		}
		chains[i] = BuildBlockChain(normalized[i], "m", 6)
		keys[i], err = cache.BuildKey(cache.KeyInput{TenantID: "tenant", Model: "m", NormalizedMessages: normalized[i]})
		if err != nil {
			t.Fatal(err)
		}
	}
	if keys[0] != keys[1] || !reflect.DeepEqual(chains[0].Keys(), chains[1].Keys()) {
		t.Fatal("same decoded image failed exact or prefix match")
	}
	for _, i := range []int{2, 3} {
		if keys[0] == keys[i] {
			t.Fatal("different image or detail shared an exact key")
		}
		for j, hash := range chains[0].Keys() {
			if len(hash) > 64 && chains[i].Keys()[j] == hash {
				t.Fatalf("image-bearing prefix block %d was shared across fingerprints", j)
			}
		}
	}
	if strings.Contains(string(normalized[0]), "YQ==") {
		t.Fatal("image payload was retained in normalized prompt")
	}
}
