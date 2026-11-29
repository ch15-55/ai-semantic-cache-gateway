package api

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
)

func TestExtreme18Multimodal(t *testing.T) {
	var dependencyCalls atomic.Int64
	dependencies := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dependencyCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(dependencies.Close)
	s, g, calls := extremeServer(t, nil, func(c *config.Config, o *cache.Options) {
		c.Cache.L3 = &config.SemanticCacheConfig{Enabled: true, Mode: "enforce", QueryBudgetMS: 1000}
		stage1 := false
		o.Semantic = &cache.SemanticOptions{Enabled: true, Mode: "enforce", SingleTurnOnly: true,
			KnowledgeRevision: "extreme-images", QueryBudget: time.Second, ContextWindowTokens: 128, ChunkTokens: 64,
			ProfileQueueCapacity: 4, MaxEntries: 8, TTL: time.Minute, DenseCandidates: 2, SparseCandidates: 2, FusedCandidates: 2, RerankCandidates: 1,
			Stage1: cache.Stage1Options{Enabled: &stage1}, Score: cache.SemanticScoreOptions{Question: .35, Evidence: .35, Session: .15, Slots: .15, Threshold: .9, Margin: .05},
			Embedding:   cache.SemanticServiceOptions{Endpoint: dependencies.URL + "/embed", Model: "mock", Timeout: time.Second},
			Reranker:    cache.SemanticServiceOptions{Endpoint: dependencies.URL + "/rerank", Model: "mock", Timeout: time.Second},
			VectorStore: cache.SemanticVectorStoreOptions{Driver: "qdrant", Address: dependencies.URL, Collection: "fixture"},
		}
	})
	pixels := image.NewNRGBA(image.Rect(0, 0, 900, 880))
	random := rand.New(rand.NewPCG(28, 11))
	for i := 0; i < len(pixels.Pix); i += 4 {
		v := random.Uint32()
		pixels.Pix[i], pixels.Pix[i+1], pixels.Pix[i+2], pixels.Pix[i+3] = byte(v), byte(v>>8), byte(v>>16), 255
	}
	encode := func() (string, int) {
		buf := bytes.Buffer{}
		encoder := png.Encoder{CompressionLevel: png.NoCompression}
		if err := encoder.Encode(&buf, pixels); err != nil {
			t.Fatal(err)
		}
		return "data:image/png;base64," + base64.StdEncoding.EncodeToString(buf.Bytes()), buf.Len()
	}
	base, bytesA := encode()
	point := pixels.NRGBAAt(18, 56)
	pixels.SetNRGBA(18, 56, color.NRGBA{R: point.R ^ 1, G: point.G, B: point.B, A: point.A})
	changed, bytesB := encode()
	if bytesA*2 < 4<<20 || base == changed {
		t.Fatal("invalid image fixture")
	}
	content := func(question string, urls ...string) []byte {
		parts := []map[string]any{{"type": "text", "text": question}}
		for _, url := range urls {
			parts = append(parts, map[string]any{"type": "image_url", "image_url": map[string]string{"url": url}})
		}
		return extremeJSON(t, extremeBody(parts))
	}
	first := content("describe sampled pixels", base, base)
	var answers [][]byte
	for i, raw := range [][]byte{
		first, content("describe sampled pixels", changed, base), content("compare corners", base, base),
		content("describe sampled pixels", "data:image/png;base64,?bad?"), content("describe sampled pixels", "data:image/png;base64"),
	} {
		result := extremePost(t, g, extremeChat, raw, nil)
		result.expect(t, 200, "MISS")
		for j, prior := range answers {
			if bytes.Equal(result.body, prior) {
				t.Fatalf("image case %d shared answer with %d", i, j)
			}
		}
		answers = append(answers, result.body)
	}
	extremePost(t, g, extremeChat, first, nil).expect(t, 200, "HIT")
	skips := extremeCounter(t, s, "routecache_l3_input_skips_total", map[string]string{"reason": "multimodal"})
	if calls.Load() != 5 || skips != 5 || dependencyCalls.Load() != 0 {
		t.Fatalf("origin=%d L3 skips=%g dependency=%d", calls.Load(), skips, dependencyCalls.Load())
	}
	extremeRecord(t, map[string]any{"decoded_image_bytes": bytesA * 2, "one_pixel_variant_bytes": bytesB, "request_bytes": len(first),
		"origin_calls": calls.Load(), "l3_multimodal_skips": skips, "l3_rpc_calls": dependencyCalls.Load(), "wrong_hits": 0})
}

func TestExtreme19ToolIdentity(t *testing.T) {
	_, g, calls := extremeServer(t, nil, func(_ *config.Config, o *cache.Options) {
		o.Policy.ReadOnlyTools = []string{"lookup"}
		o.ToolResult = cache.ToolResultOptions{Enabled: true}
	})
	const store = "/v1/tools/cache/store"
	const lookup = "/v1/tools/cache/lookup"
	request := func(path, name, args, result string) extremeReply {
		in := cache.ToolResultRequest{Name: name, Arguments: json.RawMessage(args)}
		if result != "" {
			in.Result = json.RawMessage(result)
		}
		return extremePost(t, g, path, extremeJSON(t, in), nil)
	}
	const a = `{"map":{"tags":["x","y"],"depth":{"b":1,"a":2}},"ids":[1,2]}`
	const same = `{"ids":[1,2],"map":{"depth":{"a":2,"b":1},"tags":["x","y"]}}`
	const reordered = `{"ids":[2,1],"map":{"depth":{"a":2,"b":1},"tags":["x","y"]}}`
	request(store, "lookup", a, `{"answer":"ordered"}`).expect(t, 200, "")
	for _, tc := range []struct{ args, outcome string }{{same, `"outcome":"hit"`}, {reordered, `"outcome":"miss"`}} {
		rep := request(lookup, "lookup", tc.args, "")
		rep.expect(t, 200, "")
		if !bytes.Contains(rep.body, []byte(tc.outcome)) {
			t.Fatalf("tool argument identity: %s", rep.body)
		}
	}
	request(store, "write_record", a, `{"answer":"bad"}`).expect(t, 403, "")
	tools := []map[string]any{}
	for i := range 54 {
		name := fmt.Sprintf("unknown_%d", i)
		if i == 0 {
			name = "lookup"
		}
		if i%3 == 1 {
			name = fmt.Sprintf("write_record_%d", i)
		}
		tools = append(tools, map[string]any{"type": "function", "function": map[string]any{
			"name": name, "parameters": map[string]any{"type": "object", "properties": map[string]any{
				"id": map[string]string{"type": "string"},
			}},
		}})
	}
	body := extremeBody("tool schema identity fixture")
	body["tools"] = tools
	for range 2 {
		extremePost(t, g, extremeChat, extremeJSON(t, body), nil).expect(t, 200, "BYPASS")
	}
	body["tools"] = tools[:1]
	body["tool_choice"] = "auto"
	for _, status := range []string{"MISS", "HIT"} {
		extremePost(t, g, extremeChat, extremeJSON(t, body), nil).expect(t, 200, status)
	}
	body["tool_choice"] = "none"
	for _, status := range []string{"MISS", "HIT"} {
		extremePost(t, g, extremeChat, extremeJSON(t, body), nil).expect(t, 200, status)
	}
	if calls.Load() != 4 {
		t.Fatalf("origin calls=%d", calls.Load())
	}
	extremeRecord(t, map[string]any{"schemas": len(tools), "nested_object_reorder_hit": true, "array_reorder_miss": true,
		"choice_switch_miss": true, "write_tool_store_http": 403, "origin_calls": calls.Load()})
}
