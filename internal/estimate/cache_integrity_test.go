package estimate

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestEstimateCacheCannotSubstituteIgnoredPaddingForMessageText(t *testing.T) {
	request := func(padding, text int) []byte {
		body, err := json.Marshal(struct {
			Padding  string `json:"padding"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}{Padding: strings.Repeat("x", padding), Messages: []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		}{{Role: "user", Content: strings.Repeat("x", text)}}})
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	low := request(5000, 1)
	high := request(905, 4096)
	if len(low) != len(high) {
		t.Fatal("regression requires equal-sized requests")
	}
	e := New()
	lowTokens := e.EstimateContextTokens("model", low)
	want := e.compute(high)
	if lowTokens >= want {
		t.Fatal("regression requires a more expensive second request")
	}
	if got := e.EstimateContextTokens("model", high); got != want {
		t.Fatalf("message estimate reused unrelated padding result: got %d, want %d (primed %d)", got, want, lowTokens)
	}
}
