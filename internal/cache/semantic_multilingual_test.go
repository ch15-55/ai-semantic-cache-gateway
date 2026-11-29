package cache

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"maas-smart-gateway/internal/cache/guardpolicy"
)

func TestRecordDispositionStopsFrozenHardNegative(t *testing.T) {
	const deletion = "查询撤回邮件营销同意后删除营销画像的处理期限。"
	for _, q := range []string{
		"查询撤回邮件营销同意后匿名化营销画像的处理期限。",
		"How long does it take to de-identify marketing profiles after consent is withdrawn?",
	} {
		if conflict, rule := guardpolicy.Default().HasConflict(q, deletion); !conflict || rule != "record_disposition" {
			t.Fatalf("expected disposition conflict, got %v %s", conflict, rule)
		}
	}
}

func TestCrossScriptLengthPreservesMonolingualFiltering(t *testing.T) {
	english := "When does password reset apply to the service account?"
	mixed := "service account 密码重置何时生效"
	if semanticLengthAllowedForMode(english, mixed, .65, 1.5, false) ||
		!semanticLengthAllowedForMode(english, mixed, .65, 1.5, true) ||
		semanticLengthAllowedForMode(english, "Very short", .65, 1.5, true) {
		t.Fatal("unexpected length policy")
	}
}

func TestEquivalenceRerankCrossLingualHeader(t *testing.T) {
	received := make(chan string, 2)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- r.Header.Get("X-RouteCache-Cross-Lingual")
		w.Write([]byte(`{"score_kind":"equivalence_log_odds","results":[{"index":0,"relevance_score":1}]}`))
	}))
	t.Cleanup(endpoint.Close)
	candidates := []semanticCandidate{{entry: semanticEntry{Question: "document"}}}
	service := SemanticServiceOptions{Endpoint: endpoint.URL, Equivalence: true}
	key := semanticRerankMemoKey(service, "question", candidates)
	for _, mode := range []bool{false, true} {
		service.AllowCrossLingual = mode
		if err := rerank(context.Background(), service, "question", candidates); err != nil {
			t.Fatal(err)
		}
		if got := <-received; (got == "1") != mode {
			t.Fatalf("mode %v sent %q", mode, got)
		}
	}
	if semanticRerankMemoKey(service, "question", candidates) == key {
		t.Fatal("prompt modes share a memo key")
	}
}
