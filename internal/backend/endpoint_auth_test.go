package backend

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHTTPAdapterOptionalBearer(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")
	for _, key := range []string{"", "fixture-origin-token"} {
		want := ""
		if key != "" {
			want = "Bearer " + key
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if got := r.Header.Get("Authorization"); got != want {
				t.Errorf("incorrect Authorization on %s", r.URL.Path)
				w.WriteHeader(http.StatusUnauthorized)
			}
		}))
		adapter := NewHTTPAdapter()
		ctx := WithAPIKey(t.Context(), key)
		response, err := adapter.Do(ctx, "origin", server.URL, []byte(`{}`), false)
		if err != nil || response.StatusCode != http.StatusOK {
			t.Fatalf("chat call failed: %v", err)
		}
		if err := adapter.Health(ctx, "origin", server.URL); err != nil {
			t.Fatal(err)
		}
		adapter.client.CloseIdleConnections()
		server.Close()
	}
}

func TestProxyUnlessLoopback(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")
	for _, target := range []string{"http://127.0.0.1:8101", "http://localhost:8102", "http://[::1]:8103", "http://localhost.:8104"} {
		req, err := http.NewRequest(http.MethodGet, target, nil)
		if err != nil {
			t.Fatal(err)
		}
		if proxy, err := ProxyUnlessLoopback(req); proxy != nil || err != nil {
			t.Fatalf("loopback %s used a proxy: %v %v", target, proxy, err)
		}
	}
	req, _ := http.NewRequest(http.MethodGet, "http://origin.example", nil)
	want, wantErr := http.ProxyFromEnvironment(req)
	got, err := ProxyUnlessLoopback(req)
	if fmt.Sprint(got) != fmt.Sprint(want) || fmt.Sprint(err) != fmt.Sprint(wantErr) {
		t.Fatalf("non-loopback proxy policy differed: %v %v, want %v %v", got, err, want, wantErr)
	}
}
