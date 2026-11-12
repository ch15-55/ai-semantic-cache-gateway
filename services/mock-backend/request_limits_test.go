package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestChatRequestBodyBoundAndSingleJSON(t *testing.T) {
	e := testEngine()
	e.tpot = 0
	e.tokensMin, e.tokensMax = 1, 1
	e.maxRequestBodyBytes = 256
	for _, tc := range []struct {
		name string
		body string
		want int
	}{
		{"oversized", `{"model":"mock","messages":[{"role":"user","content":"` + strings.Repeat("x", 512) + `"}]}`, http.StatusRequestEntityTooLarge},
		{"concatenated", `{"model":"mock","messages":[{"role":"user","content":"x"}]} {}`, http.StatusBadRequest},
		{"garbage", `{"model":"mock","messages":[{"role":"user","content":"x"}]} garbage`, http.StatusBadRequest},
		{"oversized_tail", `{"model":"mock","messages":[{"role":"user","content":"x"}]}` + strings.Repeat(" ", 512), http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			e.handleChat(w, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(tc.body)))
			if w.Code != tc.want || e.inflight.Load() != 0 || e.completed.Load() != 0 {
				t.Fatalf("status=%d want=%d inflight=%d completed=%d body=%s", w.Code, tc.want, e.inflight.Load(), e.completed.Load(), w.Body.String())
			}
		})
	}
}

func TestChatBodyDeadlineStopsSlowUpload(t *testing.T) {
	e := testEngine()
	e.requestReadTimeout = 40 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(e.handleChat))
	defer srv.Close()
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := fmt.Fprintf(conn, "POST /v1/chat/completions HTTP/1.1\r\nHost: mock\r\nContent-Length: 100\r\n\r\n{"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusRequestTimeout || e.inflight.Load() != 0 {
		t.Fatalf("slow body status=%d inflight=%d", resp.StatusCode, e.inflight.Load())
	}
}

func TestChatReadDeadlineDoesNotLimitGeneration(t *testing.T) {
	e := testEngine()
	e.requestReadTimeout = 20 * time.Millisecond
	e.baseLatency = 50 * time.Millisecond
	e.tpot = 0
	e.tokensMin, e.tokensMax = 1, 1
	srv := httptest.NewServer(http.HandlerFunc(e.handleChat))
	defer srv.Close()
	resp, err := srv.Client().Post(srv.URL, "application/json", strings.NewReader(`{"model":"mock","messages":[{"role":"user","content":"x"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("generation after body deadline: status=%d", resp.StatusCode)
	}
}

func TestAdminConfigRejectsInvalidUpdateAtomically(t *testing.T) {
	e := testEngine()
	e.overloadErr = 0.25
	before := e.runtimeConfig()
	for _, query := range []string{
		"errorRate=NaN", "errorRate=Inf", "errorRate=-0.1", "errorRate=1.1", "errorRate=0.8",
		"errorRate=bad", "baseLatencyMs=-1", "tpotMs=-1", "queueThreshold=-1", "queueThreshold=bad",
		"errorStatus=200", "errorStatus=600", "tpotMs=9223372036854775807",
	} {
		w := httptest.NewRecorder()
		e.handleAdmin(w, httptest.NewRequest(http.MethodPost, "/admin/config?"+query+"&baseLatencyMs=17", nil))
		if w.Code != http.StatusBadRequest || e.runtimeConfig() != before {
			t.Fatalf("query=%q status=%d before=%+v after=%+v", query, w.Code, before, e.runtimeConfig())
		}
	}
	w := httptest.NewRecorder()
	e.handleAdmin(w, httptest.NewRequest(http.MethodPost, "/admin/config?errorRate=0.5&errorStatus=503&baseLatencyMs=12&tpotMs=2&queueThreshold=8", nil))
	want := runtimeConfig{0.5, 503, 12 * time.Millisecond, 2 * time.Millisecond, 8}
	if w.Code != http.StatusOK || e.runtimeConfig() != want {
		t.Fatalf("valid update status=%d config=%+v", w.Code, e.runtimeConfig())
	}
}

// Run under -race to cover admin writes against request/status/decode reads.
func TestAdminConfigConcurrentWithGeneration(t *testing.T) {
	e := testEngine()
	e.tpot, e.baseLatency, e.queueSlope = 0, 0, 0
	e.tokensMin, e.tokensMax = 1, 1
	var wg sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				w := httptest.NewRecorder()
				if worker == 0 {
					e.handleAdmin(w, httptest.NewRequest(http.MethodPost, fmt.Sprintf("/admin/config?errorRate=0&errorStatus=503&baseLatencyMs=0&tpotMs=0&queueThreshold=%d", i%2), nil))
				} else if worker == 1 {
					e.handleAdmin(w, httptest.NewRequest(http.MethodGet, "/admin/status", nil))
					_ = e.tpotForCurrentLoad()
				} else {
					e.handleChat(w, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock","messages":[{"role":"user","content":"x"}],"stream":true}`)))
				}
				if w.Code != http.StatusOK {
					t.Errorf("worker=%d status=%d body=%s", worker, w.Code, w.Body.String())
					return
				}
			}
		}(worker)
	}
	wg.Wait()
}
