package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

func extremeSSE(field, text, finish string) string {
	var reason any
	if finish != "" {
		reason = finish
	}
	delta := map[string]string{}
	if field != "" {
		delta[field] = text
	}
	raw, _ := json.Marshal(map[string]any{"id": "extreme", "object": "chat.completion.chunk", "model": "m1", "created": 1,
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": reason}}})
	return "data: " + string(raw) + "\n\n"
}

func extremeStreamBody(t *testing.T, prompt string) []byte {
	body := extremeBody(prompt)
	body["stream"] = true
	return extremeJSON(t, body)
}

type extremeStream struct {
	content, reasoning                 string
	dataFrames, comments, done, errors int
}

func extremeParseSSE(t *testing.T, raw []byte) extremeStream {
	t.Helper()
	out := extremeStream{}
	var content, reasoning strings.Builder
	data := sseDataLines{}
	for _, line := range bytes.Split(raw, []byte{'\n'}) {
		if bytes.HasPrefix(line, []byte(":")) {
			out.comments++
		}
		event, err := data.line(line, 2<<20)
		if err != nil {
			t.Fatal(err)
		}
		if len(event) == 0 {
			continue
		}
		if out.done != 0 {
			t.Fatal("event after DONE")
		}
		if bytes.Equal(event, []byte("[DONE]")) {
			out.done++
			continue
		}
		var msg struct {
			Choices []struct {
				Delta struct {
					Content   string
					Reasoning string `json:"reasoning_content"`
				}
			}
			Error json.RawMessage
		}
		if !json.Valid(event) || json.Unmarshal(event, &msg) != nil {
			t.Fatalf("bad SSE frame: %.200s", event)
		}
		out.dataFrames++
		if msg.Error != nil {
			out.errors++
		}
		for _, choice := range msg.Choices {
			content.WriteString(choice.Delta.Content)
			reasoning.WriteString(choice.Delta.Reasoning)
		}
	}
	if len(data) != 0 {
		t.Fatal("incomplete SSE event")
	}
	out.content, out.reasoning = content.String(), reasoning.String()
	return out
}

func TestExtreme09FragmentedSSE(t *testing.T) {
	const text = "逐字🙂传输\nCRLF 后换行"
	var upstream strings.Builder
	for _, r := range text {
		upstream.WriteString(": keepalive\r\n\r\n")
		upstream.WriteString(extremeSSE("content", string(r), ""))
	}
	upstream.WriteString(extremeSSE("", "", "stop") + closureDone)
	wire := upstream.String()
	_, g, calls := extremeServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		for i := range len(wire) {
			if _, err := io.WriteString(w, wire[i:i+1]); err != nil {
				return
			}
			w.(http.Flusher).Flush()
		}
	}, nil)
	rep := extremePost(t, g, extremeChat, extremeStreamBody(t, "fragmented transport"), nil)
	rep.expect(t, 200, "MISS")
	got := extremeParseSSE(t, rep.body)
	if got.content != text || got.done != 1 || got.errors != 0 || got.comments != len([]rune(text)) || calls.Load() != 1 {
		t.Fatalf("fragmentation changed response: %+v", got)
	}
	extremeRecord(t, map[string]any{"upstream_flushes": len(wire), "bytes_per_flush": 1, "comments": got.comments,
		"valid_data_frames": got.dataFrames, "bad_frames": 0, "text_equal": true})
}

func TestExtreme10LargeSSEEvent(t *testing.T) {
	text := strings.Repeat("界🧪", 21000)
	frame := extremeSSE("content", text, "")
	if len(frame) <= 128<<10 {
		t.Fatal("short fixture")
	}
	_, g, calls := extremeServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, frame+extremeSSE("", "", "stop")+closureDone)
	}, nil)
	body := extremeStreamBody(t, "large SSE frame")
	for _, status := range []string{"MISS", "HIT"} {
		rep := extremePost(t, g, extremeChat, body, nil)
		rep.expect(t, 200, status)
		got := extremeParseSSE(t, rep.body)
		if got.content != text || got.done != 1 || got.errors != 0 {
			t.Fatalf("%s text bytes=%d done=%d errors=%d wanted %d", status, len(got.content), got.done, got.errors, len(text))
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("origin calls=%d", calls.Load())
	}
	extremeRecord(t, map[string]any{"sse_frame_bytes": len(frame), "content_bytes": len(text), "complete_text_live_and_replay": true, "origin_calls": calls.Load()})
}

func TestExtreme11LongReasoning(t *testing.T) {
	const units = 4096
	const text = "正文"
	for _, mode := range []string{"complete", "pure_reasoning", "refusal", "truncated"} {
		t.Run(mode, func(t *testing.T) {
			var upstream strings.Builder
			for range units {
				upstream.WriteString(extremeSSE("reasoning_content", "思", ""))
			}
			switch mode {
			case "complete":
				upstream.WriteString(extremeSSE("content", text, "") + extremeSSE("", "", "stop") + closureDone)
			case "pure_reasoning":
				upstream.WriteString(extremeSSE("", "", "stop") + closureDone)
			case "refusal":
				upstream.WriteString(extremeSSE("refusal", "I cannot answer", "content_filter") + closureDone)
			}
			_, g, calls := extremeServer(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, upstream.String())
			}, func(c *config.Config, o *cache.Options) {
				c.Metrics.ReasoningTTFTEnabled = true
				o.StrictCompletion, o.ReasoningCompletion = true, true
			})
			body := extremeStreamBody(t, "reasoning scenario "+mode)
			a := extremePost(t, g, extremeChat, body, nil)
			a.expect(t, 200, "MISS")
			got := extremeParseSSE(t, a.body)
			reasoning := strings.Repeat("思", units)
			if got.reasoning != reasoning {
				t.Fatalf("reasoning bytes=%d want %d", len(got.reasoning), len(reasoning))
			}
			if mode == "complete" {
				for _, strip := range []bool{false, true} {
					rep := extremePost(t, g, extremeChat, body, func(r *http.Request) {
						if strip {
							r.Header.Set("X-RouteCache-Include-Reasoning", "false")
						}
					})
					rep.expect(t, 200, "HIT")
					out := extremeParseSSE(t, rep.body)
					want := reasoning
					if strip {
						want = ""
					}
					if out.content != text || out.reasoning != want || out.done != 1 || out.errors != 0 {
						t.Fatalf("replay strip=%t text=%q reasoning bytes=%d", strip, out.content, len(out.reasoning))
					}
				}
				if got.content != text || got.done != 1 || calls.Load() != 1 {
					t.Fatal("live stream or replay changed")
				}
			} else {
				if mode == "truncated" && (got.done != 0 || got.errors != 1) ||
					mode != "truncated" && (got.done != 1 || got.errors != 0) || got.content != "" {
					t.Fatalf("mode %s terminal invalid", mode)
				}
				extremePost(t, g, extremeChat, body, nil).expect(t, 200, "MISS")
				if calls.Load() != 2 {
					t.Fatal("nonanswer replayed")
				}
			}
			extremeRecord(t, map[string]any{"mode": mode, "reasoning_units": units, "visible_content": got.content,
				"done": got.done, "error_events": got.errors, "origin_calls": calls.Load()})
		})
	}
}

func TestExtreme12CascadeBoundary(t *testing.T) {
	const n = 16
	for _, mode := range []string{"refusal", "length", "eof", "timeout"} {
		for _, offset := range []int{-1, 0, 1} {
			if (mode == "eof" || mode == "timeout") && offset != 0 {
				continue
			}
			t.Run(fmt.Sprintf("%s%+d", mode, offset), func(t *testing.T) {
				var fast, strong atomic.Int64
				s := cascadeTestServer(t, func(w http.ResponseWriter, r *http.Request) {
					var input struct{ Model string }
					_ = json.NewDecoder(r.Body).Decode(&input)
					_, _ = io.Copy(io.Discard, r.Body)
					w.Header().Set("Content-Type", "text/event-stream")
					if input.Model == "deployed-large" {
						strong.Add(1)
						fmt.Fprint(w, extremeSSE("content", "Strong answer", "")+extremeSSE("", "", "stop")+closureDone)
						return
					}
					fast.Add(1)
					text := strings.Repeat("甲", n+offset)
					switch mode {
					case "refusal":
						fmt.Fprint(w, extremeSSE("refusal", text, "")+extremeSSE("", "", "stop")+closureDone)
					case "length":
						fmt.Fprint(w, extremeSSE("content", text, "length")+closureDone)
					case "eof":
						fmt.Fprint(w, extremeSSE("content", text, ""))
					case "timeout":
						fmt.Fprint(w, extremeSSE("content", text, ""))
						w.(http.Flusher).Flush()
						<-r.Context().Done()
					}
				}, func(c *config.Config) {
					c.Routing.Cascade.Rules[0].StreamPrebufferChars = n
					c.Retry.FirstChunkTimeoutMS = 250
				})
				g := httptest.NewServer(s.Handler())
				defer g.Close()
				rep := extremePost(t, g, extremeChat, []byte(cascadeRequestBody(true)), nil)
				rep.expect(t, 200, "MISS")
				parsed := extremeParseSSE(t, rep.body)
				if parsed.content != "Strong answer" || parsed.done != 1 || parsed.dataFrames != 2 || parsed.errors != 0 ||
					fast.Load() != 1 || strong.Load() != 1 || bytes.Contains(rep.body, []byte("甲")) {
					t.Fatalf("cascade leaked or duplicated: headers=%v body=%.400s counts=%d/%d", rep.headers, rep.body, fast.Load(), strong.Load())
				}
				extremePost(t, g, extremeChat, []byte(cascadeRequestBody(true)), nil).expect(t, 200, "HIT")
				extremeRecord(t, map[string]any{"trigger": mode, "boundary_runes": n, "trigger_runes": n + offset,
					"fast_calls": fast.Load(), "strong_calls": strong.Load(), "fast_frames_leaked": 0, "duplicate_frames": 0})
			})
		}
	}
}

func extremeInstallScheduler(t *testing.T, s *Server, capacity int64) {
	t.Helper()
	reg := registry.New(s.cfg.Load(), registry.Options{})
	options := routing.DefaultConfig()
	options.MaxConcurrencyPerInstance = capacity
	options.Queue.Enabled = false
	sched, err := routing.NewScheduler(options, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sched.Close)
	s.EnableScheduler(reg, sched, registry.BreakerConfig{FailureThreshold: 100})
}

func extremeWait(t *testing.T, what string, condition func() bool) {
	t.Helper()
	limit := time.Now().Add(3 * time.Second)
	for !condition() {
		if time.Now().After(limit) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestExtreme13InterruptedConnections(t *testing.T) {
	t.Run("slow_chunked_upload", func(t *testing.T) {
		_, g, calls := extremeServer(t, nil, func(c *config.Config, _ *cache.Options) {
			c.Server.ReadBodyTimeoutMS = 100
		})
		address := strings.TrimPrefix(g.URL, "http://")
		var totals []float64
		for range 4 {
			conn, err := net.DialTimeout("tcp", address, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { conn.Close() })
			if err := conn.SetDeadline(time.Now().Add(1200 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer sk-test\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n{\r\n", extremeChat, address)
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			totals = append(totals, float64(time.Since(start))/float64(time.Millisecond))
			if resp.StatusCode != 408 || !resp.Close || calls.Load() != 0 {
				t.Fatalf("slow upload status=%d close=%t calls=%d", resp.StatusCode, resp.Close, calls.Load())
			}
			conn.Close()
		}
		extremePost(t, g, extremeChat, extremeJSON(t, extremeBody("recovery after slow uploads")), nil).expect(t, 200, "MISS")
		extremeRecord(t, map[string]any{"408_closed": 4, "timeout_ms": totals, "invalid_origin_calls": 0})
	})

	for _, mode := range []string{"cancel", "first_event_timeout", "eof", "502"} {
		t.Run(mode, func(t *testing.T) {
			released := make(chan struct{})
			var attempts atomic.Int64
			s, g, _ := extremeServer(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				first := attempts.Add(1) == 1
				if first && mode == "502" {
					w.WriteHeader(502)
					close(released)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				if first {
					defer close(released)
					if mode != "first_event_timeout" {
						fmt.Fprint(w, extremeSSE("content", "partial", ""))
					}
					if mode == "eof" {
						return
					}
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					return
				}
				fmt.Fprint(w, extremeSSE("content", "recovered", "")+extremeSSE("", "", "stop")+closureDone)
			}, func(c *config.Config, _ *cache.Options) {
				c.Retry.FirstChunkTimeoutMS = 250
			})
			extremeInstallScheduler(t, s, 1)
			initial := runtime.NumGoroutine()
			body := extremeStreamBody(t, "connection "+mode)
			status := 0
			start := time.Now()
			if mode == "cancel" {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				req := extremeRequest(t, ctx, http.MethodPost, g.URL+extremeChat, bytes.NewReader(body))
				resp, err := g.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				status = resp.StatusCode
				t.Cleanup(func() { resp.Body.Close() })
				got, err := bufio.NewReader(resp.Body).ReadString('\n')
				if err != nil || !strings.Contains(got, "partial") {
					t.Fatalf("%q %v", got, err)
				}
				start = time.Now()
				cancel()
				resp.Body.Close()
			} else {
				rep := extremePost(t, g, extremeChat, body, nil)
				status = rep.status
				switch mode {
				case "eof":
					got := extremeParseSSE(t, rep.body)
					if status != 200 || got.content != "partial" || got.done != 0 || got.errors != 1 {
						t.Fatalf("premature EOF became complete: %+v", got)
					}
				case "first_event_timeout":
					rep.expect(t, 503, "")
				case "502":
					rep.expect(t, 502, "")
				}
			}
			extremeWait(t, "upstream release", func() bool {
				select {
				case <-released:
					return true
				default:
					return false
				}
			})
			extremeWait(t, "all leases", func() bool {
				return s.reg.Get("e1").LiveWorkSnapshot().Concurrency == 0 && s.cache.Stats().InFlight == 0
			})
			releaseMS := float64(time.Since(start)) / float64(time.Millisecond)
			if s.cache.Stats().Stores != 0 {
				t.Fatal("partial response cached")
			}
			extremePost(t, g, extremeChat, body, nil).expect(t, 200, "MISS")
			extremePost(t, g, extremeChat, body, nil).expect(t, 200, "HIT")
			g.Client().CloseIdleConnections()
			extremeWait(t, "goroutine recovery", func() bool { return runtime.NumGoroutine() <= initial+6 })
			if attempts.Load() != 2 {
				t.Fatalf("origin calls %d", attempts.Load())
			}
			extremeRecord(t, map[string]any{"mode": mode, "http": status, "release_ms": releaseMS, "inflight_after": 0,
				"partial_stores": 0, "goroutines_before": initial, "goroutines_after": runtime.NumGoroutine()})
		})
	}
}
