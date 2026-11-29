package api

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"maas-smart-gateway/internal/budget"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/estimate"
	"maas-smart-gateway/internal/routing"
)

func TestExtreme14ClassifierAndRedactor(t *testing.T) {
	rule := config.DefaultCascadeRule()
	p := newPIIRedactor(config.PIIRedactionConfig{Enabled: true}, nil)
	for _, tc := range []struct{ name, fragment, start, end string }{
		{"digits", "1", "138", "x"}, {"separators", "|;:", "", "!"},
		{"email_local", "a", "", "@example.test"}, {"id_like", "7", "110101", "X"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var samples []map[string]any
			for _, size := range []int{50000, 100000} {
				text := tc.start + strings.Repeat(tc.fragment, size/len(tc.fragment)) + tc.end
				msg := extremeJSON(t, extremeBody(text)["messages"])
				start := time.Now()
				got := routing.ClassifyCascade(&rule, routing.CascadeInput{Messages: msg})
				classify := time.Since(start)
				w := p.window()
				start = time.Now()
				for offset := 0; offset < len(text); offset += 127 {
					w.push(text[offset:min(offset+127, len(text))], false)
				}
				w.push("", true)
				redact := time.Since(start)
				samples = append(samples, map[string]any{"bytes": len(text), "classifier_ms": float64(classify) / float64(time.Millisecond),
					"redactor_ms": float64(redact) / float64(time.Millisecond)})
				if got.Tier != routing.CascadeStrong || classify >= 100*time.Millisecond || redact >= 100*time.Millisecond {
					t.Errorf("%s bytes=%d classify=%v redact=%v tier=%s", tc.name, len(text), classify, redact, got.Tier)
				}
			}
			extremeRecord(t, samples)
		})
	}
}

func TestExtreme15PIIAcrossFrames(t *testing.T) {
	const normal = "；订单=1234567890；版本=v1.2.345；Emoji=👩‍💻"
	const custom = "；定制=客​户42"
	const credentials = "手机=13812‍345678；证件=1101011990​03071234；卡=6222021234‍567890；邮箱=fixture​@example.test；密钥=sk-fixture‍1234567890"
	const expected = "手机=[REDACTED:phone]；证件=[REDACTED:id_card]；卡=[REDACTED:bank_card]；邮箱=[REDACTED:email]；密钥=[REDACTED:api_key]" + normal + "；定制=[REDACTED:customer]"
	chars := []rune(credentials + normal + custom)
	var wire strings.Builder
	frames := 0
	for i := 0; i < len(chars); {
		next := min(i+1+frames%3, len(chars))
		frame := extremeSSE("content", string(chars[i:next]), "")
		frame = strings.ReplaceAll(frame, "‍", `\u200d`)
		frame = strings.ReplaceAll(frame, "​", `\u200b`)
		wire.WriteString(frame)
		frames++
		i = next
	}
	wire.WriteString(extremeSSE("", "", "stop") + closureDone)
	_, g, calls := extremeServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, wire.String())
	}, func(c *config.Config, _ *cache.Options) {
		c.Security.PIIRedaction = config.PIIRedactionConfig{Enabled: true, Mode: "block",
			CustomPatterns: []config.PIICustomRule{{Name: "customer", Pattern: `客\x{200b}户42`}}}
	})
	body := extremeStreamBody(t, "redaction stream fixture")
	for _, status := range []string{"MISS", "HIT"} {
		res := extremePost(t, g, extremeChat, body, nil)
		res.expect(t, 200, status)
		got := extremeParseSSE(t, res.body)
		if got.content != expected || got.done != 1 || got.errors != 0 {
			t.Fatalf("%s cross-frame output: %q", status, got.content)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("origin calls=%d", calls.Load())
	}
	extremeRecord(t, map[string]any{"input_data_frames": frames, "masked_fields": 6, "unmodified_controls": 3, "bad_frames": 0, "plaintext_remaining": 0})
}

func TestExtreme17ConcurrentTagFence(t *testing.T) {
	entered, unblock := make(chan struct{}), make(chan struct{})
	var blocked sync.Once
	s, g, calls := extremeServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		marker := "new"
		if bytes.Contains(b, []byte("held response")) {
			blocked.Do(func() {
				close(entered)
				select {
				case <-unblock:
					marker = "stale"
				case <-r.Context().Done():
				}
			})
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, closureJSON(marker, "stop"))
	}, func(_ *config.Config, o *cache.Options) { o.Tags = cache.TagOptions{Enabled: true} })
	var release sync.Once
	defer release.Do(func() { close(unblock) })
	tag := func(label string, other bool) func(*http.Request) {
		return func(r *http.Request) {
			r.Header.Set(cacheTagsHeader, label)
			if other {
				r.Header.Set("Authorization", "Bearer sk-other")
			}
		}
	}
	target := extremeJSON(t, extremeBody("held response"))
	scoped := extremeJSON(t, extremeBody("concurrent unaffected entry"))
	extremePost(t, g, extremeChat, scoped, tag("other", false)).expect(t, 200, "MISS")
	extremePost(t, g, extremeChat, scoped, tag("changed", true)).expect(t, 200, "MISS")
	oldReq := extremeRequest(t, t.Context(), http.MethodPost, g.URL+extremeChat, bytes.NewReader(target))
	tag("changed", false)(oldReq)
	old := make(chan string, 1)
	go func() {
		resp, err := g.Client().Do(oldReq)
		if err != nil {
			old <- err.Error()
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		old <- string(b)
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("old generation never entered origin")
	}

	start := make(chan struct{})
	var readers sync.WaitGroup
	failures := make(chan string, 192)
	for worker := range 8 {
		readers.Go(func() {
			<-start
			for range 24 {
				req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, g.URL+extremeChat, bytes.NewReader(scoped))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer sk-test")
				if worker%2 == 0 {
					tag("other", false)(req)
				} else {
					tag("changed", true)(req)
				}
				resp, err := g.Client().Do(req)
				if err != nil {
					failures <- err.Error()
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode != 200 || resp.Header.Get("X-Cache-Status") != "HIT" {
					failures <- fmt.Sprint(resp.StatusCode, " ", resp.Header)
				}
			}
		})
	}
	close(start)
	for range 12 {
		extremePost(t, g, "/admin/cache/invalidate-tags", []byte(`{"tenant":"tenant-a","tags":["changed"]}`), func(r *http.Request) {
			r.Header.Set("Authorization", "Bearer operator")
		}).expect(t, 200, "")
	}
	release.Do(func() { close(unblock) })
	select {
	case raw := <-old:
		if !strings.Contains(raw, "stale") {
			t.Fatalf("old client did not complete: %s", raw)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("old client did not return")
	}
	readers.Wait()
	close(failures)
	for fail := range failures {
		t.Errorf("unrelated entry was affected: %s", fail)
	}
	fresh := extremePost(t, g, extremeChat, target, tag("changed", false))
	fresh.expect(t, 200, "MISS")
	replay := extremePost(t, g, extremeChat, target, tag("changed", false))
	replay.expect(t, 200, "HIT")
	if !bytes.Equal(replay.body, fresh.body) || bytes.Contains(replay.body, []byte("stale")) || calls.Load() != 4 {
		t.Fatalf("stale response raced cache: %s, origin calls=%d", replay.body, calls.Load())
	}
	stats := s.cache.Stats()
	if stats.StaleStores != 1 || stats.Stores != 3 {
		t.Fatalf("generation fence: blocked=%d stores=%d", stats.StaleStores, stats.Stores)
	}
	extremeRecord(t, map[string]any{"invalidations": 12, "unrelated_hits": 192, "stale_writebacks_blocked": stats.StaleStores,
		"stale_writebacks_reused": 0, "origin_calls": calls.Load()})
}

func TestExtreme20ConcurrentBudget(t *testing.T) {
	const approved = 20
	const other = 16
	body := extremeBody("budget boundary")
	raw := extremeJSON(t, body)
	input := estimate.New().EstimateContextTokens("m1", raw)
	tokens := int64(input) + 8
	s, g, calls := extremeServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"budget","choices":[{"index":0,"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":%d,"completion_tokens":8}}`, input)
	}, func(c *config.Config, o *cache.Options) {
		o.Policy.Enabled = false
		extra := tokens * 200
		c.Budget = config.BudgetConfig{Enabled: true, DefaultTPMLimit: tokens * approved,
			Tenants:      map[string]config.BudgetTenant{"tenant-b": {TPMLimit: &extra}},
			ModelPricing: map[string]config.ModelPricing{"m1": {InputPer1KUSD: 1, OutputPer1KUSD: 1}}}
	})
	start := make(chan struct{})
	var jobs sync.WaitGroup
	type result struct {
		tenant string
		status int
		err    error
	}
	results := make(chan result, 100+other)
	for i := range 100 + other {
		jobs.Go(func() {
			<-start
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, g.URL+extremeChat, bytes.NewReader(raw))
			tenant, key := "tenant-a", "sk-test"
			if i >= 100 {
				tenant, key = "tenant-b", "sk-other"
			}
			req.Header.Set("Authorization", "Bearer "+key)
			req.Header.Set("Content-Type", "application/json")
			resp, err := g.Client().Do(req)
			if err != nil {
				results <- result{tenant, 0, err}
				return
			}
			b, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == 429 && (!bytes.Contains(b, []byte(budget.TPMExceeded)) || resp.Header.Get("Retry-After") == "") {
				err = fmt.Errorf("malformed quota response: %s", b)
			}
			results <- result{tenant, resp.StatusCode, err}
		})
	}
	close(start)
	jobs.Wait()
	close(results)
	counts := map[string]map[int]int{"tenant-a": {}, "tenant-b": {}}
	for item := range results {
		if item.err != nil {
			t.Error(item.err)
		}
		counts[item.tenant][item.status]++
	}
	if counts["tenant-a"][200] != approved || counts["tenant-a"][429] != 100-approved ||
		counts["tenant-b"][200] != other || calls.Load() != approved+other {
		t.Fatalf("quota results: %v, origins=%d", counts, calls.Load())
	}
	req := extremeRequest(t, t.Context(), http.MethodGet, g.URL+"/admin/budget", nil)
	req.Header.Set("Authorization", "Bearer operator")
	ledger := extremeRead(t, g, req)
	ledger.expect(t, 200, "")
	var snapshot budget.Ledger
	if err := json.Unmarshal(ledger.body, &snapshot); err != nil {
		t.Fatal(err)
	}
	for tenant, n := range map[string]int{"tenant-a": approved, "tenant-b": other} {
		got := snapshot.Tenants[tenant]
		want := int64(n) * tokens
		if got.CurrentTPM != want || got.ReservedTPM != 0 || got.ReservedUSD != 0 ||
			math.Abs(got.SpentUSD-float64(want)/1000) > 1e-9 {
			t.Fatalf("tenant %s ledger=%+v", tenant, got)
		}
	}
	spend := extremeCounter(t, s, "routecache_tenant_spend_usd_total", map[string]string{"tenant": "tenant-a", "model": "m1", "cache_hit": "false"})
	rejected := extremeCounter(t, s, "routecache_tenant_budget_rejected_total", map[string]string{"tenant": "tenant-a", "reason": budget.TPMExceeded})
	if math.Abs(spend-snapshot.Tenants["tenant-a"].SpentUSD) > 1e-9 || rejected != 100-approved {
		t.Fatalf("metrics spend=%g rejected=%g", spend, rejected)
	}
	extremeRecord(t, map[string]any{"concurrent_http": counts, "origin_calls": calls.Load(), "tokens_per_accepted": tokens,
		"ledger": snapshot.Tenants, "prometheus_a_rejected": rejected, "prometheus_a_spend": spend})
}

func extremeCounter(t *testing.T, s *Server, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := s.metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, sample := range family.Metric {
			match := 0
			for _, label := range sample.Label {
				if value, ok := labels[label.GetName()]; ok && value == label.GetValue() {
					match++
				}
			}
			if match == len(labels) {
				return sample.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestExtreme21ConcurrentReload(t *testing.T) {
	const streams = 12
	var steps [10]chan struct{}
	for i := range steps {
		steps[i] = make(chan struct{})
	}
	first := make(chan struct{}, streams)
	s, g, calls := extremeServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, extremeSSE("content", "start:", ""))
		w.(http.Flusher).Flush()
		first <- struct{}{}
		for i, ch := range steps {
			select {
			case <-ch:
			case <-r.Context().Done():
				return
			}
			io.WriteString(w, extremeSSE("content", fmt.Sprint(i), ""))
			w.(http.Flusher).Flush()
		}
		io.WriteString(w, extremeSSE("", "", "stop")+closureDone)
	}, func(c *config.Config, _ *cache.Options) {
		if err := c.Validate(); err != nil {
			t.Fatal(err)
		}
	})
	extremeInstallScheduler(t, s, streams)
	var jobs sync.WaitGroup
	results := make(chan string, streams)
	observed := make(chan struct{}, streams)
	for i := range streams {
		raw := extremeStreamBody(t, fmt.Sprintf("active stream %d", i))
		req := extremeRequest(t, t.Context(), http.MethodPost, g.URL+extremeChat, bytes.NewReader(raw))
		jobs.Go(func() {
			resp, err := g.Client().Do(req)
			if err != nil {
				results <- err.Error()
				return
			}
			defer resp.Body.Close()
			scanner := bufio.NewScanner(resp.Body)
			var all strings.Builder
			if !scanner.Scan() || !strings.Contains(scanner.Text(), "start:") {
				results <- "stream did not start"
				return
			}
			all.WriteString(scanner.Text() + "\n")
			observed <- struct{}{}
			for scanner.Scan() {
				all.WriteString(scanner.Text() + "\n")
			}
			if err := scanner.Err(); err != nil {
				results <- err.Error()
				return
			}
			results <- all.String()
		})
	}
	t.Cleanup(func() { g.CloseClientConnections() })
	for range streams {
		select {
		case <-observed:
		case <-time.After(4 * time.Second):
			t.Fatal("streams did not fill all slots")
		}
	}
	if got := s.reg.Get("e1").LiveWorkSnapshot().Concurrency; got != streams {
		t.Fatalf("inflight=%d", got)
	}
	for i, ch := range steps {
		before, _, _ := s.inferenceConfig()
		generation := s.generation
		value := i + 1
		status := 200
		if i%2 == 1 {
			value = -1
			status = 400
		}
		raw := fmt.Appendf(nil, `{"patch":{"routing":{"weights":{"gpu":%d}}}}`, value)
		extremePost(t, g, "/admin/config/reload", raw, func(r *http.Request) {
			r.Header.Set("Authorization", "Bearer operator")
		}).expect(t, status, "")
		after, _, _ := s.inferenceConfig()
		if status == 400 && (before != after || generation != s.generation) ||
			status == 200 && (s.generation != generation+1 || after.Routing.Weights.GPU != float64(value)) {
			t.Fatalf("reload %d was non-atomic", i)
		}
		close(ch)
	}
	jobs.Wait()
	close(results)
	for wire := range results {
		stream := extremeParseSSE(t, []byte(wire))
		if stream.content != "start:0123456789" || stream.done != 1 || stream.errors != 0 {
			t.Fatalf("reload broke stream: %.160s", wire)
		}
	}
	if calls.Load() != streams {
		t.Fatalf("origin calls=%d", calls.Load())
	}
	extremeRecord(t, map[string]any{"concurrent_streams": streams, "accepted_patches": 5, "atomic_rejections": 5, "generation_after": s.generation, "interrupted_streams": 0})
}
