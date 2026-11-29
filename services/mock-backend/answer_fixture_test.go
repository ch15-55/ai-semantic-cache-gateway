package main

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

const fixtureTestRequest = `{"model":"test-model","messages":[{"role":"user","content":"配置里的 L2 TTL 是多少？"}],"temperature":0,"max_tokens":128,"stream":true}`

func fixtureTestFile(t *testing.T, raw string) string {
	t.Helper()
	name := filepath.Join(t.TempDir(), "answers.json")
	if err := os.WriteFile(name, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	return name
}

func TestAnswerFixtureFullIdentityAndTransport(t *testing.T) {
	original, err := fixtureRequestKey([]byte(fixtureTestRequest))
	if err != nil {
		t.Fatal(err)
	}
	variants := []string{
		strings.Replace(fixtureTestRequest, `"stream":true`, `"stream":false,"stream_options":{"include_usage":true}`, 1),
		`{"stream":true,"max_tokens":128,"temperature":0,"messages":[{"content":"配置里的 L2 TTL 是多少？","role":"user"}],"model":"test-model"}`,
	}
	for _, raw := range variants {
		key, err := fixtureRequestKey([]byte(raw))
		if err != nil || key != original {
			t.Fatal("equivalent object order or transport changed fixture identity")
		}
	}
	for name, raw := range map[string]string{
		"model":             strings.Replace(fixtureTestRequest, "test-model", "other-model", 1),
		"messages":          strings.Replace(fixtureTestRequest, "L2", "L1", 1),
		"temperature":       strings.Replace(fixtureTestRequest, `"temperature":0`, `"temperature":1`, 1),
		"limit":             strings.Replace(fixtureTestRequest, `"max_tokens":128`, `"max_tokens":64`, 1),
		"absence":           strings.Replace(fixtureTestRequest, `"temperature":0,`, "", 1),
		"unknown_parameter": strings.TrimSuffix(fixtureTestRequest, "}") + `,"seed":7}`,
		"nested_extra":      strings.Replace(fixtureTestRequest, `"role":"user"`, `"role":"user","name":"different"`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			key, err := fixtureRequestKey([]byte(raw))
			if err != nil || key == original {
				t.Fatal("generation input difference collapsed")
			}
		})
	}
}

func TestAnswerFixtureRejectsAmbiguousJSONAndFiles(t *testing.T) {
	for _, raw := range []string{`{"x":1,"x":2}`, `{"x":{"a":1,"a":2}}`, `{} {}`, `{"text":"\ud800"}`, `{"text":"�"}`} {
		if _, err := fixtureRequestKey([]byte(raw)); err == nil {
			t.Fatalf("ambiguous input accepted: %s", raw)
		}
	}
	doc := `{"schema":"routecache-mock-answers-v1","entries":[{"request":` + fixtureTestRequest + `,"answer":"1800秒"}]}`
	fixture, err := loadAnswerFixture(fixtureTestFile(t, doc), 1<<20)
	if err != nil || len(fixture.answers) != 1 || len(fixture.sha256) != 64 {
		t.Fatalf("valid fixture failed: %v", err)
	}
	if _, err := loadAnswerFixture(fixtureTestFile(t, doc), 10); err == nil {
		t.Fatal("size limit ignored")
	}
	for name, raw := range map[string]string{
		"unknown_field":     strings.Replace(doc, `"schema":`, `"unexpected":true,"schema":`, 1),
		"wrong_schema":      strings.Replace(doc, "routecache-mock-answers-v1", "other", 1),
		"empty_answer":      strings.Replace(doc, "1800秒", "", 1),
		"duplicate_request": strings.TrimSuffix(doc, "]}") + `,{"request":` + strings.Replace(fixtureTestRequest, `"stream":true`, `"stream":false`, 1) + `,"answer":"different"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := loadAnswerFixture(fixtureTestFile(t, raw), 1<<20); err == nil {
				t.Fatal("invalid fixture accepted")
			}
		})
	}
	t.Setenv("MAAS_GATEWAY_PROJECT_ROOT", "")
	if _, err := loadAnswerFixture("relative.json", 1<<20); err == nil {
		t.Fatal("relative fixture depended on cwd")
	}
}

func TestPrehashedFixtureReturnsLengthOnBothTransports(t *testing.T) {
	raw := strings.Replace(fixtureTestRequest, `"max_tokens":128`, `"max_tokens":8`, 1)
	key, err := fixtureRequestKey([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	doc := `{"schema":"routecache-mock-answers-v2","entries":[{"request_sha256":"` + key + `","answer":"已达长度上限","finish_reason":"length"}]}`
	fixture, err := loadAnswerFixture(fixtureTestFile(t, doc), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	e := testEngine()
	e.answerFixture = fixture
	e.tpot = 0
	var logs lockedBuffer
	oldOutput := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(oldOutput)
	for _, body := range []string{raw, strings.Replace(raw, `"stream":true`, `"stream":false`, 1)} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Request-Id", "prehashed-length-fixture-test")
		e.handleChat(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"finish_reason":"length"`) {
			t.Fatalf("length fixture response: status=%d body=%s", rec.Code, rec.Body.String())
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for bytes.Count(logs.waitForByte(0), []byte(`"request_id":"prehashed-length-fixture-test"`)) < 2 {
		if time.Now().After(deadline) {
			t.Fatal("prehashed fixture stage logs did not drain")
		}
		time.Sleep(time.Millisecond)
	}
	for _, bad := range []string{strings.ToUpper(key), key[:63]} {
		if _, err := loadAnswerFixture(fixtureTestFile(t, strings.Replace(doc, key, bad, 1)), 1<<20); err == nil {
			t.Fatalf("accepted malformed or noncanonical fixture hash %q", bad)
		}
	}
	if _, err := loadAnswerFixture(fixtureTestFile(t, strings.Replace(doc, `"length"`, `"tool_calls"`, 1)), 1<<20); err == nil {
		t.Fatal("accepted invalid fixture finish reason")
	}
}

func TestAnswerFixtureRenderingPreservesDecodeWork(t *testing.T) {
	for _, answer := range []string{"1800秒", "512维", "😀中文答案比一个工作单位长"} {
		for _, units := range []int{1, 2, 8, 128} {
			tokens := answerFixtureTokens(answer, units)
			steps, events := 0, 0
			var text strings.Builder
			if !streamMockTokens(tokens, 1, func() bool { steps++; return true }, func(chunk string) bool {
				if chunk == "" || !utf8.ValidString(chunk) {
					t.Fatal("empty or invalid UTF-8 event")
				}
				events++
				text.WriteString(chunk)
				return true
			}) {
				t.Fatal("stream failed")
			}
			if steps != units || events != units || strings.TrimRight(text.String(), " ") != answer {
				t.Fatal("rendering changed modeled work or answer")
			}
		}
	}
}

func TestAnswerFixtureHTTPAndLegacyIsolation(t *testing.T) {
	// The engine logs asynchronously. Drain our records before restoring the
	// global logger so later logging tests cannot capture this test's requests.
	var logs lockedBuffer
	oldOutput := log.Writer()
	log.SetOutput(&logs)
	handled := 0
	t.Cleanup(func() {
		defer log.SetOutput(oldOutput)
		deadline := time.Now().Add(2 * time.Second)
		for {
			logs.mu.Lock()
			count := bytes.Count(logs.b.Bytes(), []byte(`"event":"mock_request_stages"`))
			logs.mu.Unlock()
			if count == handled {
				return
			}
			if time.Now().After(deadline) {
				t.Error("fixture request stage records did not drain")
				return
			}
			time.Sleep(time.Millisecond)
		}
	})
	key, err := fixtureRequestKey([]byte(fixtureTestRequest))
	if err != nil {
		t.Fatal(err)
	}
	fixture := &answerFixture{answers: map[string]string{key: "1800秒"}, sha256: strings.Repeat("a", 64)}
	run := func(e *Engine, body string) *httptest.ResponseRecorder {
		e.tokensMin, e.tokensMax = 128, 128
		e.queueThreshold = 100
		e.baseLatency = 0
		e.tpot = 0
		rec := httptest.NewRecorder()
		e.handleChat(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
		handled++
		return rec
	}
	e := newEngine("truth-node")
	e.answerFixture = fixture
	stream := run(e, fixtureTestRequest)
	if stream.Code != 200 {
		t.Fatalf("fixture stream failed: %d %s", stream.Code, stream.Body.String())
	}
	events := 0
	var text strings.Builder
	for _, line := range strings.Split(stream.Body.String(), "\n") {
		if !strings.HasPrefix(line, "data: ") || strings.TrimSpace(line) == "data: [DONE]" {
			continue
		}
		var response chatResponse
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &response); err != nil {
			t.Fatal(err)
		}
		for _, choice := range response.Choices {
			if choice.Delta != nil {
				if content, ok := choice.Delta.Content.(string); ok && content != "" {
					events++
					text.WriteString(content)
				}
			}
		}
	}
	// The legacy transport batches eight modeled decode units per SSE event.
	if events != 16 || strings.TrimRight(text.String(), " ") != "1800秒" {
		t.Fatalf("unexpected answer/events: %d", events)
	}
	nonstream := run(e, strings.Replace(fixtureTestRequest, `"stream":true`, `"stream":false`, 1))
	var response chatResponse
	if json.Unmarshal(nonstream.Body.Bytes(), &response) != nil || response.Usage.CompletionTokens != 128 || response.Choices[0].Message.Content != text.String() {
		t.Fatal("SSE and JSON differ")
	}
	changed := strings.Replace(fixtureTestRequest, "L2", "L1", 1)
	if got := run(e, changed); got.Code != 422 {
		t.Fatal("unmatched fixture request did not fail closed")
	}
	e.answerFixtureMiss = "legacy"
	fallback := run(e, changed)
	if fallback.Code != 200 || !bytes.Contains(fallback.Body.Bytes(), []byte("[mock:truth-node]")) {
		t.Fatal("explicit legacy fallback failed")
	}
	e.answerFixture = nil
	legacy := run(e, fixtureTestRequest)
	if legacy.Code != 200 || !bytes.Contains(legacy.Body.Bytes(), []byte("[mock:truth-node]")) {
		t.Fatal("disabled fixture changed legacy behavior")
	}
	// Keep the content and execution API compatible with direct engine callers.
	req := &chatRequest{Model: "test-model", fixtureAnswer: new(string)}
	*req.fixtureAnswer = "2条"
	stage := &requestStageLog{FirstContentElapsedMS: -1}
	rec := httptest.NewRecorder()
	e.streamResponse(rec, httptest.NewRequest(http.MethodPost, "/", nil), req, 1, 8, time.Now(), stage)
	if stage.OutputWorkUnits != 8 {
		t.Fatal("fixture changed generation accounting")
	}
}
