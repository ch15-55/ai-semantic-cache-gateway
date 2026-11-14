package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const drainSignalRequests = 12

type drainSignalDeps struct {
	mu        sync.Mutex
	putIDs    map[string]bool
	errors    []string
	gate      chan struct{}
	gateOnce  sync.Once
	armed     atomic.Bool
	embedFail atomic.Bool
	putFail   atomic.Bool
	delayNS   atomic.Int64
	held      atomic.Int64
	inflight  atomic.Int64
	canceled  atomic.Int64
	embed503  atomic.Int64
	put503    atomic.Int64
	putPoints atomic.Int64
}

func (d *drainSignalDeps) release() { d.gateOnce.Do(func() { close(d.gate) }) }

func (d *drainSignalDeps) invalid(w http.ResponseWriter, message string) {
	d.mu.Lock()
	d.errors = append(d.errors, message)
	d.mu.Unlock()
	http.Error(w, message, http.StatusBadRequest)
}

func (d *drainSignalDeps) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/embed":
		if d.armed.Load() {
			d.inflight.Add(1)
			defer d.inflight.Add(-1)
			d.held.Add(1)
			select {
			case <-d.gate:
				d.held.Add(-1)
			case <-r.Context().Done():
				d.held.Add(-1)
				d.canceled.Add(1)
				return
			}
			if delay := time.Duration(d.delayNS.Load()); delay > 0 {
				timer := time.NewTimer(delay)
				defer timer.Stop()
				select {
				case <-timer.C:
				case <-r.Context().Done():
					d.canceled.Add(1)
					return
				}
			}
			if d.embedFail.Load() {
				d.embed503.Add(1)
				http.Error(w, "controlled embedding 503", http.StatusServiceUnavailable)
				return
			}
		}
		_, _ = io.WriteString(w, `{"data":[{"embedding":[1,0,0]}]}`)
	case "/rerank":
		_, _ = io.WriteString(w, `{"results":[{"index":0,"relevance_score":4.0}]}`)
	case "/collections/l3":
		_, _ = io.WriteString(w, `{"result":{"config":{"params":{"vectors":{"size":3}}}},"status":"green"}`)
	case "/collections/l3/points/scroll":
		_, _ = io.WriteString(w, `{"result":{"points":[],"next_page_offset":null},"status":"ok"}`)
	case "/collections/l3/index":
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	case "/collections/l3/points":
		var body struct {
			Points []struct {
				ID      string                     `json:"id"`
				Vector  []float64                  `json:"vector"`
				Payload map[string]json.RawMessage `json:"payload"`
			} `json:"points"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil || len(body.Points) != 1 {
			d.invalid(w, fmt.Sprintf("invalid single-point profile put: %v", err))
			return
		}
		for _, point := range body.Points {
			if point.ID == "" || len(point.Vector) != 3 || len(point.Payload) == 0 {
				d.invalid(w, "missing profile ID/vector/payload")
				return
			}
		}
		if d.putFail.Load() {
			d.put503.Add(1)
			http.Error(w, "controlled vector Put 503", http.StatusServiceUnavailable)
			return
		}
		d.mu.Lock()
		for _, point := range body.Points {
			if d.putIDs[point.ID] {
				d.errors = append(d.errors, "duplicate point ID")
			}
			d.putIDs[point.ID] = true
		}
		d.mu.Unlock()
		d.putPoints.Add(int64(len(body.Points)))
		_, _ = io.WriteString(w, `{"result":{"status":"completed"},"status":"ok"}`)
	case "/collections/l3/points/query":
		_, _ = io.WriteString(w, `{"result":{"points":[]},"status":"ok"}`)
	default:
		http.NotFound(w, r)
	}
}

type drainSignalProcess struct {
	cmd      *exec.Cmd
	done     chan struct{}
	waitErr  error
	exitedAt time.Time
	log      *os.File
	forced   bool
}

func (p *drainSignalProcess) reap(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
	default:
		p.forced = true
		if err := p.cmd.Process.Kill(); err != nil {
			t.Errorf("cleanup Kill own gateway: %v", err)
		}
		select {
		case <-p.done:
		case <-time.After(3 * time.Second):
			t.Errorf("own gateway did not reap after cleanup Kill")
		}
	}
	if err := p.log.Close(); err != nil {
		t.Errorf("close gateway log: %v", err)
	}
}

func drainSignalEnv(t *testing.T, primary, legacy string) string {
	t.Helper()
	a, b := os.Getenv(primary), os.Getenv(legacy)
	if a != "" {
		return a
	}
	return b
}

func drainSignalDir(t *testing.T) string {
	t.Helper()
	root := drainSignalEnv(t, "MAAS_DRAIN_E2E_ARTIFACTS", "MAAS_GATEWAY_ARTIFACTS_ROOT")
	if root != "" {
		if err := os.MkdirAll(root, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	path, err := os.MkdirTemp(root, "semantic-signal-")
	if err != nil {
		t.Fatal(err)
	}
	// Deliberately retained even on failure; the caller owns artifact retention.
	t.Logf("persistent_signal_artifacts=%s", path)
	return path
}

func drainSignalSource(root string) (map[string]string, error) {
	files := make(map[string]string)
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if entry.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(entry.Name(), ".go") && entry.Name() != "go.mod" && entry.Name() != "go.sum" {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		name, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		files[filepath.ToSlash(name)] = fmt.Sprintf("%x", sha256.Sum256(data))
		return nil
	})
	return files, err
}

func drainSignalProduction(files map[string]string) map[string]string {
	production := make(map[string]string)
	for name, digest := range files {
		name = strings.TrimPrefix(strings.ReplaceAll(name, "\\", "/"), "./")
		if (strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go")) || name == "go.mod" || name == "go.sum" {
			production[name] = strings.ToLower(digest)
		}
	}
	return production
}

func drainSignalSourceDiff(before, after map[string]string) map[string]any {
	diff := make(map[string]any)
	for name, value := range before {
		if after[name] != value {
			diff[name] = map[string]string{"provided": value, "current": after[name]}
		}
	}
	for name, value := range after {
		if _, found := before[name]; !found {
			diff[name] = map[string]string{"provided": "", "current": value}
		}
	}
	return diff
}

func drainSignalChildEnv() []string {
	var env []string
	for _, item := range os.Environ() {
		key := strings.ToUpper(strings.SplitN(item, "=", 2)[0])
		if strings.HasPrefix(key, "MAAS_TEST_INTERRUPT_") || key == "GOENV" || key == "GOWORK" || key == "GOTOOLCHAIN" {
			continue
		}
		env = append(env, item)
	}
	return append(env, "GOENV=off", "GOWORK=off", "GOTOOLCHAIN=local")
}

func drainSignalBinary(t *testing.T) (string, map[string]any) {
	t.Helper()
	dir := drainSignalDir(t)
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	sourceRoot := filepath.Clean(filepath.Join(cwd, "..", ".."))
	if _, err := os.Stat(filepath.Join(sourceRoot, "go.mod")); err != nil {
		t.Fatalf("test must run from cmd/gateway in its module: %v", err)
	}
	source, err := drainSignalSource(sourceRoot)
	if err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(dir, "source-go-sha256.json")
	manifestBytes := drainSignalJSON(t, source)
	if err := os.WriteFile(manifestPath, manifestBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	path := os.Getenv("MAAS_DRAIN_E2E_GATEWAY")
	expectedBinary := os.Getenv("MAAS_DRAIN_E2E_GATEWAY_SHA256")
	binaryEnv := "MAAS_DRAIN_E2E_GATEWAY"
	if path == "" {
		path, expectedBinary, binaryEnv = os.Getenv("MAAS_GATEWAY_TEST_BINARY"), os.Getenv("MAAS_GATEWAY_TEST_BINARY_SHA256"), "MAAS_GATEWAY_TEST_BINARY"
	}
	injected := path != ""
	var command []string
	if injected {
		if !filepath.IsAbs(path) {
			t.Fatal("injected binary requires an absolute path")
		}
	} else {
		path = filepath.Join(dir, "gateway.exe")
		goName := "go"
		if runtime.GOOS == "windows" {
			goName += ".exe"
		}
		goBin := filepath.Join(runtime.GOROOT(), "bin", goName)
		deadline := time.Now().Add(2 * time.Minute)
		if parent, ok := t.Deadline(); ok && parent.Add(-10*time.Second).Before(deadline) {
			deadline = parent.Add(-10 * time.Second)
		}
		if !time.Now().Before(deadline) {
			t.Fatal("parent test deadline leaves no bounded build/cleanup window")
		}
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		defer cancel()
		command = []string{goBin, "build", "-trimpath", "-buildvcs=false", "-mod=readonly", "-o", path, "."}
		cmd := exec.CommandContext(ctx, command[0], command[1:]...)
		cmd.Env = drainSignalChildEnv()
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("bounded gateway build: %v\n%s", err, output)
		}
	}
	after, err := drainSignalSource(sourceRoot)
	if err != nil || !bytes.Equal(manifestBytes, drainSignalJSON(t, after)) {
		t.Fatalf("source changed during binary intake/build: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	if expectedBinary != "" && digest != strings.ToLower(expectedBinary) {
		t.Fatal("binary SHA mismatch")
	}
	info, err := buildinfo.ReadFile(path)
	if err != nil {
		t.Fatalf("read gateway build identity: %v", err)
	}
	childRace := false
	for _, setting := range info.Settings {
		if setting.Key == "-race" {
			childRace = setting.Value == "true"
		}
	}
	identity := map[string]any{"path": path, "sha256": digest, "injected": injected, "binary_environment": binaryEnv, "expected_SHA_verified": expectedBinary != "", "build_command": command, "Go_version": info.GoVersion, "child_gateway_race": childRace, "parent_runtime": runtime.Version(),
		"test_source_root": sourceRoot, "source_go_manifest_path": manifestPath, "source_go_manifest_sha256": fmt.Sprintf("%x", sha256.Sum256(manifestBytes)), "source_go_files": len(source), "same_source_build": !injected, "injected_source_binding": "UNKNOWN unless caller supplies verified build/source evidence"}
	if providedPath := os.Getenv("MAAS_DRAIN_E2E_SOURCE_MANIFEST"); providedPath != "" {
		if !filepath.IsAbs(providedPath) {
			t.Fatal("source manifest must be an absolute flat FILES/GO SHA map")
		}
		raw, err := os.ReadFile(providedPath)
		if err != nil {
			t.Fatal(err)
		}
		var provided map[string]string
		if err := json.Unmarshal(bytes.TrimPrefix(raw, []byte{0xef, 0xbb, 0xbf}), &provided); err != nil {
			t.Fatalf("flat source SHA map: %v", err)
		}
		production := drainSignalProduction(provided)
		if len(production) == 0 {
			t.Fatal("provided source manifest contains no production Go/module files")
		}
		providedCopy := filepath.Join(dir, "provided-source-manifest.json")
		if err := os.WriteFile(providedCopy, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		diff := drainSignalSourceDiff(production, drainSignalProduction(source))
		identity["provided_source_manifest_path"], identity["provided_source_manifest_sha256"] = providedCopy, fmt.Sprintf("%x", sha256.Sum256(raw))
		identity["provided_production_equals_current"], identity["provided_production_differences"] = len(diff) == 0, diff
		identity["injected_source_binding"] = "Caller-supplied source map compared; binary-to-map build/archive proof remains caller-owned"
	}
	t.Logf("gateway_identity=%s", drainSignalJSON(t, identity))
	return path, identity
}

func drainSignalJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func drainSignalObject(t *testing.T, value any, field string) map[string]any {
	t.Helper()
	object, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("%s must be an object, got %T", field, value)
	}
	return object
}

func drainSignalInt(t *testing.T, object map[string]any, field string) int64 {
	t.Helper()
	value, ok := object[field].(json.Number)
	if !ok {
		t.Fatalf("%s missing or not a JSON number: %v", field, object[field])
	}
	n, err := value.Int64()
	if err != nil || n < 0 {
		t.Fatalf("%s must be a nonnegative integer: %v", field, value)
	}
	return n
}

func drainSignalBool(t *testing.T, object map[string]any, field string, expected bool) {
	t.Helper()
	value, ok := object[field].(bool)
	if !ok || value != expected {
		t.Fatalf("%s must be %t: %v", field, expected, object[field])
	}
}

func drainSignalElapsed(t *testing.T, event map[string]any) float64 {
	t.Helper()
	value, ok := event["elapsed_ms"].(json.Number)
	if !ok {
		t.Fatal("missing or mistyped elapsed_ms")
	}
	n, err := value.Float64()
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) || n < 0 {
		t.Fatalf("invalid elapsed_ms: %v", value)
	}
	return n
}

func drainSignalEvents(path string, complete bool) ([]map[string]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var events []map[string]any
	lines := bytes.Split(data, []byte("\n"))
	if complete && len(bytes.TrimSpace(lines[len(lines)-1])) != 0 {
		return nil, fmt.Errorf("unterminated final log line")
	}
	for _, line := range lines[:len(lines)-1] {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		decoder := json.NewDecoder(bytes.NewReader(line))
		decoder.UseNumber()
		var event map[string]any
		if err := decoder.Decode(&event); err != nil {
			return nil, fmt.Errorf("invalid complete JSON log: %w", err)
		}
		var extra any
		if err := decoder.Decode(&extra); err != io.EOF {
			return nil, fmt.Errorf("JSON log has trailing content: %v", err)
		}
		events = append(events, event)
	}
	return events, nil
}

func drainSignalNamed(events []map[string]any, name string) []map[string]any {
	var found []map[string]any
	for _, event := range events {
		if event["msg"] == name {
			found = append(found, event)
		}
	}
	return found
}

func drainSignalDebug(client *http.Client, url string) (map[string]any, error) {
	req, err := http.NewRequest(http.MethodGet, url+"/debug/cache", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer sk-drain-test")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("debug/cache status %d", resp.StatusCode)
	}
	decoder := json.NewDecoder(io.LimitReader(resp.Body, 1<<20))
	decoder.UseNumber()
	var object map[string]any
	if err := decoder.Decode(&object); err != nil {
		return nil, err
	}
	return object, nil
}

func TestGatewaySemanticShutdownDrainsBacklogOnSignal(t *testing.T) {
	bin, identity := drainSignalBinary(t)
	for _, scenario := range []string{"success", "embedding503", "put503", "total_budget_timeout"} {
		t.Run(scenario, func(t *testing.T) { runDrainSignalCase(t, bin, identity, scenario) })
	}
}

func runDrainSignalCase(t *testing.T, binary string, identity map[string]any, scenario string) {
	d := &drainSignalDeps{putIDs: make(map[string]bool), gate: make(chan struct{})}
	t.Cleanup(d.release)
	l3 := httptest.NewServer(http.HandlerFunc(d.serve))
	t.Cleanup(l3.Close)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health", "/v1/models":
			_, _ = io.WriteString(w, `{"status":"ok"}`)
		case "/metrics":
			w.WriteHeader(http.StatusOK)
		case "/v1/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"up-1","object":"chat.completion","model":"test-model","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"answer"}}],"usage":{"prompt_tokens":8,"completion_tokens":4,"total_tokens":12}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	dir := drainSignalDir(t)
	configPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(configPath, drainSignalJSON(t, drainSignalConfig(address, l3.URL, upstream.URL)), 0o600); err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(dir, "gateway.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	command := []string{binary, "-config", configPath, "-routing", "round_robin", "-semantic-shutdown-drain", "8s"}
	cmd := exec.Command(command[0], command[1:]...)
	cmd.Env = drainSignalChildEnv()
	cmd.SysProcAttr = gatewayProcessAttr()
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		t.Fatal(err)
	}
	p := &drainSignalProcess{cmd: cmd, done: make(chan struct{}), log: logFile}
	go func() { p.waitErr = cmd.Wait(); p.exitedAt = time.Now(); close(p.done) }()
	var before map[string]any
	var requested map[string]any
	var signalStart time.Time
	var signalDone chan error
	var signalCancel context.CancelFunc
	helperFinished := false
	t.Cleanup(func() {
		if signalCancel != nil {
			signalCancel()
		}
		if signalDone != nil && !helperFinished {
			select {
			case err := <-signalDone:
				helperFinished = true
				if err != nil {
					t.Errorf("signal helper failed during cleanup: %v", err)
				}
			case <-time.After(4 * time.Second):
				t.Errorf("own signal helper did not reap after cancellation")
			}
		}
		p.reap(t)
		d.release()
		deadline := time.Now().Add(2 * time.Second)
		for d.inflight.Load() != 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if d.inflight.Load() != 0 {
			t.Errorf("mock dependency still active after own gateway reap")
		}
		afterSource, sourceErr := drainSignalSource(identity["test_source_root"].(string))
		afterSourceHash := ""
		sourceUnchanged := false
		if sourceErr != nil {
			t.Errorf("post-test source audit: %v", sourceErr)
		} else {
			data := drainSignalJSON(t, afterSource)
			afterSourceHash = fmt.Sprintf("%x", sha256.Sum256(data))
			sourceUnchanged = afterSourceHash == identity["source_go_manifest_sha256"]
			if !sourceUnchanged {
				t.Errorf("source Go/module bytes changed during signal test")
			}
			if err := os.WriteFile(filepath.Join(dir, "source-go-after.json"), data, 0o600); err != nil {
				t.Errorf("write source post audit: %v", err)
			}
		}
		raw, err := os.ReadFile(logPath)
		if err != nil {
			t.Errorf("read raw gateway log: %v", err)
		}
		d.mu.Lock()
		unique := len(d.putIDs)
		mockErrors := append([]string(nil), d.errors...)
		d.mu.Unlock()
		exitCode := -1
		var exitedAt time.Time
		select {
		case <-p.done:
			exitCode = p.cmd.ProcessState.ExitCode()
			exitedAt = p.exitedAt
		default:
		}
		receipt := map[string]any{"case": scenario, "passed": !t.Failed(), "pid": p.cmd.Process.Pid, "exit_code": exitCode, "forced_cleanup": p.forced, "gateway_identity": identity, "command": command,
			"test_source_unchanged": sourceUnchanged, "source_go_after_sha256": afterSourceHash,
			"debug_before_signal": before, "requested_event": requested, "signal_start": signalStart, "exit_time": exitedAt,
			"helper_reaped": signalDone == nil || helperFinished, "unique_puts": unique, "put_points": d.putPoints.Load(), "embedding_503": d.embed503.Load(), "put_503": d.put503.Load(), "dependency_cancellations": d.canceled.Load(), "dependency_active_after_reap": d.inflight.Load(), "mock_errors": mockErrors, "raw_log_sha256": fmt.Sprintf("%x", sha256.Sum256(raw))}
		if !signalStart.IsZero() && !exitedAt.IsZero() {
			receipt["signal_to_exit_ms"] = float64(exitedAt.Sub(signalStart)) / float64(time.Millisecond)
		}
		data := drainSignalJSON(t, receipt)
		if err := os.WriteFile(filepath.Join(dir, "receipt.json"), data, 0o600); err != nil {
			t.Errorf("write receipt: %v", err)
		}
		t.Logf("signal_receipt=%s\nraw_gateway_log:\n%s", data, raw)
	})
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	t.Cleanup(client.CloseIdleConnections)
	base := "http://" + address
	readyDeadline := time.Now().Add(10 * time.Second)
	for {
		select {
		case <-p.done:
			t.Fatalf("gateway exited before ready: %v", p.waitErr)
		default:
		}
		debug, debugErr := drainSignalDebug(client, base)
		if debugErr == nil {
			semantic := drainSignalObject(t, debug["semantic_l3"], "semantic_l3")
			index := drainSignalObject(t, semantic["stage1_index"], "stage1_index")
			if index["ready"] == true {
				if drainSignalInt(t, index, "entries") != 0 {
					t.Fatal("fixture requires initially empty ready index")
				}
				break
			}
		}
		if time.Now().After(readyDeadline) {
			t.Fatalf("gateway/index never ready: %v", debugErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	d.armed.Store(true)
	for i := 0; i < drainSignalRequests; i++ {
		payload := map[string]any{"model": "test-model", "messages": []map[string]string{{"role": "user", "content": fmt.Sprintf("Unique drain question number %d please answer briefly?", i)}}, "temperature": 0, "max_tokens": 16, "stream": false}
		req, err := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", bytes.NewReader(drainSignalJSON(t, payload)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer sk-drain-test")
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("origin request %d: %v", i, err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("X-Cache-Status") != "MISS" {
			t.Fatalf("request %d must complete an origin MISS: status=%d cache=%q read=%v body=%s", i, resp.StatusCode, resp.Header.Get("X-Cache-Status"), readErr, body)
		}
	}
	profileDeadline := time.Now().Add(time.Second)
	for {
		var err error
		before, err = drainSignalDebug(client, base)
		if err != nil {
			t.Fatal(err)
		}
		semantic := drainSignalObject(t, before["semantic_l3"], "semantic_l3")
		rpc := drainSignalObject(t, semantic["rpc"], "rpc")
		background := drainSignalObject(t, rpc["background"], "background")
		lookup := drainSignalObject(t, rpc["lookup"], "lookup")
		if drainSignalInt(t, lookup, "embedding") != 0 {
			t.Fatal("foreground embedding cannot be used as profile evidence")
		}
		if drainSignalInt(t, semantic, "stores") != 0 || drainSignalInt(t, semantic, "failures") != 0 || drainSignalInt(t, semantic, "dropped_profiles") != 0 {
			t.Fatal("fixture profile completed/failed/dropped before signal barrier")
		}
		if drainSignalInt(t, background, "embedding") > 0 && d.held.Load() > 0 {
			break
		}
		if time.Now().After(profileDeadline) {
			t.Fatal("no observed background embedding held at the barrier")
		}
		time.Sleep(5 * time.Millisecond)
	}
	signalStart = time.Now()
	stopDeadline := signalStart.Add(10 * time.Second)
	if parent, ok := t.Deadline(); ok && parent.Before(stopDeadline.Add(4*time.Second)) {
		t.Fatal("parent test deadline must leave the full8s drain,2s external grace and4s cleanup")
	}
	ctx, cancel := context.WithDeadline(context.Background(), stopDeadline)
	defer cancel()
	signalCancel = cancel
	signalDone = make(chan error, 1)
	go func() { signalDone <- sendGatewayShutdownSignal(ctx, p.cmd.Process.Pid) }()
	var signalErr error
	for requested == nil {
		events, err := drainSignalEvents(logPath, false)
		if err != nil {
			t.Fatal(err)
		}
		requests := drainSignalNamed(events, "semantic_shutdown_drain_requested")
		if len(requests) > 1 {
			t.Fatal("duplicate drain_requested event")
		}
		if len(requests) == 1 {
			requested = requests[0]
			break
		}
		select {
		case signalErr = <-signalDone:
			helperFinished = true
			if signalErr != nil {
				t.Fatalf("signal helper: %v", signalErr)
			}
		case <-p.done:
			t.Fatalf("gateway exited before observable first drain snapshot: %v", p.waitErr)
		case <-ctx.Done():
			t.Fatal("missing drain_requested within the external stop deadline")
		case <-time.After(5 * time.Millisecond):
		}
	}
	if drainSignalInt(t, requested, "drain_budget_ms") != 8000 || drainSignalInt(t, requested, "queued_tasks_at_request") == 0 || drainSignalInt(t, requested, "active_work_at_request") == 0 || drainSignalInt(t, requested, "profile_failures_at_request") != 0 {
		t.Fatalf("invalid first drain snapshot: %+v", requested)
	}
	// The product event follows the actual first snapshot. Inject errors only now.
	switch scenario {
	case "embedding503":
		d.embedFail.Store(true)
	case "put503":
		d.putFail.Store(true)
	case "total_budget_timeout":
		d.delayNS.Store(int64(900 * time.Millisecond))
	}
	d.release()
	select {
	case <-p.done:
	case <-ctx.Done():
		t.Fatal("gateway did not exit within 8s drain + 2s external process grace")
	}
	if p.exitedAt.Sub(signalStart) > 10*time.Second {
		t.Fatal("external stop deadline exceeded")
	}
	if !helperFinished {
		select {
		case signalErr = <-signalDone:
		case <-ctx.Done():
			t.Fatal("signal helper did not reap")
		}
		helperFinished = true
	}
	if signalErr != nil {
		t.Fatalf("real signal helper failed: %v", signalErr)
	}
	events, err := drainSignalEvents(logPath, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(drainSignalNamed(events, "semantic_shutdown_drain_requested")) != 1 {
		t.Fatal("expected exactly one requested event")
	}
	success := drainSignalNamed(events, "semantic_shutdown_drained")
	failure := drainSignalNamed(events, "semantic_shutdown_failed")
	exitCode := p.cmd.ProcessState.ExitCode()
	var final map[string]any
	if scenario == "success" {
		if p.waitErr != nil || exitCode != 0 || len(success) != 1 || len(failure) != 0 {
			t.Fatalf("normal drain requires real exit0/drained1/failed0: exit=%d err=%v success=%d failure=%d", exitCode, p.waitErr, len(success), len(failure))
		}
		final = success[0]
	} else {
		if p.waitErr == nil || exitCode <= 0 || len(success) != 0 || len(failure) != 1 {
			t.Fatalf("failed drain requires nonzero exit/failed1/drained0: exit=%d err=%v success=%d failure=%d", exitCode, p.waitErr, len(success), len(failure))
		}
		final = failure[0]
		if message, ok := final["error"].(string); !ok || message == "" {
			t.Fatal("failed ack must retain an error")
		}
	}
	if drainSignalInt(t, final, "drain_budget_ms") != 8000 {
		t.Fatal("shared drain budget changed")
	}
	for _, field := range []string{"queued_tasks_at_request", "active_work_at_request"} {
		if drainSignalInt(t, final, field) != drainSignalInt(t, requested, field) {
			t.Fatalf("request snapshot changed: %s", field)
		}
	}
	drainSignalBool(t, final, "http_drained", true)
	drainSignalBool(t, final, "fanout_cleanup_after_http", true)
	drainSignalBool(t, final, "forced_cancel", scenario != "success")
	elapsed := drainSignalElapsed(t, final)
	if scenario == "total_budget_timeout" {
		if elapsed < 8000 || elapsed > 10000 {
			t.Fatalf("timeout must exhaust original8s within external grace: %v", elapsed)
		}
		drainSignalBool(t, final, "worker_joined", false)
		for _, field := range []string{"pending_semantic_tasks", "active_work_after_join", "profile_failures_during_drain"} {
			value, exists := final[field]
			if !exists || value != nil {
				t.Fatalf("unjoined snapshot must remain explicit null: %s=%v", field, value)
			}
		}
	} else {
		if elapsed > 8000 {
			t.Fatalf("8second drain deadline exceeded: %v", elapsed)
		}
		drainSignalBool(t, final, "worker_joined", true)
		if drainSignalInt(t, final, "pending_semantic_tasks") != 0 || drainSignalInt(t, final, "active_work_after_join") != 0 {
			t.Fatal("joined worker left pending or active work")
		}
		failures := drainSignalInt(t, final, "profile_failures_during_drain")
		if (scenario == "success" && failures != 0) || (scenario != "success" && failures == 0) {
			t.Fatal("wrong profile failure delta for scenario")
		}
	}
	d.mu.Lock()
	unique, mockErrors := len(d.putIDs), len(d.errors)
	d.mu.Unlock()
	if mockErrors != 0 {
		t.Fatal("invalid profile writes observed by fake storage")
	}
	switch scenario {
	case "success":
		if unique != drainSignalRequests || d.putPoints.Load() != drainSignalRequests {
			t.Fatalf("unique_puts=%d points=%d want12", unique, d.putPoints.Load())
		}
	case "embedding503":
		if d.embed503.Load() == 0 || unique != 0 || d.put503.Load() != 0 {
			t.Fatal("embedding503 path was not actually exercised")
		}
	case "put503":
		if d.put503.Load() == 0 || unique != 0 || d.embed503.Load() != 0 {
			t.Fatal("Put503 path was not actually exercised")
		}
	case "total_budget_timeout":
		if unique <= 0 || unique >= drainSignalRequests {
			t.Fatalf("timeout fixture needs real partial writeback: unique_puts=%d", unique)
		}
	}
}

func drainSignalConfig(listenAddr, l3URL, upstreamURL string) map[string]any {
	return map[string]any{
		"server": map[string]any{
			"listen":                 listenAddr,
			"read_header_timeout_ms": 5000,
		},
		"auth": map[string]any{
			"api_keys":        []string{"sk-drain-test"},
			"allow_anonymous": false,
		},
		"models": []any{
			map[string]any{
				"name":           "test-model",
				"backend_model":  "test-model",
				"cache_revision": "r1",
				"max_context":    8192,
				"endpoints": []any{
					map[string]any{"id": "up-1", "url": upstreamURL, "weight": 1},
				},
			},
		},
		"logging": map[string]any{"level": "info", "access_log": false},
		"routing": map[string]any{
			"weights": map[string]any{
				"gpu": 0.25, "concurrency": 0.25, "ewma_ttft": 0.2,
				"queue": 0.15, "context_mismatch": 0.15, "prefix_affinity": 0.0,
			},
			"log_decisions": false,
		},
		"breaker":   map[string]any{"failure_threshold": 3, "success_threshold": 2, "cooldown_ms": 5000},
		"collector": map[string]any{"health_interval_ms": 5000, "metrics_interval_ms": 5000},
		"prefix":    map[string]any{"enabled": false},
		"metrics":   map[string]any{"enabled": false},
		"rate_limit": map[string]any{
			"enabled": false,
		},
		"cache": map[string]any{
			"enabled": true,
			"l1":      map[string]any{"max_entries": 256, "ttl_seconds": 60},
			"l2":      map[string]any{"driver": "memory", "ttl_seconds": 60},
			"l3": map[string]any{
				"enabled":                      true,
				"mode":                         "enforce",
				"knowledge_revision":           "k1",
				"context_window_tokens":        32768,
				"chunk_tokens":                 2048,
				"chunk_overlap_tokens":         256,
				"dense_candidates":             20,
				"sparse_candidates":            20,
				"fused_candidates":             10,
				"rerank_candidates":            5,
				"profile_queue_capacity":       128,
				"max_entries":                  256,
				"ttl_seconds":                  600,
				"query_budget_ms":              1000,
				"disable_vector_snapshot_warm": true,
				"score": map[string]any{
					"question": 0.35, "evidence": 0.35, "session": 0.15, "slots": 0.15,
					"threshold": 0.7, "margin": 0.06,
				},
				"answer_guard": map[string]any{"enabled": true, "max_answer_bytes": 4096},
				"eviction":     map[string]any{"enabled": false},
				"query_memo":   map[string]any{"enabled": false},
				"stage1": map[string]any{
					"enabled":          true,
					"index_refresh_ms": 30000,
				},
				"embedding":    map[string]any{"endpoint": l3URL + "/embed", "model": "test-embed", "timeout_ms": 2000},
				"reranker":     map[string]any{"endpoint": l3URL + "/rerank", "model": "test-rerank", "timeout_ms": 2000},
				"vector_store": map[string]any{"driver": "qdrant", "address": l3URL, "collection": "l3"},
			},
		},
	}
}
