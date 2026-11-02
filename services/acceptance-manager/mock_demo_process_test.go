package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// CI opts into this test only after building the four real binaries and their
// verified bundle. It never substitutes a synthetic HTTP server or fake metric.
func TestBundledMockDemoRealDirectAndGatewayProcesses(t *testing.T) {
	bundle := os.Getenv("ROUTECACHE_DEMO_TEST_BUNDLE")
	if bundle == "" {
		t.Skip("set ROUTECACHE_DEMO_TEST_BUNDLE to the built isolated bundle")
	}
	if !filepath.IsAbs(bundle) {
		t.Fatal("bundle must be absolute")
	}
	var manifest desktopManifest
	if e := readDemoJSON(filepath.Join(bundle, "local-demo", "runtime-manifest.json"), &manifest); e != nil {
		t.Fatal(e)
	}
	var managerPath string
	for _, f := range manifest.Files {
		if f.Role == "manager" {
			var e error
			managerPath, e = desktopVerifiedPath(bundle, f)
			if e != nil {
				t.Fatal(e)
			}
		}
	}
	if managerPath == "" {
		t.Fatal("manager missing")
	}
	state := t.TempDir()
	log, e := os.Create(filepath.Join(state, "manager.log"))
	if e != nil {
		t.Fatal(e)
	}
	defer log.Close()
	cmd := exec.Command(managerPath, "-desktop-mock", "-desktop-state", state, "-desktop-bundle", bundle)
	cmd.Stdout = log
	cmd.Stderr = log
	configureOwnedProcess(cmd)
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	var descriptor desktopDescriptor
	ready := false
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if readDemoJSON(filepath.Join(state, "runtime.json"), &descriptor) == nil {
			ready = true
			break
		}
		select {
		case e := <-exited:
			t.Fatalf("bootstrap exited: %v", e)
		default:
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Cleanup(func() {
		if !ready {
			_ = cmd.Process.Kill()
			return
		}
		token, e := readSecret(descriptor.TokenFile)
		if e == nil {
			req, _ := http.NewRequest("POST", descriptor.ManagerURL+"/api/v1/mock-demo/runtime/shutdown", nil)
			req.Header.Set("Authorization", "Bearer "+token)
			resp, e := (&http.Client{Timeout: time.Second}).Do(req)
			if e == nil {
				resp.Body.Close()
			}
		}
		select {
		case <-exited:
		case <-time.After(12 * time.Second):
			_ = cmd.Process.Kill()
		}
	})
	if !ready {
		t.Fatal("runtime descriptor not published")
	}
	token, e := readSecret(descriptor.TokenFile)
	if e != nil {
		t.Fatal(e)
	}
	request := func(method, path, key string, value any) []byte {
		t.Helper()
		body, _ := json.Marshal(value)
		req, _ := http.NewRequest(method, descriptor.ManagerURL+"/api/v1"+path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Idempotency-Key", key)
		resp, e := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer resp.Body.Close()
		b, e := io.ReadAll(io.LimitReader(resp.Body, 25<<20))
		if e != nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
			t.Fatalf("%s %s: %d %s %v", method, path, resp.StatusCode, b, e)
		}
		return b
	}
	q := demoRequest()
	q.Model = "routecache-demo"
	q.MockDemo.MaxRequests = 16
	q.Duration = 15
	var comparison MockComparison
	if e = json.Unmarshal(request("POST", "/mock-demo/comparisons", "real-process-comparison", q), &comparison); e != nil {
		t.Fatal(e)
	}
	deadline = time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		if e = json.Unmarshal(request("GET", "/mock-demo/comparisons/"+comparison.ID, "", nil), &comparison); e != nil {
			t.Fatal(e)
		}
		if comparisonTerminal(comparison.State) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if comparison.State != "finalized" || comparison.DirectTaskID == nil || comparison.GatewayTaskID == nil || *comparison.DirectTaskID == *comparison.GatewayTaskID || comparison.FormalAcceptance {
		t.Fatalf("comparison did not seal two distinct real arms: %+v", comparison)
	}
	for _, id := range []*string{comparison.DirectTaskID, comparison.GatewayTaskID} {
		var report struct {
			Accounting bool     `json:"accounting_sealed"`
			Formal     bool     `json:"formal_acceptance"`
			Snapshot   Snapshot `json:"snapshot"`
		}
		if e = json.Unmarshal(request("GET", "/tasks/"+*id+"/report", "", nil), &report); e != nil || !report.Accounting || report.Formal || report.Snapshot.Cumulative.Completed != 16 || report.Snapshot.Cumulative.TPOT.P99 != nil {
			t.Fatalf("real arm accounting/unit failed: %+v %v", report, e)
		}
		var process struct {
			PID int `json:"pid"`
		}
		if e = readJSONFile(filepath.Join(state, "data", "tasks", *id, "mock-process.json"), &process); e != nil || process.PID <= 0 {
			t.Fatal("Mock was not a real child process", e)
		}
	}
}
