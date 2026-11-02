package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type desktopFile struct {
	Role    string `json:"role"`
	Path    string `json:"path"`
	Bytes   int64  `json:"bytes"`
	SHA256  string `json:"sha256"`
	Version string `json:"version"`
}
type desktopManifest struct {
	Schema        string        `json:"schema"`
	Version       string        `json:"version"`
	Files         []desktopFile `json:"files"`
	GatewayConfig desktopFile   `json:"gateway_config"`
}
type desktopDescriptor struct {
	Schema            string    `json:"schema"`
	Version           string    `json:"version"`
	State             string    `json:"state"`
	ManagerURL        string    `json:"manager_url"`
	TokenFile         string    `json:"management_token_file"`
	ResourceID        string    `json:"resource_id"`
	ManagerPID        int       `json:"manager_pid"`
	ManagerStarted    time.Time `json:"manager_started_at"`
	ManagerExecutable string    `json:"manager_executable"`
	ManagerSHA256     string    `json:"manager_sha256"`
	GatewayPID        int       `json:"gateway_pid"`
	GatewayStarted    time.Time `json:"gateway_started_at"`
	GatewayExecutable string    `json:"gateway_executable"`
	GatewaySHA256     string    `json:"gateway_sha256"`
	ManifestSHA256    string    `json:"manifest_sha256"`
}
type desktopRuntime struct {
	state       string
	lock        *os.File
	listener    net.Listener
	gateway     *exec.Cmd
	gatewayDone chan error
	log         *os.File
	descriptor  desktopDescriptor
	once        sync.Once
	stopError   error
}

func readDemoJSON(path string, v any) error {
	f, e := os.Open(path)
	if e != nil {
		return e
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil || st.Size() > 25<<20 {
		return errors.New("private JSON exceeds 25 MiB")
	}
	d := json.NewDecoder(io.LimitReader(f, (25<<20)+1))
	if e = d.Decode(v); e != nil {
		return e
	}
	if d.Decode(&struct{}{}) != io.EOF {
		return errors.New("invalid trailing JSON")
	}
	return nil
}
func desktopVerifiedPath(root string, f desktopFile) (string, error) {
	if f.Path == "" || filepath.IsAbs(f.Path) || strings.Contains(f.Path, ":") || len(f.SHA256) != 64 {
		return "", errors.New("runtime manifest contains invalid relative path/hash")
	}
	p := filepath.Join(root, filepath.FromSlash(f.Path))
	rel, e := filepath.Rel(root, p)
	if e != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return "", errors.New("runtime path escapes bundle")
	}
	real, e := filepath.EvalSymlinks(p)
	if e != nil {
		return "", fmt.Errorf("runtime file %s unavailable: %w", f.Role, e)
	}
	base, e := filepath.EvalSymlinks(root)
	if e != nil {
		return "", e
	}
	rel, e = filepath.Rel(base, real)
	if e != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return "", errors.New("runtime symlink escapes bundle")
	}
	st, e := os.Stat(real)
	if e != nil || !st.Mode().IsRegular() || st.Size() != f.Bytes || hashFile(real) != f.SHA256 {
		return "", fmt.Errorf("runtime file %s size/SHA256 mismatch", f.Role)
	}
	return real, nil
}
func privateText(path, text string) error {
	f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	_, e = f.WriteString(text)
	if e == nil {
		e = f.Sync()
	}
	ce := f.Close()
	if e == nil {
		e = ce
	}
	return e
}
func reserveDesktopPort() (net.Listener, error) { return net.Listen("tcp", "127.0.0.1:0") }
func bootstrapDesktop(state, bundle string) (Config, *desktopRuntime, error) {
	var c Config
	if !filepath.IsAbs(state) || !filepath.IsAbs(bundle) {
		return c, nil, errors.New("-desktop-state and -desktop-bundle must be absolute")
	}
	if e := os.MkdirAll(state, 0700); e != nil {
		return c, nil, e
	}
	lock, e := exclusiveLock(filepath.Join(state, "bootstrap.lock"))
	if e != nil {
		return c, nil, errors.New("desktop runtime already has an owner; validate its runtime.json before reusing")
	}
	d := &desktopRuntime{state: state, lock: lock}
	ok := false
	defer func() {
		if !ok {
			_ = d.close(false)
		}
	}()
	for _, name := range []string{"runtime.json", "resource.lock.json", "bootstrap-pending.json"} {
		if _, e := os.Stat(filepath.Join(state, name)); e == nil {
			return c, nil, fmt.Errorf("existing %s requires ownership/reconciliation check; not adopting any process", name)
		} else if !os.IsNotExist(e) {
			return c, nil, e
		}
	}
	manifestPath := filepath.Join(bundle, "local-demo", "runtime-manifest.json")
	var manifest desktopManifest
	if e = readDemoJSON(manifestPath, &manifest); e != nil {
		return c, nil, fmt.Errorf("runtime manifest unavailable: %w", e)
	}
	if manifest.Schema != "routecache_local_demo_runtime_v1" || manifest.Version != version || len(manifest.Files) != 4 {
		return c, nil, errors.New("runtime manifest schema/version/4-executable inventory mismatch")
	}
	paths := map[string]string{}
	files := map[string]desktopFile{}
	for _, f := range manifest.Files {
		if f.Role != "manager" && f.Role != "gateway" && f.Role != "mock" && f.Role != "loadgen" {
			return c, nil, errors.New("runtime manifest unknown executable role")
		}
		if _, exists := paths[f.Role]; exists || f.Version != version {
			return c, nil, errors.New("runtime manifest duplicate role or version mismatch")
		}
		p, e := desktopVerifiedPath(bundle, f)
		if e != nil {
			return c, nil, e
		}
		paths[f.Role] = p
		files[f.Role] = f
	}
	self, e := os.Executable()
	if e != nil {
		return c, nil, e
	}
	self, e = filepath.EvalSymlinks(self)
	if e != nil {
		return c, nil, e
	}
	if !strings.EqualFold(filepath.Clean(self), filepath.Clean(paths["manager"])) || hashFile(self) != files["manager"].SHA256 {
		return c, nil, errors.New("bootstrap must run the manifest-owned acceptance-manager executable")
	}
	template, e := desktopVerifiedPath(bundle, manifest.GatewayConfig)
	if e != nil {
		return c, nil, fmt.Errorf("gateway template verification failed: %w", e)
	}
	managerListener, e := reserveDesktopPort()
	if e != nil {
		return c, nil, e
	}
	d.listener = managerListener
	gatewayPort, e := reserveDesktopPort()
	if e != nil {
		return c, nil, e
	}
	gatewayAddr := gatewayPort.Addr().String()
	_ = gatewayPort.Close()
	mockPort, e := reserveDesktopPort()
	if e != nil {
		return c, nil, e
	}
	mockURL := "http://" + mockPort.Addr().String()
	_ = mockPort.Close()
	resourceID := "desktop-mock-" + newID()
	managementKey := newID() + newID()
	gatewayKey := newID() + newID()
	adminKey := newID() + newID()
	// Per-launch identity files live below a new directory. Previous diagnostics
	// and secrets are preserved, and are never overwritten to adopt an old PID.
	launchDir := filepath.Join(state, "launches", resourceID)
	if e = os.MkdirAll(launchDir, 0700); e != nil {
		return c, nil, e
	}
	managementFile := filepath.Join(launchDir, "management.key")
	gatewayFile := filepath.Join(launchDir, "gateway.key")
	adminFile := filepath.Join(launchDir, "admin.key")
	for path, key := range map[string]string{managementFile: managementKey, gatewayFile: gatewayKey, adminFile: adminKey} {
		if e = privateText(path, key); e != nil {
			return c, nil, e
		}
	}
	raw, e := os.ReadFile(template)
	if e != nil {
		return c, nil, e
	}
	text := string(raw)
	replacements := map[string]string{"{{LISTEN}}": gatewayAddr, "{{MOCK_URL}}": mockURL, "{{GATEWAY_KEY}}": gatewayKey, "{{ADMIN_KEY}}": adminKey, "{{RESOURCE_ID}}": resourceID}
	for marker, value := range replacements {
		if !strings.Contains(text, marker) {
			return c, nil, fmt.Errorf("gateway template missing required placeholder %s", marker)
		}
		text = strings.ReplaceAll(text, marker, value)
	}
	if strings.Contains(text, "{{") || strings.Contains(text, "}}") {
		return c, nil, errors.New("gateway template contains unresolved placeholder")
	}
	gatewayConfig := filepath.Join(launchDir, "gateway.yaml")
	if e = privateText(gatewayConfig, text); e != nil {
		return c, nil, e
	}
	c = Config{Listen: managerListener.Addr().String(), DataDir: filepath.Join(state, "data"), ManagementTokenFile: managementFile, GatewayURL: "http://" + gatewayAddr, GatewayKeyFile: gatewayFile, GatewayAdminKeyFile: adminFile, LoadgenPath: paths["loadgen"], ServerMode: "dedicated", ResourceManifest: filepath.Join(state, "resource.json"), MaxRequests: 256, MaxTraceBytes: 64 << 20, MaxHistory: 1000, MaxSubscribers: 32, RequestTimeoutSeconds: 15, DrainSeconds: 10, MaxTaskBytes: 512 << 20, MaxConcurrency: 200, LocalPortStart: 19500, LocalPortEnd: 19599}
	resource := resourceManifest{Schema: "dedicated-installed-v1", ResourceID: resourceID, GatewayURL: c.GatewayURL, Mode: "mock", LeasePath: filepath.Join(state, "resource.lock"), MockPath: paths["mock"], MockURL: mockURL, MockModel: "routecache-demo"}
	if e = writeJSON(c.ResourceManifest, resource); e != nil {
		return c, nil, e
	}
	if e = writeJSON(filepath.Join(state, "manager.json"), c); e != nil {
		return c, nil, e
	}
	if e = writeJSON(filepath.Join(state, "bootstrap-pending.json"), map[string]any{"resource_id": resourceID, "manager_pid": os.Getpid(), "manifest_sha256": hashFile(manifestPath), "created_at": time.Now().UTC()}); e != nil {
		return c, nil, e
	}
	log, e := os.OpenFile(filepath.Join(launchDir, "gateway.log"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return c, nil, e
	}
	d.log = log
	cmd := exec.Command(paths["gateway"], "-config", gatewayConfig)
	cmd.Dir = launchDir
	cmd.Stdout = log
	cmd.Stderr = log
	configureOwnedProcess(cmd)
	if e = cmd.Start(); e != nil {
		return c, nil, fmt.Errorf("owned gateway could not start: %w", e)
	}
	d.gateway = cmd
	d.gatewayDone = make(chan error, 1)
	go func() { d.gatewayDone <- cmd.Wait(); _ = log.Close() }()
	managerStart, e := processStartedAt(os.Getpid())
	if e != nil {
		return c, nil, fmt.Errorf("manager OS process identity unavailable: %w", e)
	}
	gatewayStart, e := processStartedAt(cmd.Process.Pid)
	if e != nil {
		return c, nil, fmt.Errorf("gateway OS process identity unavailable: %w", e)
	}
	d.descriptor = desktopDescriptor{Schema: "routecache_desktop_mock_runtime_v1", Version: version, State: "ready", ManagerURL: "http://" + c.Listen, TokenFile: managementFile, ResourceID: resourceID, ManagerPID: os.Getpid(), ManagerStarted: managerStart, ManagerExecutable: self, ManagerSHA256: files["manager"].SHA256, GatewayPID: cmd.Process.Pid, GatewayStarted: gatewayStart, GatewayExecutable: paths["gateway"], GatewaySHA256: files["gateway"].SHA256, ManifestSHA256: hashFile(manifestPath)}
	deadline := time.Now().Add(15 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		select {
		case err := <-d.gatewayDone:
			d.gateway = nil
			return c, nil, fmt.Errorf("owned gateway exited before readiness (configuration or port conflict): %v; see private gateway.log", err)
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		resp, err := httpJSON(ctx, "GET", c.GatewayURL+"/admin/models", adminKey, nil)
		if err == nil {
			_, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
			resp.Body.Close()
			cancel()
			if err == nil && resp.StatusCode == 200 {
				ready = true
				break
			}
		} else {
			cancel()
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !ready {
		return c, nil, errors.New("owned gateway readiness/authentication timeout; inspect private gateway.log for configuration/port cause")
	}
	ok = true
	return c, d, nil
}
func (d *desktopRuntime) publish() error {
	if e := writeJSON(filepath.Join(d.state, "runtime.json"), d.descriptor); e != nil {
		return e
	}
	return os.Remove(filepath.Join(d.state, "bootstrap-pending.json"))
}
func (d *desktopRuntime) close(clean bool) error {
	d.once.Do(func() {
		if d.listener != nil {
			_ = d.listener.Close()
		}
		if d.gateway != nil {
			e := signalOwnedProcess(d.gateway)
			if e != nil {
				d.stopError = e
			}
			select {
			case <-d.gatewayDone:
			case <-time.After(8 * time.Second):
				_ = d.gateway.Process.Kill()
				<-d.gatewayDone
				d.stopError = errors.New("owned gateway required forced shutdown; diagnostics preserved")
			}
			d.gateway = nil
		}
		if d.log != nil {
			_ = d.log.Close()
		}
		if clean && d.stopError == nil {
			_ = os.Remove(filepath.Join(d.state, "runtime.json"))
		}
		if d.lock != nil {
			_ = d.lock.Close()
		}
	})
	return d.stopError
}
func (m *Manager) shutdownDesktop(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.desktop == nil || m.shutdown == nil {
		fail(w, 409, "runtime_not_owned", "当前服务不归桌面本机 bootstrap 所有")
		return
	}
	if len(m.jobs) > 0 || m.probeActive || m.comparisonActive != "" || m.blocked {
		fail(w, 409, "resource_busy", "任务/对照仍活动或遗留租约未核清；请先停止并排空")
		return
	}
	if !m.stopping {
		m.stopping = true
		close(m.shutdown)
	}
	reply(w, 202, map[string]any{"state": "stopping"})
}
