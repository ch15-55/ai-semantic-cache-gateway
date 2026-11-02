package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const standardBundleLimit = 8 << 20

type standardBundle struct {
	Schema    string `json:"schema"`
	KeyID     string `json:"key_id"`
	Payload   string `json:"payload_base64"`
	Signature string `json:"signature_base64"`
	Files     []struct {
		Name    string `json:"name"`
		Content string `json:"content_base64"`
	} `json:"files"`
}
type standardWindow struct {
	PairID              string `json:"pair_id"`
	Arm                 string `json:"arm"`
	InputSHA256         string `json:"input_sha256"`
	ConfigurationSHA256 string `json:"configuration_sha256"`
}
type standardPayload struct {
	Schema         string           `json:"schema"`
	ApprovalID     string           `json:"approval_id"`
	ResourceID     string           `json:"resource_id"`
	ProtocolID     string           `json:"protocol_id"`
	ProtocolSHA256 string           `json:"protocol_sha256"`
	RunnerSHA256   string           `json:"runner_sha256"`
	BackendType    string           `json:"backend_type"`
	IssuedAt       time.Time        `json:"issued_at"`
	NotBefore      time.Time        `json:"not_before"`
	ExpiresAt      time.Time        `json:"expires_at"`
	Windows        []standardWindow `json:"windows"`
	Files          []struct {
		Name   string `json:"name"`
		Role   string `json:"role"`
		SHA256 string `json:"sha256"`
	} `json:"files"`
}
type standardApproval struct {
	ID                string           `json:"id"`
	ApprovalID        string           `json:"approval_id"`
	State             string           `json:"state"`
	PayloadSHA256     string           `json:"payload_sha256"`
	ExpiresAt         time.Time        `json:"expires_at"`
	ResourceID        string           `json:"resource_id"`
	ProtocolID        string           `json:"protocol_id"`
	ExecutionAdmitted bool             `json:"execution_admitted"`
	Confirmed         []string         `json:"confirmed"`
	Tentative         []string         `json:"tentative"`
	Blockers          []string         `json:"blockers"`
	Windows           []standardWindow `json:"windows"`
}
type standardRunnerManifest struct {
	Schema           string `json:"schema"`
	Enabled          bool   `json:"enabled"`
	RunnerPath       string `json:"runner_path"`
	RunnerSHA256     string `json:"runner_sha256"`
	ProtocolID       string `json:"protocol_id"`
	ProtocolSHA256   string `json:"protocol_sha256"`
	ResourceID       string `json:"resource_id"`
	MaxRunSeconds    int    `json:"max_run_seconds"`
	StopGraceSeconds int    `json:"stop_grace_seconds"`
}
type standardManager struct {
	root   string
	runs   map[string]*standardRun
	keys   map[string]string
	active map[string]*standardProcess
}

func strictStandardJSON(b []byte, value any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if !utf8.Valid(b) || !validSurrogates(b) || d.Decode(value) != nil || d.Decode(&struct{}{}) != io.EOF {
		return errors.New("invalid standard JSON")
	}
	return nil
}
func readStandardFile(path string, limit int64) ([]byte, error) {
	f, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, limit+1))
	if e != nil || int64(len(b)) > limit {
		return nil, errors.New("standard file exceeds bounded size")
	}
	return b, nil
}
func validStandardHash(s string) bool {
	b, e := hex.DecodeString(s)
	return e == nil && len(b) == sha256.Size && strings.ToLower(s) == s
}
func standardHash(b []byte) string { sum := sha256.Sum256(b); return hex.EncodeToString(sum[:]) }
func standardName(s string) bool {
	if s == "" || len(s) > 64 || s == "." || s == ".." {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return true
}
func (m *Manager) standardTrust(now time.Time) (map[string]ed25519.PublicKey, error) {
	if !filepath.IsAbs(m.c.StandardTrustedKeysFile) {
		return nil, errors.New("standard trusted public keys are not installed")
	}
	b, e := readStandardFile(m.c.StandardTrustedKeysFile, 256<<10)
	if e != nil {
		return nil, errors.New("standard trusted public keys are unavailable")
	}
	var store struct {
		Schema string `json:"schema"`
		Keys   []struct {
			ID        string    `json:"id"`
			PublicKey string    `json:"public_key_base64"`
			NotBefore time.Time `json:"not_before"`
			ExpiresAt time.Time `json:"expires_at"`
			Revoked   bool      `json:"revoked"`
		} `json:"keys"`
	}
	if strictStandardJSON(b, &store) != nil || store.Schema != "routecache-standard-trust-v1" || len(store.Keys) > 16 {
		return nil, errors.New("invalid standard trust store")
	}
	keys := map[string]ed25519.PublicKey{}
	seen := map[string]bool{}
	for _, key := range store.Keys {
		pub, e := base64.StdEncoding.Strict().DecodeString(key.PublicKey)
		if !standardName(key.ID) || seen[key.ID] || e != nil || len(pub) != ed25519.PublicKeySize || !key.ExpiresAt.After(key.NotBefore) {
			return nil, errors.New("invalid or duplicate standard trusted key")
		}
		seen[key.ID] = true
		if !key.Revoked && !now.Before(key.NotBefore) && now.Before(key.ExpiresAt) {
			keys[key.ID] = ed25519.PublicKey(pub)
		}
	}
	if len(keys) == 0 {
		return nil, errors.New("no active trusted standard key")
	}
	return keys, nil
}
func (m *Manager) standardRunner() (standardRunnerManifest, error) {
	var v standardRunnerManifest
	if !filepath.IsAbs(m.c.StandardRunnerManifest) {
		return v, errors.New("frozen-protocol runner deployment has not been authorized")
	}
	b, e := readStandardFile(m.c.StandardRunnerManifest, 64<<10)
	if e != nil || strictStandardJSON(b, &v) != nil || v.Schema != "routecache-standard-runner-v1" || !v.Enabled || !filepath.IsAbs(v.RunnerPath) || !validStandardHash(v.RunnerSHA256) || !validStandardHash(v.ProtocolSHA256) || v.ProtocolID == "" || v.MaxRunSeconds < 1 || v.MaxRunSeconds > 86400 || v.StopGraceSeconds < 1 || v.StopGraceSeconds > 300 {
		return v, errors.New("standard runner manifest is unavailable, disabled or invalid")
	}
	if m.resource == nil || v.ResourceID != m.resource.ResourceID || !m.resourceAllows("real") {
		return v, errors.New("standard runner resource does not match the dedicated real installation")
	}
	if m.gatewayKey == "" || m.adminKey == "" {
		return v, errors.New("dedicated gateway business and administration credentials are required")
	}
	resolved, e := filepath.EvalSymlinks(v.RunnerPath)
	if e != nil || !filepath.IsAbs(resolved) || hashFile(resolved) != v.RunnerSHA256 {
		return v, errors.New("installed standard runner binary hash does not match")
	}
	v.RunnerPath = resolved
	return v, nil
}
func (m *Manager) verifyStandardBundle(bundle standardBundle, now time.Time) (standardApproval, standardPayload, map[string][]byte, error) {
	a := standardApproval{State: "verified", Confirmed: []string{}, Tentative: []string{}, Blockers: []string{}}
	var p standardPayload
	keys, e := m.standardTrust(now)
	if e != nil {
		return a, p, nil, e
	}
	payload, e := base64.StdEncoding.Strict().DecodeString(bundle.Payload)
	signature, se := base64.StdEncoding.Strict().DecodeString(bundle.Signature)
	pub, trusted := keys[bundle.KeyID]
	if bundle.Schema != "routecache-standard-bundle-v1" || e != nil || se != nil || len(payload) > 64<<10 || !trusted || !ed25519.Verify(pub, payload, signature) {
		return a, p, nil, errors.New("standard bundle signature or trusted key is invalid")
	}
	if strictStandardJSON(payload, &p) != nil || p.Schema != "routecache-standard-approval-v1" || !standardName(p.ApprovalID) || p.ResourceID == "" || p.ProtocolID == "" || p.BackendType != "real" || !validStandardHash(p.ProtocolSHA256) || !validStandardHash(p.RunnerSHA256) || p.IssuedAt.IsZero() || p.IssuedAt.After(p.NotBefore) || !p.ExpiresAt.After(p.NotBefore) || now.Before(p.NotBefore) || !now.Before(p.ExpiresAt) {
		return a, p, nil, errors.New("standard approval identity, backend or validity window is invalid")
	}
	if len(p.Files) < 3 || len(p.Files) > 16 || len(bundle.Files) != len(p.Files) || len(p.Windows) < 2 || len(p.Windows) > 64 {
		return a, p, nil, errors.New("standard bundle files or paired windows are incomplete")
	}
	files := map[string][]byte{}
	total := 0
	for _, file := range bundle.Files {
		data, e := base64.StdEncoding.Strict().DecodeString(file.Content)
		total += len(data)
		if e != nil || total > 4<<20 || !standardName(file.Name) || len(data) == 0 {
			return a, p, nil, errors.New("standard bundle asset encoding, name or size is invalid")
		}
		if _, duplicate := files[file.Name]; duplicate {
			return a, p, nil, errors.New("duplicate standard bundle asset")
		}
		files[file.Name] = data
	}
	roles := map[string]string{}
	names := map[string]bool{}
	for _, file := range p.Files {
		data, exists := files[file.Name]
		if !exists || names[file.Name] || !validStandardHash(file.SHA256) || standardHash(data) != file.SHA256 || (file.Role != "input" && file.Role != "configuration" && file.Role != "protocol") {
			return a, p, nil, errors.New("standard asset hash or signed role mismatch")
		}
		names[file.Name] = true
		if previous := roles[file.SHA256]; previous != "" && previous != file.Role {
			return a, p, nil, errors.New("standard asset has conflicting signed roles")
		}
		roles[file.SHA256] = file.Role
	}
	if roles[p.ProtocolSHA256] != "protocol" {
		return a, p, nil, errors.New("signed frozen protocol file is missing")
	}
	pairs := map[string]map[string]standardWindow{}
	for _, window := range p.Windows {
		if !standardName(window.PairID) || (window.Arm != "D" && window.Arm != "O") || roles[window.InputSHA256] != "input" || roles[window.ConfigurationSHA256] != "configuration" {
			return a, p, nil, errors.New("signed D/O window or its input/configuration hash is invalid")
		}
		if pairs[window.PairID] == nil {
			pairs[window.PairID] = map[string]standardWindow{}
		}
		if _, exists := pairs[window.PairID][window.Arm]; exists {
			return a, p, nil, errors.New("duplicate D/O arm in a signed pair")
		}
		pairs[window.PairID][window.Arm] = window
	}
	for _, pair := range pairs {
		if len(pair) != 2 || pair["D"].InputSHA256 != pair["O"].InputSHA256 {
			return a, p, nil, errors.New("D/O pair is incomplete or inputs differ")
		}
	}
	a.ID = standardHash(payload)
	a.PayloadSHA256 = a.ID
	a.ApprovalID, a.ResourceID, a.ProtocolID, a.ExpiresAt, a.Windows = p.ApprovalID, p.ResourceID, p.ProtocolID, p.ExpiresAt, p.Windows
	a.Confirmed = []string{"trusted Ed25519 signature over exact payload bytes", "asset SHA256 and paired input identities", "approval validity window", "real backend required"}
	runner, re := m.standardRunner()
	if re != nil {
		a.Blockers = append(a.Blockers, re.Error())
	} else if runner.ResourceID != p.ResourceID || runner.ProtocolID != p.ProtocolID || runner.ProtocolSHA256 != p.ProtocolSHA256 || runner.RunnerSHA256 != p.RunnerSHA256 {
		a.Blockers = append(a.Blockers, "approval does not match deployed runner, resource or frozen protocol")
	} else {
		a.ExecutionAdmitted = true
	}
	a.Tentative = []string{"verified material is not a completed run or a formal PASS"}
	return a, p, files, nil
}
func (m *Manager) initStandard() error {
	s := &standardManager{root: filepath.Join(m.c.DataDir, "standard"), runs: map[string]*standardRun{}, keys: map[string]string{}, active: map[string]*standardProcess{}}
	m.standard = s
	for _, name := range []string{"approvals", "runs"} {
		if e := os.MkdirAll(filepath.Join(s.root, name), 0700); e != nil {
			return e
		}
	}
	entries, e := os.ReadDir(filepath.Join(s.root, "runs"))
	if e != nil {
		return e
	}
	if len(entries) > 1000 {
		return errors.New("standard run history exceeds capacity")
	}
	for _, entry := range entries {
		if !entry.IsDir() || !validID(entry.Name()) {
			continue
		}
		b, e := readStandardFile(filepath.Join(s.root, "runs", entry.Name(), "run.json"), 1<<20)
		var stored storedStandardRun
		if e != nil || strictStandardJSON(b, &stored) != nil || stored.Run.ID != entry.Name() || len(stored.Key) < 8 || len(stored.Key) > 128 {
			return errors.New("standard run state is corrupt")
		}
		run := stored.Run
		run.IdempotencyKey = stored.Key
		run.ResultSHA256 = stored.ResultSHA256
		if standardActive(run.State) {
			run.State = "interrupted"
			run.Message = "runner ownership was not recovered; resource reconciliation required"
			run.Validity = nil
			m.blocked = true
			if e := m.persistStandardRun(&run); e != nil {
				return e
			}
		}
		if previous := s.keys[run.IdempotencyKey]; previous != "" {
			return errors.New("duplicate persisted standard idempotency key")
		}
		s.runs[run.ID] = &run
		s.keys[run.IdempotencyKey] = run.ID
	}
	return nil
}
func (m *Manager) readStandardApproval(id string) (standardApproval, standardPayload, standardBundle, map[string][]byte, error) {
	var bundle standardBundle
	if !validStandardHash(id) {
		return standardApproval{}, standardPayload{}, bundle, nil, errors.New("invalid approval ID")
	}
	b, e := readStandardFile(filepath.Join(m.standard.root, "approvals", id+".json"), standardBundleLimit)
	if e != nil || strictStandardJSON(b, &bundle) != nil {
		return standardApproval{}, standardPayload{}, bundle, nil, errors.New("standard approval is unavailable")
	}
	a, p, files, e := m.verifyStandardBundle(bundle, time.Now().UTC())
	if e == nil && a.ID != id {
		e = errors.New("persisted approval hash differs")
	}
	return a, p, bundle, files, e
}
func (m *Manager) handleStandard(w http.ResponseWriter, r *http.Request) {
	path := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/standard"), "/")
	if path == "capabilities" && r.Method == "GET" {
		keys, trustErr := m.standardTrust(time.Now().UTC())
		ids := []string{}
		for id := range keys {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		_, runnerErr := m.standardRunner()
		blockers := []string{}
		if trustErr != nil {
			blockers = append(blockers, trustErr.Error())
		}
		if runnerErr != nil {
			blockers = append(blockers, runnerErr.Error())
		}
		m.mu.Lock()
		busy := m.probeActive || len(m.jobs) > 0 || m.comparisonActive != ""
		blocked := m.blocked || m.stopping
		m.mu.Unlock()
		if busy {
			blockers = append(blockers, "dedicated resource is busy")
		}
		if blocked {
			blockers = append(blockers, "resource reconciliation or shutdown is pending")
		}
		reply(w, 200, map[string]any{"signature_scheme": "Ed25519", "approval_schema": "routecache-standard-approval-v1", "bundle_schema": "routecache-standard-bundle-v1", "import_supported": trustErr == nil, "deployment_authorized": runnerErr == nil, "start_enabled": len(blockers) == 0, "trusted_key_ids": ids, "confirmed": []string{"custom, Mock and replay cannot execute as standard", "runner and frozen protocol are installation-owned"}, "tentative": []string{"signed materials and deployment authorization do not constitute formal PASS"}, "blockers": blockers})
		return
	}
	if path == "import" && r.Method == "POST" {
		r.Body = http.MaxBytesReader(w, r.Body, standardBundleLimit)
		b, e := io.ReadAll(r.Body)
		var bundle standardBundle
		if e != nil || strictStandardJSON(b, &bundle) != nil {
			fail(w, 400, "invalid_standard_bundle", "标准签名包格式或大小无效")
			return
		}
		a, _, _, e := m.verifyStandardBundle(bundle, time.Now().UTC())
		if e != nil {
			fail(w, 409, "standard_not_admitted", e.Error())
			return
		}
		m.mu.Lock()
		entries, e := os.ReadDir(filepath.Join(m.standard.root, "approvals"))
		_, existing := os.Stat(filepath.Join(m.standard.root, "approvals", a.ID+".json"))
		if e == nil && (len(entries) < 1000 || existing == nil) {
			e = writeJSON(filepath.Join(m.standard.root, "approvals", a.ID+".json"), bundle)
		} else if e == nil {
			e = errors.New("standard approval history is full")
		}
		m.mu.Unlock()
		if e != nil {
			fail(w, 500, "storage_error", "标准批准材料未能持久化")
			return
		}
		reply(w, 200, a)
		return
	}
	if path == "approvals" && r.Method == "GET" {
		entries, e := os.ReadDir(filepath.Join(m.standard.root, "approvals"))
		if e != nil || len(entries) > 1000 {
			fail(w, 500, "approval_store_unavailable", "批准材料目录无法有界读取")
			return
		}
		items := []standardApproval{}
		for _, entry := range entries {
			id := strings.TrimSuffix(entry.Name(), ".json")
			if !validStandardHash(id) {
				continue
			}
			a, _, _, _, e := m.readStandardApproval(id)
			if e != nil {
				a = standardApproval{ID: id, State: "invalid", Confirmed: []string{}, Tentative: []string{}, Blockers: []string{e.Error()}, Windows: []standardWindow{}}
			}
			items = append(items, a)
		}
		reply(w, 200, map[string]any{"items": items, "next_cursor": ""})
		return
	}
	parts := strings.Split(path, "/")
	if len(parts) == 3 && parts[0] == "approvals" && parts[2] == "execute" && r.Method == "POST" {
		m.executeStandard(w, r, parts[1])
		return
	}
	if len(parts) >= 1 && parts[0] == "runs" {
		m.standardRunRoute(w, r, parts[1:])
		return
	}
	fail(w, 404, "not_found", "标准接口不存在")
}
