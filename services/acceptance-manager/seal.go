package main

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"reflect"
)

func readJSONFile(path string, v any) error {
	f, e := os.Open(path)
	if e != nil {
		return e
	}
	defer f.Close()
	d := json.NewDecoder(io.LimitReader(f, 2<<20))
	return d.Decode(v)
}

// Control's summary is written before its final output-close stamp. Only its
// request accounting is compared with FINALIZED; the final control sidecar must
// match the FINALIZED event in every supported field.
func (m *Manager) auditSidecars(j *job) []string {
	out := []string{}
	var sidecar controlReport
	if e := readJSONFile(m.taskPath(j.id, "requests_control.json"), &sidecar); e != nil || !reflect.DeepEqual(sidecar, j.control) {
		out = append(out, "control_sidecar_mismatch")
	}
	var summary struct {
		Version  string `json:"version"`
		Total    int    `json:"total"`
		Success  int    `json:"success"`
		Failed   int    `json:"failed"`
		Inflight int    `json:"in_flight"`
		Protocol struct {
			Schema string `json:"schema"`
			RunID  string `json:"run_id"`
		} `json:"protocol"`
		Control controlReport `json:"control"`
	}
	if e := readJSONFile(m.taskPath(j.id, "requests_summary.json"), &summary); e != nil || summary.Version == "" || summary.Protocol.Schema != "loadgen_m14_v2" || summary.Protocol.RunID != j.runID || summary.Total != j.control.Granted || summary.Total != summary.Success+summary.Failed+summary.Inflight || summary.Control.Planned != j.control.Planned || summary.Control.Granted != j.control.Granted || summary.Control.Terminals != j.control.Terminals || summary.Control.AccountingComplete != j.control.AccountingComplete {
		out = append(out, "summary_protocol_or_accounting_mismatch")
	}
	var manifest struct {
		Schema        string `json:"schema"`
		RunID         string `json:"run_id"`
		Model         string `json:"model"`
		BaseURL       string `json:"base_url"`
		ExecutableSHA string `json:"executable_sha256"`
		TokenProfile  string `json:"token_observation_profile"`
		Logprobs      bool   `json:"logprobs_request_enabled"`
	}
	expectedURL := m.c.GatewayURL
	if t := m.tasks[j.id]; t.MockDemo != nil && t.MockDemo.Path == "direct" && m.resource != nil {
		expectedURL = m.resource.MockURL
	}
	if e := readJSONFile(m.taskPath(j.id, "requests.csv.manifest.json"), &manifest); e != nil || manifest.Schema != "loadgen_m14_v2" || manifest.RunID != j.runID || manifest.Model != m.tasks[j.id].Model || manifest.BaseURL != expectedURL || manifest.ExecutableSHA != hashFile(m.c.LoadgenPath) {
		out = append(out, "manifest_identity_mismatch")
	}
	if normalizedTokenProfile(manifest.TokenProfile) != normalizedTokenProfile(j.tokenProfile) || manifest.Logprobs != (j.tokenProfile == tokenObservationProfileVerified) {
		out = append(out, "manifest_token_profile_mismatch")
	}
	if m.tasks[j.id].Mode == "mock" {
		out = append(out, m.auditResponseEvidence(j)...)
	}
	return out
}

func (m *Manager) auditResponseEvidence(j *job) []string {
	out := []string{}
	var summary struct {
		Schema           string `json:"schema"`
		Records          int    `json:"records"`
		Attempts         int    `json:"record_attempts"`
		Terminals        int    `json:"terminal_records"`
		TerminalAttempts int    `json:"terminal_attempts"`
		CompressedSHA    string `json:"compressed_sha256"`
		IndexSHA         string `json:"index_sha256"`
		Closed           bool   `json:"closed"`
		GzipClosed       bool   `json:"gzip_closed"`
		RawClosed        bool   `json:"raw_file_closed"`
		IndexClosed      bool   `json:"index_file_closed"`
		Valid            bool   `json:"valid"`
		Error            string `json:"error"`
	}
	base := m.taskPath(j.id, "responses.jsonl.gz")
	if e := readJSONFile(base+".summary.json", &summary); e != nil || summary.Schema != "loadgen_response_evidence_summary_v1" || !summary.Closed || !summary.GzipClosed || !summary.RawClosed || !summary.IndexClosed || !summary.Valid || summary.Error != "" || summary.Records != len(j.intervals) || summary.Attempts != summary.Records || summary.Terminals != j.control.Granted || summary.TerminalAttempts != summary.Terminals || summary.CompressedSHA == "" || summary.IndexSHA == "" || summary.CompressedSHA != hashFile(base) || summary.IndexSHA != hashFile(base+".index.jsonl") {
		out = append(out, "response_evidence_summary_close_count_or_hash_mismatch")
		return out
	}
	f, e := os.Open(base)
	if e != nil {
		return append(out, "response_evidence_missing")
	}
	defer f.Close()
	gz, e := gzip.NewReader(f)
	if e != nil {
		return append(out, "response_evidence_gzip_invalid")
	}
	defer gz.Close()
	scan := bufio.NewScanner(gz)
	scan.Buffer(make([]byte, 4096), 6<<20)
	seen := map[int]bool{}
	for scan.Scan() {
		var row struct {
			Schema        string `json:"schema"`
			RunID         string `json:"run_id"`
			Index         int    `json:"trace_index"`
			Entity        []byte `json:"response_entity_base64"`
			EntityHash    string `json:"response_entity_sha256"`
			EntityBytes   int    `json:"response_entity_bytes"`
			CapturedBytes int    `json:"captured_bytes"`
			Exceeded      bool   `json:"capture_limit_exceeded"`
			Error         string `json:"capture_error"`
		}
		if json.Unmarshal(scan.Bytes(), &row) != nil || row.Schema != "loadgen_response_evidence_v1" || row.RunID != j.runID || seen[row.Index] || len(seen) >= 100000 {
			out = append(out, "response_evidence_record_identity_invalid")
			break
		}
		if _, ok := j.intervals[row.Index]; !ok {
			out = append(out, "response_evidence_unexpected_request")
			break
		}
		sum := sha256.Sum256(row.Entity)
		if row.Exceeded || row.Error != "" || row.CapturedBytes != len(row.Entity) || row.EntityBytes != len(row.Entity) || row.EntityHash != hex.EncodeToString(sum[:]) {
			out = append(out, "response_evidence_entity_invalid")
			break
		}
		seen[row.Index] = true
	}
	if scan.Err() != nil || len(seen) != summary.Records {
		out = append(out, "response_evidence_record_count_invalid")
	}
	idx, e := os.Open(base + ".index.jsonl")
	if e != nil {
		return append(out, "response_evidence_index_missing")
	}
	defer idx.Close()
	scan = bufio.NewScanner(idx)
	scan.Buffer(make([]byte, 4096), 1<<20)
	seen = map[int]bool{}
	for scan.Scan() {
		var row struct {
			Schema       string `json:"schema"`
			RunID        string `json:"run_id"`
			Index        int    `json:"trace_index"`
			Class        string `json:"terminal_class"`
			Attempts     int    `json:"client_attempts"`
			Granted      bool   `json:"dispatch_granted"`
			CaptureError string `json:"capture_error"`
		}
		if json.Unmarshal(scan.Bytes(), &row) != nil || row.Schema != "loadgen_response_evidence_index_v1" || row.RunID != j.runID || seen[row.Index] || !row.Granted || row.CaptureError != "" || len(seen) >= 100000 {
			out = append(out, "response_evidence_index_identity_invalid")
			break
		}
		s, ok := j.samples[row.Index]
		_, httpStarted := j.intervals[row.Index]
		if !ok || !s.Granted || row.Class != s.Class || (row.Attempts > 0) != httpStarted {
			out = append(out, "response_evidence_index_terminal_mismatch")
			break
		}
		seen[row.Index] = true
	}
	if scan.Err() != nil || len(seen) != summary.Terminals {
		out = append(out, "response_evidence_index_count_invalid")
	}
	return out
}

func (m *Manager) sealedFiles(j *job) map[string]string {
	names := []string{"requests.csv", "requests_control.json", "requests_summary.json", "requests.csv.manifest.json", "samples.jsonl", "lifecycle.jsonl", "diagnostics.jsonl", "diagnostics.jsonl.summary.json", "plan.json"}
	if m.tasks[j.id].Mode == "mock" {
		names = append(names, "presentation.jsonl", "responses.jsonl.gz", "responses.jsonl.gz.index.jsonl", "responses.jsonl.gz.summary.json", "mock-effective-config.json", "mock-effective-status.json", "mock-process.json", "mock-stages.jsonl")
	}
	if j.demoPlan != nil {
		names = append(names, "mock-demo-plan.json")
	}
	if task := m.tasks[j.id]; task.Mode == "mock" && (task.MockDemo == nil || task.MockDemo.Path != "direct") {
		names = append(names, "gateway-task-registration.json")
	}
	out := map[string]string{}
	for _, name := range names {
		out[name] = hashFile(m.taskPath(j.id, name))
	}
	return out
}
