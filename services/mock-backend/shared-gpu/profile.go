// Package main implements an opt-in, evidence-gated shared-GPU simulator.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const schemaVersion = "shared-gpu-mock-v1"

type ModelProfile struct {
	ID               string `json:"id"`
	Revision         string `json:"revision"`
	Quantization     string `json:"quantization"`
	AttentionBackend string `json:"attention_backend"`
	Engine           string `json:"engine"`
	EngineVersion    string `json:"engine_version"`
}

type GPUProfile struct {
	ID          string `json:"id"`
	MemoryBytes int64  `json:"memory_bytes"`
}

type ReplicaProfile struct {
	ID                        string `json:"id"`
	Listen                    string `json:"listen"`
	GPUID                     string `json:"gpu_id"`
	WeightBytes               int64  `json:"weight_bytes"`
	RuntimeBytes              int64  `json:"runtime_bytes"`
	CacheBytes                int64  `json:"cache_bytes"`
	MaxSequences              int    `json:"max_sequences"`
	MaxContextUnits           int    `json:"max_context_units"`
	KVBytesPerToken           int64  `json:"kv_bytes_per_token"`
	RecurrentBytesPerSequence int64  `json:"recurrent_bytes_per_sequence"`
	PrefillChunkUnits         int    `json:"prefill_chunk_units"`
	MaxBatchedPrefillUnits    int    `json:"max_batched_prefill_units"`
}

// TimingCell is an evidence-bound profile bucket, not an extrapolator.
// Context includes the work being scheduled. A batch cannot cross a bucket's
// maxima; duration is used exactly as supplied, without an invented multiplier.
type TimingCell struct {
	GPUID              string `json:"gpu_id"`
	MaxPrefillUnits    int    `json:"max_prefill_units"`
	MaxDecodeSequences int    `json:"max_decode_sequences"`
	MaxContextUnits    int64  `json:"max_context_units"`
	DurationNS         int64  `json:"duration_ns"`
	EvidenceID         string `json:"evidence_id"`
}

type Evidence struct {
	ID     string `json:"id"`
	Source string `json:"source"`
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

type Profile struct {
	SchemaVersion     string           `json:"schema_version"`
	CalibrationStatus string           `json:"calibration_status"`
	Model             ModelProfile     `json:"model"`
	GPUs              []GPUProfile     `json:"gpus"`
	Replicas          []ReplicaProfile `json:"replicas"`
	TimingCells       []TimingCell     `json:"timing_cells"`
	Evidence          []Evidence       `json:"evidence"`
	baseDir           string
}

type GPUCapacity struct {
	GPUID            string `json:"gpu_id"`
	CapacityBytes    int64  `json:"capacity_bytes"`
	KnownReserved    int64  `json:"known_reserved_bytes"`
	CapacityVerified bool   `json:"capacity_verified"`
}

type Plan struct {
	SchemaVersion     string        `json:"schema_version"`
	CalibrationStatus string        `json:"calibration_status"`
	ServeReady        bool          `json:"serve_ready"`
	Missing           []string      `json:"missing"`
	Capacities        []GPUCapacity `json:"capacities"`
	Assumptions       []string      `json:"assumptions"`
}

func loadProfile(path string) (*Profile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var p Profile
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	p.baseDir = filepath.Dir(abs)
	return &p, nil
}

func safeSum(values ...int64) (int64, error) {
	var total int64
	for _, v := range values {
		if v < 0 || v > math.MaxInt64-total {
			return 0, fmt.Errorf("negative value or byte count overflow")
		}
		total += v
	}
	return total, nil
}

func checkedBytes(units int, perUnit, recurrent int64) (int64, error) {
	if units < 0 || perUnit < 0 || recurrent < 0 || (units > 0 && perUnit > (math.MaxInt64-recurrent)/int64(units)) {
		return 0, fmt.Errorf("invalid or overflowing cache size")
	}
	return int64(units)*perUnit + recurrent, nil
}

func (p *Profile) plan(allowEstimated, testOnly bool) (Plan, error) {
	plan := Plan{SchemaVersion: schemaVersion, CalibrationStatus: p.CalibrationStatus,
		Missing: []string{}, Capacities: []GPUCapacity{}, Assumptions: []string{
			"independent replica queues, continuous batches and cache budgets",
			"two colocated replica kernels are serialized by round-robin GPU arbitration; not a claim about CUDA scheduling",
			"incremental context allocation with recompute preemption; recurrent state charged per active sequence",
			"smallest covering profile timing bucket; no extrapolation outside declared coverage; estimated profiles are not measured",
			"synthetic output work units; input estimator is not a tokenizer",
		}}
	if p.SchemaVersion != schemaVersion {
		return plan, fmt.Errorf("unsupported schema_version %q", p.SchemaVersion)
	}
	if p.CalibrationStatus != "unmeasured" && p.CalibrationStatus != "measured" && p.CalibrationStatus != "estimated" && p.CalibrationStatus != "synthetic-test-only" {
		return plan, fmt.Errorf("invalid calibration_status")
	}
	if p.CalibrationStatus != "measured" && !(allowEstimated && p.CalibrationStatus == "estimated") && !(testOnly && p.CalibrationStatus == "synthetic-test-only") {
		plan.Missing = append(plan.Missing, "measured calibration or explicit -allow-estimated (synthetic profiles cannot serve through the CLI)")
	}
	modelFields := map[string]string{"id": p.Model.ID, "revision": p.Model.Revision, "quantization": p.Model.Quantization,
		"attention_backend": p.Model.AttentionBackend, "engine": p.Model.Engine, "engine_version": p.Model.EngineVersion}
	for key, value := range modelFields {
		if strings.TrimSpace(value) == "" {
			plan.Missing = append(plan.Missing, "model."+key)
		}
	}
	if len(p.GPUs) == 0 || len(p.Replicas) == 0 {
		return plan, fmt.Errorf("at least one GPU and replica are required")
	}
	gpus := map[string]GPUProfile{}
	for _, gpu := range p.GPUs {
		if gpu.ID == "" {
			return plan, fmt.Errorf("GPU id is required")
		}
		if _, exists := gpus[gpu.ID]; exists {
			return plan, fmt.Errorf("duplicate GPU %q", gpu.ID)
		}
		if gpu.MemoryBytes < 0 {
			return plan, fmt.Errorf("negative GPU memory")
		}
		if gpu.MemoryBytes == 0 {
			plan.Missing = append(plan.Missing, "gpu "+gpu.ID+" memory_bytes")
		}
		gpus[gpu.ID] = gpu
	}
	ids, addresses := map[string]bool{}, map[string]bool{}
	reserved, complete := map[string]int64{}, map[string]bool{}
	for id := range gpus {
		complete[id] = true
	}
	for _, r := range p.Replicas {
		if r.ID == "" || ids[r.ID] {
			return plan, fmt.Errorf("missing or duplicate replica id %q", r.ID)
		}
		ids[r.ID] = true
		if _, ok := gpus[r.GPUID]; !ok {
			return plan, fmt.Errorf("replica %s references unknown GPU", r.ID)
		}
		host, port, err := net.SplitHostPort(r.Listen)
		ip := net.ParseIP(host)
		n, portErr := strconv.Atoi(port)
		if err != nil || portErr != nil || n < 1 || n > 65535 || !(host == "localhost" || (ip != nil && ip.IsLoopback())) {
			return plan, fmt.Errorf("replica %s listen must be a loopback host:port", r.ID)
		}
		if addresses[r.Listen] {
			return plan, fmt.Errorf("duplicate listen address %s", r.Listen)
		}
		addresses[r.Listen] = true
		values := map[string]int64{"weight_bytes": r.WeightBytes, "runtime_bytes": r.RuntimeBytes, "cache_bytes": r.CacheBytes,
			"max_sequences": int64(r.MaxSequences), "max_context_units": int64(r.MaxContextUnits), "kv_bytes_per_token": r.KVBytesPerToken,
			"recurrent_bytes_per_sequence": r.RecurrentBytesPerSequence, "prefill_chunk_units": int64(r.PrefillChunkUnits),
			"max_batched_prefill_units": int64(r.MaxBatchedPrefillUnits)}
		for field, value := range values {
			if value < 0 {
				return plan, fmt.Errorf("replica %s has negative %s", r.ID, field)
			}
			if value == 0 {
				plan.Missing = append(plan.Missing, "replica "+r.ID+" "+field)
			}
		}
		if r.WeightBytes == 0 || r.RuntimeBytes == 0 || r.CacheBytes == 0 {
			complete[r.GPUID] = false
		}
		sum, err := safeSum(reserved[r.GPUID], r.WeightBytes, r.RuntimeBytes, r.CacheBytes)
		if err != nil {
			return plan, err
		}
		reserved[r.GPUID] = sum
		if r.MaxContextUnits > 0 && r.KVBytesPerToken > 0 && r.RecurrentBytesPerSequence > 0 && r.CacheBytes > 0 {
			minimum, err := checkedBytes(r.MaxContextUnits, r.KVBytesPerToken, r.RecurrentBytesPerSequence)
			if err != nil {
				return plan, err
			}
			if minimum > r.CacheBytes {
				return plan, fmt.Errorf("replica %s cache cannot fit even one max-context sequence", r.ID)
			}
		}
	}
	for _, gpu := range p.GPUs {
		if gpu.MemoryBytes > 0 && reserved[gpu.ID] > gpu.MemoryBytes {
			return plan, fmt.Errorf("GPU %s overcommitted: %d > %d bytes", gpu.ID, reserved[gpu.ID], gpu.MemoryBytes)
		}
		plan.Capacities = append(plan.Capacities, GPUCapacity{gpu.ID, gpu.MemoryBytes, reserved[gpu.ID], complete[gpu.ID] && gpu.MemoryBytes > 0})
	}
	evidence := map[string]bool{}
	for _, e := range p.Evidence {
		if e.ID == "" || evidence[e.ID] {
			return plan, fmt.Errorf("missing or duplicate evidence id")
		}
		evidence[e.ID] = true
		if testOnly && p.CalibrationStatus == "synthetic-test-only" {
			continue
		}
		if e.Source == "" || e.Path == "" || len(e.SHA256) != 64 {
			plan.Missing = append(plan.Missing, "evidence "+e.ID+" source/path/SHA256")
			continue
		}
		if _, err := hex.DecodeString(e.SHA256); err != nil {
			return plan, fmt.Errorf("invalid evidence SHA256")
		}
		path := e.Path
		if !filepath.IsAbs(path) {
			path = filepath.Join(p.baseDir, path)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			plan.Missing = append(plan.Missing, "readable evidence "+e.ID)
			continue
		}
		hash := sha256.Sum256(data)
		if !strings.EqualFold(hex.EncodeToString(hash[:]), e.SHA256) {
			return plan, fmt.Errorf("evidence %s SHA256 mismatch", e.ID)
		}
	}
	if len(p.TimingCells) == 0 {
		plan.Missing = append(plan.Missing, "measured timing_cells")
	}
	for _, cell := range p.TimingCells {
		if _, ok := gpus[cell.GPUID]; !ok {
			return plan, fmt.Errorf("timing cell references unknown GPU")
		}
		if cell.MaxPrefillUnits < 0 || cell.MaxDecodeSequences < 0 || cell.MaxContextUnits <= 0 || cell.DurationNS <= 0 || (cell.MaxPrefillUnits == 0 && cell.MaxDecodeSequences == 0) {
			return plan, fmt.Errorf("invalid timing cell dimensions or duration")
		}
		if cell.EvidenceID == "" || !evidence[cell.EvidenceID] {
			plan.Missing = append(plan.Missing, "timing cell evidence for GPU "+cell.GPUID)
		}
	}
	// Require a conservative bucket covering the configured engine envelope.
	for _, r := range p.Replicas {
		if r.MaxSequences <= 0 || r.MaxContextUnits <= 0 || r.MaxBatchedPrefillUnits <= 0 {
			continue
		}
		if int64(r.MaxSequences) > math.MaxInt64/int64(r.MaxContextUnits) {
			return plan, fmt.Errorf("context envelope overflow")
		}
		context := int64(r.MaxSequences) * int64(r.MaxContextUnits)
		if _, err := p.timing(r.GPUID, r.MaxBatchedPrefillUnits, r.MaxSequences, context); err != nil {
			plan.Missing = append(plan.Missing, "timing coverage for replica "+r.ID+" configured envelope")
		}
	}
	sort.Strings(plan.Missing)
	plan.ServeReady = len(plan.Missing) == 0
	return plan, nil
}

func (p *Profile) timing(gpu string, prefill, decode int, context int64) (int64, error) {
	best := -1
	var volume float64
	for i, c := range p.TimingCells {
		if c.GPUID != gpu || c.MaxPrefillUnits < prefill || c.MaxDecodeSequences < decode || c.MaxContextUnits < context {
			continue
		}
		v := float64(c.MaxPrefillUnits+1) * float64(c.MaxDecodeSequences+1) * float64(c.MaxContextUnits+1)
		if best < 0 || v < volume || (v == volume && c.DurationNS < p.TimingCells[best].DurationNS) {
			best = i
			volume = v
		}
	}
	if best < 0 {
		return 0, fmt.Errorf("no measured timing coverage for gpu=%s prefill=%d decode=%d context=%d", gpu, prefill, decode, context)
	}
	return p.TimingCells[best].DurationNS, nil
}
