package cache

import (
	"bytes"
	"encoding/json"
	"errors"
)

// MissCorpusRecord is one independent historical row. It is not a live test prompt.
type MissCorpusRecord struct {
	Messages    json.RawMessage   `json:"messages"`
	Model       string            `json:"model"`
	Revision    string            `json:"model_revision"`
	Count       int               `json:"count"`
	Tail        bool              `json:"tail"`
	Cacheable   *bool             `json:"cacheable"`
	Fence       string            `json:"fence"`
	Indexed     *bool             `json:"indexed"`
	Reason      string            `json:"reason"`
	Answer      string            `json:"answer"`
	Temperature *float64          `json:"temperature"`
	TenantID    string            `json:"tenant_id"`
	Parameters  json.RawMessage   `json:"parameters"`
	Extra       map[string]string `json:"extra"`
}

// MissPreheat is safe to index through the existing semantic profile path.
// It is not an exact L1/L2 store.
type MissPreheat struct {
	Model              string
	ModelRevision      string
	NormalizedMessages []byte
	Answer             []byte
	Temperature        *float64
	TenantID           string
	Parameters         GenerationParams
	Extra              map[string]string
}

// MissConversionStats separates rare, unindexed, busy, and fence outcomes.
// A conversion can raise later hit rate; it does not promise a P99 change.
type MissConversionStats struct {
	Seen             int `json:"seen"`
	Preheated        int `json:"preheated"`
	SkippedRare      int `json:"skipped_rare"`
	SkippedNew       int `json:"skipped_new"`
	SkippedUnindexed int `json:"skipped_not_indexed"`
	SkippedBusy      int `json:"skipped_busy"`
	SkippedFence     int `json:"skipped_fence"`
	SkippedTail      int `json:"skipped_not_tail"`
}

// MissConversionPlan is the startup result. Preheat never contains rejected rows.
type MissConversionPlan struct {
	Stats   MissConversionStats
	Preheat []MissPreheat
}

// MissConversionOptions comes from M0. Zero min/max use 3 and 64.
type MissConversionOptions struct {
	MinRepeats int
	MaxPreheat int
	TailOnly   bool
	Policy     Policy
}

// ConvertMissCorpus classifies a JSONL corpus. It does not contact a model or a vector store.
func ConvertMissCorpus(raw []byte, opts MissConversionOptions) (MissConversionPlan, error) {
	if opts.MinRepeats <= 0 {
		opts.MinRepeats = 3
	}
	if opts.MaxPreheat <= 0 {
		opts.MaxPreheat = 64
	}
	if !opts.Policy.Enabled && opts.Policy.SensitivePatterns == nil {
		opts.Policy = DefaultPolicy()
	}
	var plan MissConversionPlan
	lines := bytes.Split(raw, []byte("\n"))
	for _, line := range lines {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] == '#' {
			continue
		}
		var row MissCorpusRecord
		if err := json.Unmarshal(line, &row); err != nil {
			return plan, err
		}
		plan.Stats.Seen++
		switch {
		case row.Reason == "new":
			plan.Stats.SkippedNew++
			continue
		case row.Reason == "busy_skip":
			plan.Stats.SkippedBusy++
			continue
		case row.Indexed != nil && !*row.Indexed:
			plan.Stats.SkippedUnindexed++
			continue
		case row.Fence != "" && row.Fence != "ok":
			plan.Stats.SkippedFence++
			continue
		case row.Cacheable != nil && !*row.Cacheable:
			plan.Stats.SkippedFence++
			continue
		case opts.TailOnly && !row.Tail:
			plan.Stats.SkippedTail++
			continue
		case row.Count < opts.MinRepeats:
			plan.Stats.SkippedRare++
			continue
		case len(row.Answer) == 0 || len(row.Messages) == 0 || row.Model == "":
			plan.Stats.SkippedUnindexed++
			continue
		}
		normalized, err := NormalizeMessages(row.Messages)
		if err != nil {
			return plan, err
		}
		params := GenerationParams{Temperature: row.Temperature}
		if len(row.Parameters) > 0 {
			params, err = ExtractParams(row.Parameters)
			if err != nil {
				return plan, err
			}
		}
		check := CheckInput{Temperature: params.Temperature, Tools: params.Tools,
			HasToolChoice: params.HasToolChoice(), ResponseFormat: params.ResponseFormat, Text: string(row.Messages)}
		decision := opts.Policy.Check(opts.Policy.toolPolicyInput(check, params, row.Messages))
		if !decision.Allowed || decision.BypassOnly {
			plan.Stats.SkippedFence++
			continue
		}
		if len(plan.Preheat) >= opts.MaxPreheat {
			continue
		}
		plan.Preheat = append(plan.Preheat, MissPreheat{
			Model:              row.Model,
			ModelRevision:      row.Revision,
			NormalizedMessages: normalized,
			Answer:             append([]byte(nil), row.Answer...),
			Temperature:        row.Temperature,
			TenantID:           row.TenantID,
			Parameters:         params,
			Extra:              toolPolicyScope(row.Extra, decision),
		})
		plan.Stats.Preheated++
	}
	if plan.Stats.Seen == 0 {
		return plan, errors.New("miss conversion corpus is empty")
	}
	return plan, nil
}
