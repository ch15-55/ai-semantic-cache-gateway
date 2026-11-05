package cache

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// Opt-in offline inspection. External fixture labels select comparisons only;
// production parsing never reads the corpus, labels or expected identities.
func TestSemanticStrict5050Diagnostic(t *testing.T) {
	labels, sources, output := os.Getenv("MAAS_GATEWAY_DIAGNOSTIC_LABELS"), os.Getenv("MAAS_GATEWAY_DIAGNOSTIC_SOURCES"), os.Getenv("MAAS_GATEWAY_DIAGNOSTIC_OUTPUT")
	if labels == "" || sources == "" || output == "" {
		t.Skip("external absolute diagnostic paths are required")
	}
	for _, path := range []string{labels, sources, output} {
		if !filepath.IsAbs(path) {
			t.Fatal("diagnostic paths must be absolute")
		}
	}
	read := func(path string, visit func([]byte)) {
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		s := bufio.NewScanner(f)
		for s.Scan() {
			visit(s.Bytes())
		}
		if err := s.Err(); err != nil {
			t.Fatal(err)
		}
	}
	primes := map[string]string{}
	read(sources, func(line []byte) {
		var row struct {
			Intent string `json:"intent_id"`
			Prompt string `json:"prompt"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			t.Fatal(err)
		}
		primes[row.Intent] = row.Prompt
	})
	counts := map[string]int{}
	samples := map[string][]map[string]any{}
	read(labels, func(line []byte) {
		var row struct {
			ID     string `json:"session_id"`
			Cohort string `json:"cohort"`
			Intent string `json:"intent_id"`
			Prompt string `json:"prompt"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			t.Fatal(err)
		}
		if row.Cohort != "REPEAT" {
			return
		}
		source, ok := primes[row.Intent]
		if !ok {
			t.Fatal("missing source")
		}
		querySlots, sourceSlots := extractSlots(row.Prompt), extractSlots(source)
		mismatch := semanticSlotMismatch(querySlots, sourceSlots)
		keys := []string{}
		if querySlots[string(slotNegation)] != sourceSlots[string(slotNegation)] {
			keys = append(keys, "negation")
		}
		if semanticQuestionFactSlotMismatch(querySlots[string(slotFact)], sourceSlots[string(slotFact)]) != semanticSlotMatch {
			keys = append(keys, "question_fact")
		}
		for _, rule := range semanticSlotRules {
			a, aok := querySlots[string(rule.kind)]
			b, bok := sourceSlots[string(rule.kind)]
			if (aok != bok && (rule.oneSided || rule.oneSidedQuery && aok)) || (aok && bok && a != b) {
				keys = append(keys, string(rule.kind))
			}
		}
		target := semanticTargetMismatch(semanticEntry{Question: row.Prompt}, semanticEntry{Question: source})
		keyBytes, _ := json.Marshal(struct {
			Intent string
			Slot   int
			Keys   []string
			Target bool
		}{row.Intent, mismatch, keys, target})
		key := string(keyBytes)
		counts[key]++
		if len(samples[key]) < 2 {
			samples[key] = append(samples[key], map[string]any{"id": row.ID, "prompt": row.Prompt, "source": source, "query_slots": querySlots, "source_slots": sourceSlots, "query_fact": semanticQuestionFactFrom(row.Prompt), "source_fact": semanticQuestionFactFrom(source), "query_claim": claimScopeSlots(semanticEntry{Question: row.Prompt}), "source_claim": claimScopeSlots(semanticEntry{Question: source})})
		}
	})
	encoded, err := json.MarshalIndent(map[string]any{"counts": counts, "samples": samples, "scope": "offline parsing only; no performance or model retrieval evidence"}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(output, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	t.Logf("diagnostic groups=%d output=%s", len(counts), output)
}
