package cache

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// Optional offline parsing diagnostic: no dependency calls or model scores.
// The same test can run with archived v7 source overlays and current source.
func TestSemanticOutputOnlyFrozenParseCoverage(t *testing.T) {
	labelsPath, primeDir, reportPath := os.Getenv("MAAS_GATEWAY_QUANTIFIER_LABELS"), os.Getenv("MAAS_GATEWAY_QUANTIFIER_PRIME_DIR"), os.Getenv("MAAS_GATEWAY_QUANTIFIER_REPORT")
	if labelsPath == "" || primeDir == "" || reportPath == "" {
		t.Skip("optional frozen-input parse diagnostic is not configured")
	}
	for _, path := range []string{labelsPath, primeDir, reportPath} {
		if !filepath.IsAbs(path) {
			t.Fatal("diagnostic paths must be absolute")
		}
	}
	type group struct {
		Total           int              `json:"total"`
		QuantifierSlots int              `json:"quantifier_directional_compatible"`
		QuantifierClaim int              `json:"quantifier_claim_compatible"`
		FullSlots       int              `json:"full_slots_compatible"`
		FinalTarget     int              `json:"final_target_compatible"`
		Both            int              `json:"full_slots_and_target_compatible"`
		Stage1AndBoth   int              `json:"stage1_own_prime_and_both_compatible"`
		Stage1Reasons   map[string]int   `json:"stage1_reasons"`
		Examples        []map[string]any `json:"changed_quantifier_full_compatible_examples"`
	}
	groups := map[string]*group{}
	primes := map[string]semanticEntry{}
	var entries []semanticEntry
	identity := sha256.New()
	quantifiers := sha256.New()
	appendIdentity := func(id string, e semanticEntry) {
		slots := cloneStringMap(e.Slots)
		delete(slots, string(slotQuantifier))
		value, err := json.Marshal([]any{id, semanticID(e), e.Question, e.Evidence, e.Session, slots, stage1IndexKeys(e.Question + "\n" + e.Evidence), semanticModelQuestion(e.Question), semanticEmbeddingModelQuestion(e), semanticRerankQuery(e.Question)})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = identity.Write(append(value, '\n'))
		value, _ = json.Marshal([]string{id, e.Slots[string(slotQuantifier)], claimScopeValue(e, slotQuantifier)})
		_, _ = quantifiers.Write(append(value, '\n'))
	}
	for i := 1; i <= 4; i++ {
		var source struct {
			Intent  string `json:"intent_id"`
			Request struct {
				Messages []struct {
					Role, Content string
				} `json:"messages"`
			} `json:"request"`
		}
		data, err := os.ReadFile(filepath.Join(primeDir, fmt.Sprintf("source-%02d.json", i)))
		if err != nil || json.Unmarshal(data, &source) != nil || len(source.Request.Messages) != 1 || source.Request.Messages[0].Role != "user" {
			t.Fatalf("invalid prime %d: %v", i, err)
		}
		e := semanticEntryFrom(stage1TestInput("tenant-a", source.Request.Messages[0].Content), "kb-r1", 4096)
		e.ID = semanticID(e)
		primes[source.Intent] = e
		entries = append(entries, e)
		groups[source.Intent] = &group{Stage1Reasons: map[string]int{}}
		appendIdentity(source.Intent, e)
	}
	opts := DefaultStage1Options()
	opts.LocalBudget = 0 // deterministic offline parsing, never a load result
	index := newSemanticIndex(opts)
	index.load(entries)
	file, err := os.Open(labelsPath)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 4096), 1024*1024)
	total := 0
	for scanner.Scan() {
		var label struct {
			SessionID string `json:"session_id"`
			Cohort    string `json:"cohort"`
			Intent    string `json:"prime_intent_id"`
			Prompt    string `json:"prompt"`
			Sequence  int    `json:"sequence_index"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &label); err != nil {
			t.Fatal(err)
		}
		if label.Cohort != "REPEAT" {
			continue
		}
		prime, ok := primes[label.Intent]
		if !ok {
			t.Fatalf("unknown labelled prime %q", label.Intent)
		}
		query := semanticEntryFrom(stage1TestInput("tenant-a", label.Prompt), "kb-r1", 4096)
		appendIdentity(label.SessionID, query)
		g := groups[label.Intent]
		g.Total++
		total++
		q, p := query.Slots[string(slotQuantifier)], prime.Slots[string(slotQuantifier)]
		if q == "" || (p != "" && q == p) {
			g.QuantifierSlots++
		}
		if claimScopeValue(query, slotQuantifier) == claimScopeValue(prime, slotQuantifier) {
			g.QuantifierClaim++
		}
		full := semanticSlotMismatch(query.Slots, prime.Slots) == semanticSlotMatch
		target := !semanticTargetMismatch(query, prime)
		if full {
			g.FullSlots++
		}
		if target {
			g.FinalTarget++
		}
		if full && target {
			g.Both++
		}
		plan := index.plan(query)
		reason := plan.Reason
		if reason == "" {
			reason = "candidates"
		}
		g.Stage1Reasons[reason]++
		for _, id := range plan.CandidateIDs {
			if id == prime.ID && full && target {
				g.Stage1AndBoth++
			}
		}
		var literalValues = map[string]struct{}{}
		for _, value := range slotQuantifierRE.FindAllString(label.Prompt, -1) {
			literalValues[slotQuantifierTerm[value]] = struct{}{}
		}
		literal := joinSortedSet(literalValues)
		if literal != q && full && target && len(g.Examples) < 2 {
			g.Examples = append(g.Examples, map[string]any{"session_id": label.SessionID, "sequence_index": label.Sequence, "literal_quantifier": literal, "task_quantifier": q, "prime_quantifier": p, "stage1_reason": reason})
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if total != 32768 {
		t.Fatalf("expected all frozen32768 REPEAT, got %d", total)
	}
	for intent, g := range groups {
		if g.Total != 8192 {
			t.Fatalf("%s expected8192 REPEAT, got%d", intent, g.Total)
		}
	}
	report := map[string]any{"schema": "frozen_output_only_parse_coverage_v1", "revision": os.Getenv("MAAS_GATEWAY_QUANTIFIER_REVISION"), "total_repeat": total, "groups": groups, "identity_nonquantifier_keywords_and_actual_model_input_chain_sha256": hex.EncodeToString(identity.Sum(nil)), "quantifier_chain_sha256": hex.EncodeToString(quantifiers.Sum(nil)), "scope": "Four primed raw questions in identical synthetic test fences; no learned profiles. Real parser, Stage1 and final target only; LocalBudget=0 for deterministic parsing. No embedding/vector/rerank calls, score, margin, HIT, actual-window candidate provenance or performance inference."}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(reportPath, append(data, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	t.Logf("parse-only coverage saved: %s", reportPath)
}
