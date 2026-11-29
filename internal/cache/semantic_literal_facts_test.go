package cache

import (
	"encoding/json"
	"os"
	"testing"
)

func literalFactOptions() SemanticOptions {
	temperature := .25
	return SemanticOptions{SingleTurnOnly: true, SkipTemporal: true, strictCompletion: true,
		MaxTemperature: &temperature, MinCosine: .85, FastAcceptCosine: .95, MinLengthRatio: .8, MaxLengthRatio: 1.25,
		DenseCandidates: 1, SparseCandidates: 1, FusedCandidates: 1,
		VectorStore: SemanticVectorStoreOptions{Driver: "redis_stack"},
		Score: SemanticScoreOptions{Question: .35, Evidence: .35, Session: .15, Slots: .15,
			Threshold: .92, Margin: .08, minDense: .85}}
}

func literalFactEntry(text string) semanticEntry {
	return semanticEntry{ID: "record", Question: text, taskContextFree: true, Slots: extractSlots(text),
		ModelScope: "model", PromptScope: "prompt", DenseScore: .99, Value: []byte(engineeringAnswer)}
}

func literalFactAccepts(query, stored semanticEntry, opts SemanticOptions) (fast, rerank bool) {
	query.Slots = semanticEntryQuestionFactSlots(query)
	candidates, _ := hybridCandidates(query, nil, []semanticEntry{stored}, opts)
	targets := semanticTargetMemo{query: query}
	_, _, fast = semanticFastWinner(query, nil, candidates, []semanticEntry{stored}, opts, targets.mismatch)
	if len(candidates) != 0 {
		winner := candidates[0]
		winner.rerank, winner.logit = .99, 8
		rerank = semanticDecisionReason(winner, .99, opts.Score, targets.mismatch(winner.entry)) == "accepted"
	}
	return
}

func TestSemanticLiteralFactsAcrossAcceptancePaths(t *testing.T) {
	opts := literalFactOptions()
	for _, tc := range []struct {
		name, anchor, rewrite, changed string
		slot                           semanticSlotKind
	}{
		{"title-and-quotes", "请核对档案《北辰》的记录内容。", "请核实档案「北辰」的记录内容。", "请核对档案『南河』的记录内容。", slotLiteralEntity},
		{"assignment-only", "请核对档案“北辰”的原始值为甲乙。", "请核实档案《北辰》的原值是甲乙。", "请核对档案“北辰”的原始值为丙丁。", slotAssignment},
		{"direction", "一亩等于多少平方米？", "一亩折合多少平方米？", "一平方米等于多少亩？", slotConversion},
		{"ordinary-paraphrase", "请确认，压力监测的等待时长以秒登记。", "烦请核对，压力监测的等待时长用秒填写。", "压力监测的等待时长以毫秒登记。", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacy := literalFactEntry(tc.anchor)
			if tc.slot != "" {
				changed := literalFactEntry(tc.changed)
				current := semanticEntryQuestionFactSlots(changed)[string(tc.slot)]
				legacy.Slots[string(tc.slot)] = current
				projected := semanticEntryQuestionFactSlots(legacy)[string(tc.slot)]
				if current == "" || projected == "" || projected == current {
					t.Fatalf("stored slot was not rebuilt from the candidate text: %q/%q", projected, current)
				}
			}
			if fast, rerank := literalFactAccepts(literalFactEntry(tc.rewrite), legacy, opts); !fast || !rerank {
				t.Fatalf("valid rewrite rejected by fast=%v or rerank=%v", fast, rerank)
			}
			if fast, rerank := literalFactAccepts(literalFactEntry(tc.changed), legacy, opts); fast || rerank {
				t.Fatalf("fact changed but accepted by fast=%v or rerank=%v", fast, rerank)
			}
		})
	}
	if semanticConversionIdentity("一亩地多大面积") == "" ||
		semanticConversionIdentity("一亩地多大面积") == semanticConversionIdentity("一平方米等于多少亩") {
		t.Fatal("implicit source area must stay distinct from the reverse conversion")
	}
}

func TestSemanticLiteralFactsS5aRegression(t *testing.T) {
	raw, err := os.ReadFile("testdata/r2-l3-literal-facts.json")
	if err != nil {
		t.Fatal(err)
	}
	var pairs []struct {
		ID, Kind, Query, Candidate string
		WrongAnswer                bool `json:"wrong_answer"`
	}
	if err := json.Unmarshal(raw, &pairs); err != nil || len(pairs) != 117 {
		t.Fatalf("expected 117 frozen pairs, got %d: %v", len(pairs), err)
	}
	wrong := 0
	for _, pair := range pairs {
		if pair.WrongAnswer {
			wrong++
		}
		t.Run(pair.ID, func(t *testing.T) {
			q, e := literalFactEntry(pair.Query), literalFactEntry(pair.Candidate)
			qs, es := semanticEntryQuestionFactSlots(q), semanticEntryQuestionFactSlots(e)
			if pair.Kind == "DuReader_robust" {
				if a, b := qs[string(slotInlineSource)], es[string(slotInlineSource)]; a == "" || b == "" || a == b {
					t.Fatal("different extraction requests were not fenced")
				}
			} else if qs[string(slotLiteralEntity)] == es[string(slotLiteralEntity)] &&
				qs[string(slotAssignment)] == es[string(slotAssignment)] {
				t.Fatal("changed name or binding was lost")
			}
			if fast, rerank := literalFactAccepts(q, e, literalFactOptions()); fast || rerank {
				t.Fatalf("frozen conflict accepted by fast=%v or rerank=%v", fast, rerank)
			}
		})
	}
	if wrong != 115 {
		t.Fatalf("expected 115 wrong-answer fixtures, got %d", wrong)
	}
}
