package cache

import (
	"encoding/json"
	"math/big"
	"strings"
)

// This capability is available only in an answer-guard-enabled instance. Each
// side must prove its entire body, explicit unit and final integer contract.
// Nothing is borrowed from the candidate, its answer, stored slots, or a GT.
func semanticGuardedIntegerTask(question string) *semanticTaskV5View {
	// Preserve the existing v5 complete-task parser's syntactic size/safety cap.
	if len(question) > 16384 || strings.Contains(question, "`") || semanticRelationSplitNumberRE.MatchString(question) || !semanticRectangleTaskDetected(question) {
		return nil
	}
	clause := semanticAnswerIntegerOnlyRE.FindStringIndex(question)
	if clause == nil {
		return nil
	}
	body := question[:clause[0]]
	if contract := semanticSplitTaskOutput(body); !contract.Valid || contract.Present {
		return nil // An earlier output instruction is not removable world context.
	}
	ast := semanticASTRun(body, semanticAnswerGrammars())
	if ast.HardReject || len(ast.Candidates) != 1 || ast.Candidates[0].Kind != "rectangle" {
		return nil
	}
	facts := ast.Candidates[0].Facts
	allowed := map[string]bool{"a": true, "a_unit": true, "b": true, "b_unit": true, "task": true, "output_unit": true}
	for key := range facts {
		if !allowed[key] {
			return nil
		}
	}
	proof, known := semanticGuardRectangle(question)
	if !known || proof == nil || proof.unit == "" || (strings.HasSuffix(proof.unit, "2") != (proof.power == 2)) {
		return nil
	}
	// The requested integer must be representable in the stated physical unit.
	scale := semanticRectanglePhysicalLength("1", strings.TrimSuffix(proof.unit, "2"))
	if scale == nil || scale.Sign() <= 0 {
		return nil
	}
	if proof.power == 2 {
		scale.Mul(scale, scale)
	}
	quantity := new(big.Rat).Quo(proof.value, scale)
	if !quantity.IsInt() {
		return nil
	}
	copyFacts := cloneStringMap(facts)
	identity, _ := json.Marshal([]any{"guarded-integer-rectangle-v1", copyFacts, "integer"})
	return &semanticTaskV5View{kind: "rectangle", facts: copyFacts, relation: string(identity)}
}
