package legacyguard

import (
	"maas-smart-gateway/internal/cache/taskast"
	"maps"

	"encoding/json"
	"math/big"
	"strings"
)

// This capability is available only in an answer-guard-enabled instance. Each
// side must prove its entire body, explicit unit and final integer contract.
// Nothing is borrowed from the candidate, its answer, stored slots, or a GT.
func GuardedInteger(question string) *Proof {
	// Preserve the existing v5 complete-task parser's syntactic size/safety cap.
	if len(question) > 16384 || strings.Contains(question, "`") || semanticRelationSplitNumberRE.MatchString(question) || !DetectRectangle(question) {
		return nil
	}
	clause := semanticAnswerIntegerOnlyRE.FindStringIndex(question)
	if clause == nil {
		return nil
	}
	body := question[:clause[0]]
	if contract := SplitOutput(body); !contract.Valid || contract.Present {
		return nil // An earlier output instruction is not removable world context.
	}
	ast := taskast.ParseAnswer(body)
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
	proof := rectangleFromFacts(facts, semanticOutputUnit(facts["output_unit"]), true)
	if proof == nil || proof.unit == "" || (strings.HasSuffix(proof.unit, "2") != (proof.power == 2)) {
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
	copyFacts := maps.Clone(facts)
	identity, _ := json.Marshal([]any{"guarded-integer-rectangle-v1", copyFacts, "integer"})
	return &Proof{Kind: "rectangle", facts: copyFacts, Relation: string(identity)}
}
