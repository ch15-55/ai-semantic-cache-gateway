package legacyguard

import (
	"regexp"
	"strings"

	"maas-smart-gateway/internal/cache/taskast"
)

// CanReview checks the remaining task grammar after cache scope is fenced.
func CanReview(question string) bool {
	if len(question) > 16384 || strings.Contains(question, "`") || semanticRelationSplitNumberRE.MatchString(question) {
		return false
	}
	contract := SplitOutput(question)
	if !contract.Present || !contract.Valid {
		return false
	}
	ast := taskast.Parse(contract.Body)
	return !ast.HardReject && len(ast.Candidates) == 0
}

// UncontradictedOutput rejects ambiguous or incompletely bound output.
func UncontradictedOutput(question string) bool {
	contract := SplitOutput(question)
	if !contract.Present || !contract.Valid {
		return false
	}
	ast := taskast.Parse(contract.Body)
	if ast.HardReject {
		return false
	}
	if len(ast.Candidates) > 0 {
		view, recognized := Prove(question)
		return recognized && view != nil
	}
	return true
}

// CheckOutput matches an answer against a complete explicit legacy contract.
func CheckOutput(question, answer string) bool {
	contract := SplitOutput(question)
	if !contract.Valid {
		return false
	}
	if !contract.Present {
		return true
	}
	spec, ok := semanticParseTaskOutput(contract.Raw)
	if !ok {
		return false
	}
	for _, renderer := range spec.renderers {
		pattern := regexp.QuoteMeta(renderer)
		pattern = strings.ReplaceAll(pattern, "HH:MM", `(?:[01][0-9]|2[0-3]):[0-5][0-9]`)
		pattern = strings.ReplaceAll(pattern, "N", semanticOutputNumber)
		pattern = strings.ReplaceAll(pattern, "D", `[0-9]+`)
		if regexp.MustCompile("^(?:" + pattern + ")$").MatchString(answer) {
			return true
		}
	}
	return false
}
