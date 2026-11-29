// 模块边界声明
// 职责 封闭任务、关系与输出契约的可选语义护栏。
// 接口文档 docs/interfaces/legacyguard.md

package legacyguard

import (
	"encoding/json"
	"sort"
	"strings"
)

// A projection is proved from this side's complete ORIGINAL task, never from
// the other candidate or from text with constraints removed. Low-level parsers,
// model inputs, IDs, all other slot kinds and applicability gates remain intact.
type Projection struct {
	Quantity, Quantifier string
	Structured           *Proof
}

func Project(question string, disableAST ...bool) (Projection, bool) {
	if task, recognized := Prove(question, disableAST...); recognized {
		if task == nil {
			return Projection{}, false
		}
		return Projection{Structured: task}, true
	}
	var fields []string
	if json.Unmarshal([]byte(Relation(question, disableAST...)), &fields) != nil || len(fields) == 0 {
		return Projection{}, false
	}
	var numbers []string
	view := Projection{}
	switch fields[0] {
	case "inventory":
		if len(fields) != 4 {
			return view, false
		}
		numbers = fields[2:4]
	case "volume_ratio":
		if len(fields) != 10 {
			return view, false
		}
		numbers = []string{fields[2], fields[4], fields[6]}
	case "account_and_quota":
		if len(fields) != 7 || fields[1] != "necessary" {
			return view, false
		}
		numbers, view.Quantifier = fields[5:7], "necessary"
	case "set_membership":
		if len(fields) != 4 || fields[1] != "allow" {
			return view, false
		}
		// The grammar defines the entire finite allowed set, not examples.
		numbers = semanticRelationListSplitRE.Split(fields[2], -1)
		numbers = append(numbers, fields[3])
		view.Quantifier = "closed_allow"
	case "rectangle":
		if len(fields) != 8 {
			return view, false
		}
		numbers = []string{fields[2], fields[4]}
	case "linear_tariff":
		if len(fields) != 8 {
			return view, false
		}
		numbers = []string{fields[2], fields[5]}
	default:
		return view, false
	}
	set := make(map[string]struct{}, len(numbers))
	for _, n := range numbers {
		set[n] = struct{}{}
	}
	view.Quantity = joinSortedSet(set)
	return view, true
}

// Quantities returns the canonical scalar facts from a complete proof.
func (p *Proof) Quantities() string {
	quantities := map[string]struct{}{}
	for key, value := range p.facts {
		if key == "members" {
			for _, member := range semanticRelationListSplitRE.Split(value, -1) {
				quantities[member] = struct{}{}
			}
		} else if semanticRelationNumeric(value) != "" {
			quantities[value] = struct{}{}
		}
	}
	return joinSortedSet(quantities)
}

func joinSortedSet(set map[string]struct{}) string {
	values := make([]string, 0, len(set))
	for v := range set {
		values = append(values, v)
	}
	sort.Strings(values)
	return strings.Join(values, "|")
}
