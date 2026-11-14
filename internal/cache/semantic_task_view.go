package cache

import (
	"encoding/json"
)

// A projection is proved from this side's complete ORIGINAL task, never from
// the other candidate or from text with constraints removed. Low-level parsers,
// model inputs, IDs, all other slot kinds and applicability gates remain intact.
type semanticClosedTaskView struct {
	quantity, quantifier string
	structured           *semanticTaskV5View
}

func semanticClosedTaskProjection(e semanticEntry) (semanticClosedTaskView, bool) {
	if !e.taskContextFree || e.Evidence != "" || e.Session != "" {
		return semanticClosedTaskView{}, false
	}
	if e.guardedIntegerProof {
		if task := semanticGuardedIntegerTask(e.Question); task != nil {
			return semanticClosedTaskView{structured: task}, true
		}
	}
	return semanticClosedTaskProof(e.Question)
}

func semanticClosedTaskProof(question string) (semanticClosedTaskView, bool) {
	if task, recognized := semanticTaskV5Proof(semanticSafetyQuestion(question)); recognized {
		if task == nil {
			return semanticClosedTaskView{}, false
		}
		return semanticClosedTaskView{structured: task}, true
	}
	var fields []string
	if json.Unmarshal([]byte(semanticTaskRelationValue(semanticSafetyQuestion(question))), &fields) != nil || len(fields) == 0 {
		return semanticClosedTaskView{}, false
	}
	var numbers []string
	view := semanticClosedTaskView{}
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
		numbers, view.quantifier = fields[5:7], "necessary"
	case "set_membership":
		if len(fields) != 4 || fields[1] != "allow" {
			return view, false
		}
		// The grammar defines the entire finite allowed set, not examples.
		numbers = semanticRelationListSplitRE.Split(fields[2], -1)
		numbers = append(numbers, fields[3])
		view.quantifier = "closed_allow"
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
	view.quantity = joinSortedSet(set)
	return view, true
}

func applySemanticClosedTaskSlots(e semanticEntry, slots map[string]string) {
	view, ok := semanticClosedTaskProjection(e)
	if !ok {
		return
	}
	if view.structured != nil {
		applySemanticTaskV5Slots(view.structured, slots)
		return
	}
	slots[string(slotQuantity)] = view.quantity
	if view.quantifier == "" {
		delete(slots, string(slotQuantifier))
	} else {
		slots[string(slotQuantifier)] = view.quantifier
	}
	// A complete numeric task proves the generic configuration fact parser
	// misclassified it. A concrete requested configuration fact is never hidden.
	if slots[string(slotFact)] == "?" {
		delete(slots, string(slotFact))
	}
}

func applySemanticClosedTaskClaims(e semanticEntry, slots map[string]string) {
	view, ok := semanticClosedTaskProjection(e)
	if !ok {
		return
	}
	if view.structured != nil {
		slots[string(slotQuantifier)] = view.structured.relation
		slots[string(slotTarget)] = view.structured.kind
		return
	}
	if view.quantifier == "" {
		delete(slots, string(slotQuantifier))
	} else {
		slots[string(slotQuantifier)] = view.quantifier
	}
}

func applySemanticTaskV5Slots(task *semanticTaskV5View, slots map[string]string) {
	// A complete numeric proof cannot hide a concrete requested configuration
	// fact. Unknown lexical classification of the closed task is replaceable.
	if fact := slots[string(slotFact)]; fact != "" && fact != "?" {
		return
	}
	// These lexical kinds are wholly owned by the complete body + renderer
	// proof. Numeric roles, directions, units, polarity, closed-set/iff scope,
	// requested quantity and output style remain in the exact relation. All
	// other kinds (identity/model/configuration/context) remain untouched.
	for _, kind := range []semanticSlotKind{slotAmount, slotPercent, slotDuration, slotQuantity, slotUnit, slotMagnitude, slotRate, slotQuantifier, slotClock, slotNegation, slotTarget, slotFact} {
		delete(slots, string(kind))
	}
	quantities := map[string]struct{}{}
	for key, value := range task.facts {
		if key == "members" {
			for _, member := range semanticRelationListSplitRE.Split(value, -1) {
				quantities[member] = struct{}{}
			}
		} else if semanticRelationNumeric(value) != "" {
			quantities[value] = struct{}{}
		}
	}
	if len(quantities) != 0 {
		slots[string(slotQuantity)] = joinSortedSet(quantities)
	}
	slots[string(slotTaskRelation)] = task.relation
	slots[string(slotNegation)] = "false" // Typed polarity is part of task.relation.
}
