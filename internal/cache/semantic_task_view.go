package cache

import "maas-smart-gateway/internal/cache/legacyguard"

func semanticClosedTaskProjection(e semanticEntry) (legacyguard.Projection, bool) {
	if !e.taskContextFree || e.Evidence != "" || e.Session != "" {
		return legacyguard.Projection{}, false
	}
	if e.guardedIntegerProof && !e.disableTaskAST {
		if task := legacyguard.GuardedInteger(e.Question); task != nil {
			return legacyguard.Projection{Structured: task}, true
		}
	}
	return semanticClosedTaskProof(e.Question, e.disableTaskAST)
}

func semanticClosedTaskProof(question string, disableAST ...bool) (legacyguard.Projection, bool) {
	return legacyguard.Project(semanticSafetyQuestion(question), disableAST...)
}

func setSemanticTaskRelationSlot(slots map[string]string, text string, disableAST ...bool) {
	delete(slots, string(slotTaskRelation))
	if value := legacyguard.Relation(text, disableAST...); value != "" {
		slots[string(slotTaskRelation)] = value
	}
}

func applySemanticClosedTaskSlots(e semanticEntry, slots map[string]string) {
	view, ok := semanticClosedTaskProjection(e)
	if !ok {
		return
	}
	applySemanticClosedTaskViewSlots(view, slots)
}

func applySemanticClosedTaskViewSlots(view legacyguard.Projection, slots map[string]string) {
	if view.Structured != nil {
		applySemanticTaskV5Slots(view.Structured, slots)
		return
	}
	// The complete relation already binds the unit when the task requests one.
	delete(slots, string(slotRequestedUnit))
	slots[string(slotQuantity)] = view.Quantity
	if view.Quantifier == "" {
		delete(slots, string(slotQuantifier))
	} else {
		slots[string(slotQuantifier)] = view.Quantifier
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
	if view.Structured != nil {
		slots[string(slotQuantifier)] = view.Structured.Relation
		slots[string(slotTarget)] = view.Structured.Kind
		return
	}
	if view.Quantifier == "" {
		delete(slots, string(slotQuantifier))
	} else {
		slots[string(slotQuantifier)] = view.Quantifier
	}
}

func applySemanticTaskV5Slots(task *legacyguard.Proof, slots map[string]string) {
	// A complete numeric proof cannot hide a concrete requested configuration
	// fact. Unknown lexical classification of the closed task is replaceable.
	if fact := slots[string(slotFact)]; fact != "" && fact != "?" {
		return
	}
	// These lexical kinds are wholly owned by the complete body + renderer
	// proof. Numeric roles, directions, units, polarity, closed-set/iff scope,
	// requested quantity and output style remain in the exact relation. All
	// other kinds (identity/model/configuration/context) remain untouched.
	for _, kind := range []semanticSlotKind{slotAmount, slotPercent, slotDuration, slotQuantity, slotUnit, slotRequestedUnit, slotMagnitude, slotRate, slotQuantifier, slotClock, slotNegation, slotTarget, slotFact} {
		delete(slots, string(kind))
	}
	if quantities := task.Quantities(); quantities != "" {
		slots[string(slotQuantity)] = quantities
	}
	slots[string(slotTaskRelation)] = task.Relation
	slots[string(slotNegation)] = "false" // Typed polarity is part of task.Relation.
}
