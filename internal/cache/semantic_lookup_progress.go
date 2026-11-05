package cache

import "sync"

type SemanticStage1Verdict string

const (
	SemanticStage1Candidates   SemanticStage1Verdict = "candidates"
	SemanticStage1DefiniteMiss SemanticStage1Verdict = "definite_miss"
	SemanticStage1Escalate     SemanticStage1Verdict = "escalate"
)

// SemanticStage1Decision reports planning, never authorization to replay an answer.
type SemanticStage1Decision struct {
	Verdict        SemanticStage1Verdict
	Reason         string
	CandidateCount int
}

// SemanticLookupProgress belongs to one lookup and must not be copied or reused.
// Early returns before planning publish nothing; callers must also await lookup
// completion or their context. A decision is not the lookup's final result.
type SemanticLookupProgress struct {
	once   sync.Once
	stage1 chan SemanticStage1Decision
}

func NewSemanticLookupProgress() *SemanticLookupProgress {
	return &SemanticLookupProgress{stage1: make(chan SemanticStage1Decision, 1)}
}

// Stage1 returns at most one actual local plan. The channel is never closed.
// A nil receiver or a zero value disables progress, just like a nil input field.
func (p *SemanticLookupProgress) Stage1() <-chan SemanticStage1Decision {
	if p == nil {
		return nil
	}
	return p.stage1
}

func (p *SemanticLookupProgress) publish(plan stage1Plan) {
	if p == nil || p.stage1 == nil {
		return
	}
	p.once.Do(func() {
		verdict := SemanticStage1Escalate
		switch plan.Verdict {
		case stage1Candidates:
			verdict = SemanticStage1Candidates
		case stage1DefiniteMiss:
			verdict = SemanticStage1DefiniteMiss
		}
		select {
		case p.stage1 <- SemanticStage1Decision{Verdict: verdict, Reason: plan.Reason, CandidateCount: len(plan.CandidateIDs)}:
		default:
		}
	})
}
