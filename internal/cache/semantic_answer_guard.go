package cache

import (
	"encoding/json"
	"errors"
	"math/big"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
)

type SemanticAnswerGuardOptions struct {
	Enabled        bool
	MaxAnswerBytes int64
}

// AnswerCacheDecision is a bounded content-admission result, not a certificate
// of arbitrary model factual correctness. Reasons never contain response text.
type AnswerCacheDecision struct {
	Allowed      bool
	MathVerified bool
	Reason       string
}

type SemanticAnswerGuardStats struct {
	Checked           int64 `json:"checked"`
	MathVerified      int64 `json:"math_verified"`
	SchemaOnly        int64 `json:"schema_only"`
	AdmissionRejected int64 `json:"admission_rejected"`
	ReplayRejected    int64 `json:"replay_rejected"`
}

type semanticAnswerGuardCounters struct {
	checked, proved, schema, admissionRejected, replayRejected atomic.Int64
}

func (o SemanticAnswerGuardOptions) validate(opts SemanticOptions) error {
	limit, err := semanticResponseLimit(opts.VectorStore.MaxResponseBytes)
	if err != nil {
		return err
	}
	if o.MaxAnswerBytes < 0 || o.Enabled && (!opts.Enabled || opts.Mode != "enforce" || o.MaxAnswerBytes <= 0 || o.MaxAnswerBytes > limit) {
		return errors.New("answer guard requires enforce L3 and a positive bounded response size")
	}
	return nil
}

func (s *semanticCache) answerGuardSnapshot() *SemanticAnswerGuardStats {
	if s == nil || !s.opts.AnswerGuard.Enabled {
		return nil
	}
	c := &s.answerGuard
	return &SemanticAnswerGuardStats{Checked: c.checked.Load(), MathVerified: c.proved.Load(), SchemaOnly: c.schema.Load(), AdmissionRejected: c.admissionRejected.Load(), ReplayRejected: c.replayRejected.Load()}
}

func (s *semanticCache) guardAnswer(q, e semanticEntry, admission bool) AnswerCacheDecision {
	if s == nil || !s.opts.AnswerGuard.Enabled {
		return AnswerCacheDecision{Allowed: true, Reason: "disabled"}
	}
	s.answerGuard.checked.Add(1)
	result := semanticCheckAnswer(q, e, s.opts.AnswerGuard)
	if result.MathVerified {
		s.answerGuard.proved.Add(1)
	}
	if result.Allowed && !result.MathVerified {
		s.answerGuard.schema.Add(1)
	}
	if !result.Allowed {
		if admission {
			s.answerGuard.admissionRejected.Add(1)
		} else {
			s.answerGuard.replayRejected.Add(1)
		}
	}
	return result
}

// AnswerGuardEnabled reports the immutable admission mode; nil is disabled.
func (o *Orchestrator) AnswerGuardEnabled() bool {
	return o != nil && o.semantic != nil && o.semantic.opts.AnswerGuard.Enabled
}

// ValidateCacheAnswer must precede Store/JoinHandle.Complete on an untrusted
// origin response. The HTTP caller still returns that original response.
func (o *Orchestrator) ValidateCacheAnswer(in SemanticInput, value []byte, contentType string) AnswerCacheDecision {
	if o == nil || o.semantic == nil || !o.semantic.opts.AnswerGuard.Enabled {
		return AnswerCacheDecision{Allowed: true, Reason: "disabled"}
	}
	q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	e := q
	e.Value, e.ContentType = value, contentType
	return o.semantic.guardAnswer(q, e, true)
}

func (o *Orchestrator) cachedAnswerAllowed(in SemanticInput, entry *Entry) bool {
	if o == nil || o.semantic == nil || !o.semantic.opts.AnswerGuard.Enabled {
		return true
	}
	if entry == nil {
		return false
	}
	q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	e := q
	e.Value, e.ContentType = entry.Value, entry.ContentType
	return o.semantic.guardAnswer(q, e, false).Allowed
}

func semanticCheckAnswer(q, e semanticEntry, opts SemanticAnswerGuardOptions) AnswerCacheDecision {
	if int64(len(e.Value)) > opts.MaxAnswerBytes {
		return AnswerCacheDecision{Reason: "answer_too_large"}
	}
	answer, complete := semanticReuseAnswerText(e)
	if !complete {
		return AnswerCacheDecision{Reason: "answer_envelope_unproved"}
	}
	result := AnswerCacheDecision{Allowed: true, Reason: "schema_only"}
	for i, task := range []semanticEntry{q, e} {
		if i == 1 && e.Question == q.Question {
			continue
		}
		if !semanticGuardOutputContract(task.Question, answer) {
			return AnswerCacheDecision{Reason: "answer_output_contract"}
		}
		if !task.taskContextFree || task.Session != "" || task.Evidence != "" {
			if semanticRectangleTaskDetected(task.Question) {
				return AnswerCacheDecision{Reason: "answer_context_unproved"}
			}
			continue
		}
		expected, known := semanticGuardRectangle(task.Question)
		if !known {
			continue
		}
		if expected == nil || !expected.matches(answer) {
			return AnswerCacheDecision{Reason: "answer_math_unproved"}
		}
		result.MathVerified, result.Reason = true, "rectangle_verified"
	}
	return result
}

type semanticRectangleAnswer struct {
	value       *big.Rat // physical millimetres, or square millimetres
	task, unit  string
	power       int
	integerOnly bool
}

// Only a final, explicit output directive constrains the envelope. Mentioning
// or discussing an integer-only directive is not itself such a directive.
var semanticAnswerIntegerOnlyRE = regexp.MustCompile(`(?:^|[，,。；;！？!?\n])\s*(?:请)?(?:只|仅)(?:需|须|要|能)?(?:输出|返回|回答|给出|答)(?:(?:一个|精确|准确|最终)(?:的)?)*整数(?:结果|答案)?(?:[，,]\s*(?:不要|无需|不需要)(?:解释|说明|其他内容|其它内容))?[。！!]?\s*$`)
var semanticAnswerIntegerRE = regexp.MustCompile(`^[+-]?[0-9]+$`)

func semanticGuardOutputContract(question, answer string) bool {
	if clause := semanticAnswerIntegerOnlyRE.FindStringIndex(question); clause != nil {
		// The legacy quoted-format parser does not understand this complete
		// integer directive. Remove only that clause, preserving any earlier
		// explicit constraint and rejecting contradictory output instructions.
		return semanticAnswerIntegerRE.MatchString(strings.TrimSpace(answer)) && semanticReuseAnswerContract(question[:clause[0]], answer)
	}
	return semanticReuseAnswerContract(question, answer)
}

var semanticRectangleAnswerRE = regexp.MustCompile(`(?i)^\s*(?:(?:该|这个)?(?:矩形|长方形)(?:的)?\s*)?(?:(面积|周长|对角线(?:长度)?的?平方)\s*(?:为|是|=|：|:)?\s*)?(` + semanticOutputNumber + `)\s*(` + semanticRectangleUnit + `)[。.]?\s*$`)

var semanticAnswerGrammarCache struct {
	once     sync.Once
	grammars []semanticASTGrammar
}

func semanticAnswerGrammars() []semanticASTGrammar {
	semanticAnswerGrammarCache.once.Do(func() {
		out := append([]semanticASTGrammar(nil), semanticASTAllGrammars()...)
		for i := range out {
			if out[i].Kind != "rectangle" {
				continue
			}
			out[i].Rules = append(append([]semanticASTRule(nil), out[i].Rules...), semanticASTRule{Name: "rectangle.answer-unit", Parse: func(p *semanticASTState) bool {
				if !p.Take("以", "用") {
					return false
				}
				if _, ok := p.Unit("output_unit", "area"); !ok {
					if _, ok = p.Unit("output_unit", "length"); !ok {
						return false
					}
				}
				return p.Take("为单位")
			}})
		}
		semanticAnswerGrammarCache.grammars = out
	})
	return semanticAnswerGrammarCache.grammars
}

func semanticGuardRectangle(question string) (*semanticRectangleAnswer, bool) {
	integerOnly := false
	if clause := semanticAnswerIntegerOnlyRE.FindStringIndex(question); clause != nil {
		// Output shape was checked separately. Consume only the recognized
		// final directive; all physical facts and unit constraints remain.
		integerOnly = true
		question = question[:clause[0]]
	}
	contract := semanticSplitTaskOutput(question)
	ast := semanticASTRun(contract.Body, semanticAnswerGrammars())
	if ast.HardReject {
		return nil, semanticRectangleTaskDetected(question)
	}
	var facts map[string]string
	unit := ""
	if !ast.HardReject && len(ast.Candidates) == 1 && ast.Candidates[0].Kind == "rectangle" {
		facts = ast.Candidates[0].Facts
		unit = semanticOutputUnit(facts["output_unit"])
	} else {
		view, proved := semanticClosedTaskProof(question)
		if proved && view.structured != nil && view.structured.kind == "rectangle" {
			facts = view.structured.facts
		} else if proved && view.structured == nil {
			var fields []string
			if json.Unmarshal([]byte(semanticTaskRelationValue(semanticSafetyQuestion(question))), &fields) == nil && len(fields) == 8 && fields[0] == "rectangle" {
				facts = map[string]string{"task": fields[1], "a": fields[2], "a_unit": fields[3], "b": fields[4], "b_unit": fields[5]}
				unit = fields[6]
				if fields[7] == "2" {
					unit += "2"
				}
			}
		}
	}
	if facts == nil {
		return nil, semanticRectangleTaskDetected(question)
	}
	a, aok := new(big.Rat).SetString(facts["a"])
	b, bok := new(big.Rat).SetString(facts["b"])
	au, bu := semanticLengthUnit(facts["a_unit"]), semanticLengthUnit(facts["b_unit"])
	if !aok || !bok || a.Sign() <= 0 || b.Sign() <= 0 || au == "" || bu == "" {
		return nil, true
	}
	a = semanticRectanglePhysicalLength(a.RatString(), au)
	b = semanticRectanglePhysicalLength(b.RatString(), bu)
	r := &semanticRectangleAnswer{task: facts["task"], unit: unit, power: 2, integerOnly: integerOnly}
	switch r.task {
	case "area":
		r.value = new(big.Rat).Mul(a, b)
	case "perimeter":
		r.value = new(big.Rat).Mul(new(big.Rat).Add(a, b), big.NewRat(2, 1))
		r.power = 1
	case "diagonal_squared":
		r.value = new(big.Rat).Add(new(big.Rat).Mul(a, a), new(big.Rat).Mul(b, b))
	default:
		return nil, true
	}
	return r, true
}

func (r *semanticRectangleAnswer) matches(answer string) bool {
	m := semanticRectangleAnswerRE.FindStringSubmatch(answer)
	if r.integerOnly {
		if r.unit == "" || !semanticAnswerIntegerRE.MatchString(strings.TrimSpace(answer)) {
			return false // Never infer a missing physical output unit.
		}
		m = []string{"", "", strings.TrimSpace(answer), r.unit}
	}
	if m == nil {
		return false
	}
	if m[1] != "" {
		label := map[string]string{"面积": "area", "周长": "perimeter", "对角线平方": "diagonal_squared", "对角线的平方": "diagonal_squared", "对角线长度平方": "diagonal_squared", "对角线长度的平方": "diagonal_squared"}[m[1]]
		if label != r.task {
			return false
		}
	}
	n, ok := new(big.Rat).SetString(m[2])
	if !ok {
		return false
	}
	unit := semanticOutputUnit(strings.ToLower(m[3]))
	power := 1
	if strings.HasSuffix(unit, "2") {
		power = 2
	}
	if unit == "" || power != r.power || r.unit != "" && unit != r.unit {
		return false
	}
	factor := semanticRectanglePhysicalLength("1", strings.TrimSuffix(unit, "2"))
	if power == 2 {
		factor.Mul(factor, factor)
	}
	return new(big.Rat).Mul(n, factor).Cmp(r.value) == 0
}
