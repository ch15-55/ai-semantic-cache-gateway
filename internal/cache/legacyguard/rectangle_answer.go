package legacyguard

import (
	"encoding/json"
	"math/big"
	"regexp"
	"strings"

	"maas-smart-gateway/internal/cache/taskast"
)

type RectangleAnswer struct {
	value       *big.Rat // physical millimetres, or square millimetres
	task, unit  string
	power       int
	integerOnly bool
}

// Only a final, explicit output directive constrains the envelope. Mentioning
// or discussing an integer-only directive is not itself such a directive.
var semanticAnswerIntegerOnlyRE = regexp.MustCompile(`(?:^|[，,。；;！？!?\n])\s*(?:请)?(?:只|仅)(?:需|须|要|能)?(?:输出|返回|回答|给出|答)(?:(?:一个|精确|准确|最终)(?:的)?)*整数(?:结果|答案)?(?:[，,]\s*(?:不要|无需|不需要)(?:解释|说明|其他内容|其它内容))?[。！!]?\s*$`)
var semanticAnswerIntegerRE = regexp.MustCompile(`^[+-]?[0-9]+$`)

func CheckGuardedOutput(question, answer string) bool {
	if clause := semanticAnswerIntegerOnlyRE.FindStringIndex(question); clause != nil {
		// The legacy quoted-format parser does not understand this complete
		// integer directive. Remove only that clause, preserving any earlier
		// explicit constraint and rejecting contradictory output instructions.
		return semanticAnswerIntegerRE.MatchString(strings.TrimSpace(answer)) && CheckOutput(question[:clause[0]], answer)
	}
	return CheckOutput(question, answer)
}

var semanticRectangleAnswerRE = regexp.MustCompile(`(?i)^\s*(?:(?:该|这个)?(?:矩形|长方形)(?:的)?\s*)?(?:(面积|周长|对角线(?:长度)?的?平方)\s*(?:为|是|=|：|:)?\s*)?(` + semanticOutputNumber + `)\s*(` + semanticRectangleUnit + `)[。.]?\s*$`)

func Rectangle(question string, normalize func(string) string, disableAST ...bool) (*RectangleAnswer, bool) {
	integerOnly := false
	if clause := semanticAnswerIntegerOnlyRE.FindStringIndex(question); clause != nil {
		// Output shape was checked separately. Consume only the recognized
		// final directive; all physical facts and unit constraints remain.
		integerOnly = true
		question = question[:clause[0]]
	}
	contract := SplitOutput(question)
	var ast taskast.Result
	if len(disableAST) == 0 || !disableAST[0] {
		ast = taskast.ParseAnswer(contract.Body)
		if ast.HardReject {
			return nil, DetectRectangle(question)
		}
	}
	var facts map[string]string
	unit := ""
	if !ast.HardReject && len(ast.Candidates) == 1 && ast.Candidates[0].Kind == "rectangle" {
		facts = ast.Candidates[0].Facts
		unit = semanticOutputUnit(facts["output_unit"])
	} else {
		safetyQuestion := normalize(question)
		view, proved := Project(safetyQuestion, disableAST...)
		if proved && view.Structured != nil && view.Structured.Kind == "rectangle" {
			facts = view.Structured.facts
		} else if proved && view.Structured == nil {
			var fields []string
			if json.Unmarshal([]byte(Relation(safetyQuestion, disableAST...)), &fields) == nil && len(fields) == 8 && fields[0] == "rectangle" {
				facts = map[string]string{"task": fields[1], "a": fields[2], "a_unit": fields[3], "b": fields[4], "b_unit": fields[5]}
				unit = fields[6]
				if fields[7] == "2" {
					unit += "2"
				}
			}
		}
	}
	if facts == nil {
		return nil, DetectRectangle(question)
	}
	return rectangleFromFacts(facts, unit, integerOnly), true
}

func rectangleFromFacts(facts map[string]string, unit string, integerOnly bool) *RectangleAnswer {
	a, aok := new(big.Rat).SetString(facts["a"])
	b, bok := new(big.Rat).SetString(facts["b"])
	au, bu := semanticLengthUnit(facts["a_unit"]), semanticLengthUnit(facts["b_unit"])
	if !aok || !bok || a.Sign() <= 0 || b.Sign() <= 0 || au == "" || bu == "" {
		return nil
	}
	a = semanticRectanglePhysicalLength(a.RatString(), au)
	b = semanticRectanglePhysicalLength(b.RatString(), bu)
	r := &RectangleAnswer{task: facts["task"], unit: unit, power: 2, integerOnly: integerOnly}
	switch r.task {
	case "area":
		r.value = new(big.Rat).Mul(a, b)
	case "perimeter":
		r.value = new(big.Rat).Mul(new(big.Rat).Add(a, b), big.NewRat(2, 1))
		r.power = 1
	case "diagonal_squared":
		r.value = new(big.Rat).Add(new(big.Rat).Mul(a, a), new(big.Rat).Mul(b, b))
	default:
		return nil
	}
	return r
}

func (r *RectangleAnswer) Matches(answer string) bool {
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
