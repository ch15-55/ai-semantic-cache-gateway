package taskast

import (
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// The compositional parser owns tokens in typed clauses. A successful prefix
// never licenses the remainder: only a complete, unambiguous program may be
// adapted to the existing task/output contract.
type semanticASTToken struct {
	Text, Kind, Value string
	Start, End        int
}

type semanticASTBinding struct {
	Role, Value string
	Start, End  int
}

type semanticASTNode struct {
	Kind       string
	Start, End int
	Bindings   []semanticASTBinding
}

type semanticASTState struct {
	Tokens         []semanticASTToken
	Pos            int
	Facts, Attrs   map[string]string
	Nodes          []semanticASTNode
	targets        map[string]bool
	entities       map[string]bool
	bindings       []semanticASTBinding
	typed          map[int]bool
	conflict       bool
	hardConflict   bool // A fully owned clause proves a contradiction independently of any remainder.
	choice         *semanticASTChoice
	attrsCanonical bool
}

type semanticASTChoice struct {
	plan, counts []int
	at           int
}

type semanticASTRule struct {
	Name  string
	Parse func(*semanticASTState) bool
}

type semanticASTGrammar struct {
	Kind     string
	Lexicon  []string
	Rules    []semanticASTRule
	Finish   func(*semanticASTState) bool
	compiled *semanticASTLexicon
}

type semanticASTLexicon struct {
	words, units   []string
	chineseNumbers map[rune]string
	lexicalNumbers map[string]bool
	wordRunes      map[rune]bool
	wordStarts     map[rune][]string
}

// Only immutable grammar/lexical data is shared. No request text, task facts,
// entity state, parse branch or proof result is retained across requests.
var semanticASTAllGrammars = sync.OnceValue(func() []semanticASTGrammar {
	grammars := append(semanticASTMathGrammars(), semanticASTLogicGrammars()...)
	for index := range grammars {
		grammars[index].compiled = semanticASTCompileLexicon(grammars[index].Lexicon)
	}
	return grammars
})

// Candidate contains a complete grammar's kind, bindings and facts.
type Candidate struct {
	Kind, Target string
	Facts        map[string]string
	Nodes        []semanticASTNode
}

// Result contains the complete interpretations and hard-reject status.
type Result struct {
	Candidates []Candidate
	HardReject bool
	Recognized bool
	Reason     string
}

func (p *semanticASTState) Clone() *semanticASTState {
	q := *p
	q.Facts = semanticASTCopy(p.Facts)
	q.Attrs = semanticASTCopy(p.Attrs)
	q.targets = make(map[string]bool, len(p.targets))
	for key, value := range p.targets {
		q.targets[key] = value
	}
	q.entities = make(map[string]bool, len(p.entities))
	for key, value := range p.entities {
		q.entities[key] = value
	}
	q.typed = make(map[int]bool, len(p.typed))
	for key, value := range p.typed {
		q.typed[key] = value
	}
	q.Nodes = append([]semanticASTNode(nil), p.Nodes...)
	q.bindings = append([]semanticASTBinding(nil), p.bindings...)
	return &q
}

func semanticASTCopy(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for key, value := range src {
		dst[key] = value
	}
	return dst
}

func (p *semanticASTState) Peek() string {
	if p.End() {
		return ""
	}
	return p.Tokens[p.Pos].Text
}

func (p *semanticASTState) End() bool { return p.Pos >= len(p.Tokens) }

// Take consumes a grammatical/operator lexeme, never a quantity or an unknown
// character. Alternate dictionary segmentation cannot change the grammar.
func (p *semanticASTState) Take(words ...string) bool {
	best := p.Pos
	for _, word := range words {
		if word == "" {
			continue
		}
		var text strings.Builder
		for end := p.Pos; end < len(p.Tokens); end++ {
			token := p.Tokens[end]
			if token.Kind == "number" || token.Kind == "unit" || token.Kind == "unknown" {
				break
			}
			text.WriteString(token.Text)
			got := text.String()
			if got == word && end+1 > best {
				best = end + 1
				break
			}
			if !strings.HasPrefix(word, got) {
				break
			}
		}
	}
	if best == p.Pos {
		return false
	}
	p.Pos = best
	return true
}

func (p *semanticASTState) Optional(words ...string) bool { return p.Take(words...) }

func (p *semanticASTState) Seq(words ...string) bool {
	start := p.Pos
	for _, word := range words {
		if !p.Take(word) {
			p.Pos = start
			return false
		}
	}
	return true
}

// Choose is replayed by the parser for every local alternative. A successful
// first production never hides another complete interpretation.
func (p *semanticASTState) Choose(alternatives ...func(*semanticASTState) bool) bool {
	if len(alternatives) == 0 || p.choice == nil {
		return false
	}
	trace := p.choice
	index := 0
	if trace.at < len(trace.plan) {
		index = trace.plan[trace.at]
	}
	trace.at++
	trace.counts = append(trace.counts, len(alternatives))
	if index < 0 || index >= len(alternatives) {
		return false
	}
	q := p.Clone()
	if !alternatives[index](q) {
		return false
	}
	*p = *q
	return true
}

func (p *semanticASTState) Fact(key, value string) bool {
	value = CanonicalFact(key, value)
	if value == "" || key == "" {
		p.conflict = true
		return true
	}
	if old, exists := p.Facts[key]; exists && old != value {
		p.conflict = true
	}
	p.Facts[key] = value
	return true
}

func (p *semanticASTState) Attr(key, value string) bool {
	p.attrsCanonical = false
	if key == "" || value == "" {
		p.conflict = true
		return true
	}
	if old, exists := p.Attrs[key]; exists && old != value {
		p.conflict = true
	}
	p.Attrs[key] = value
	return true
}

// CanonicalAttrs is the explicit AST-to-legacy-schema boundary. Every remaining
// proof attribute must have a checked canonical value; unknown operations may
// not disappear merely because their numeric facts fit the legacy map.
func (p *semanticASTState) CanonicalAttrs(expected map[string]string) bool {
	for key, value := range p.Attrs {
		if want, exists := expected[key]; !exists || want != value {
			return false
		}
	}
	p.attrsCanonical = true
	return true
}

func (p *semanticASTState) bind(role, value string, start, end int) {
	p.bindings = append(p.bindings, semanticASTBinding{role, value, start, end})
	if strings.HasPrefix(role, "_") {
		p.Attr(role, value)
	} else {
		p.Fact(role, value)
	}
}

func (p *semanticASTState) Number(role string) (string, bool) {
	if p.End() || p.Tokens[p.Pos].Kind != "number" {
		return "", false
	}
	index := p.Pos
	token := p.Tokens[index]
	value := token.Value
	if value == "" {
		value = CanonicalNumber(token.Text)
	}
	if value == "" {
		return "", false
	}
	p.Pos++
	p.typed[index] = true
	p.bind(role, value, token.Start, token.End)
	return value, true
}

func (p *semanticASTState) Unit(role, dimension string) (string, bool) {
	if p.End() || p.Tokens[p.Pos].Kind != "unit" {
		return "", false
	}
	index := p.Pos
	token := p.Tokens[index]
	value := ""
	switch dimension {
	case "length":
		value = LengthUnit(token.Text)
	case "volume":
		value = VolumeUnit(token.Text)
	case "mass":
		if token.Text == "千克" || token.Text == "公斤" || token.Text == "kg" {
			value = "kg"
		}
	case "currency":
		if token.Text == "元" || token.Text == "人民币" {
			value = "cny"
		}
	case "duration":
		if token.Text == "分钟" || token.Text == "分" {
			value = "min"
		}
		if token.Text == "小时" {
			value = "h"
		}
	case "count":
		if token.Text == "件" {
			value = "item"
		}
	case "area":
		for raw, canonical := range map[string]string{"平方毫米": "mm2", "平方厘米": "cm2", "平方米": "m2", "平方千米": "km2"} {
			if token.Text == raw {
				value = canonical
			}
		}
	case "turn":
		if token.Text == "圈" {
			value = "turn"
		}
	case "part":
		if token.Text == "份" {
			value = "part"
		}
	}
	if value == "" {
		return "", false
	}
	p.Pos++
	p.typed[index] = true
	p.bind(role, value, token.Start, token.End)
	return value, true
}

func (p *semanticASTState) List(role string) (string, bool) {
	q := p.Clone()
	if !q.Take("[", "【") {
		return "", false
	}
	var values []string
	for len(values) < 64 {
		value, ok := q.Number("_list_value_" + role)
		if !ok {
			return "", false
		}
		// List elements are allowed to differ; this is one collection, not
		// repeated assertions of the same scalar role.
		delete(q.Attrs, "_list_value_"+role)
		values = append(values, value)
		if q.Take("]", "】") {
			break
		}
		if !q.Take(",", "，", "、") {
			return "", false
		}
	}
	if len(values) == 0 || q.Pos == 0 || (q.Tokens[q.Pos-1].Text != "]" && q.Tokens[q.Pos-1].Text != "】") {
		return "", false
	}
	value, _, ok := CanonicalMembers("[" + strings.Join(values, ",") + "]")
	if !ok {
		return "", false
	}
	if strings.HasPrefix(role, "_") {
		q.Attr(role, value)
	} else {
		q.Fact(role, value)
	}
	*p = *q
	return value, true
}

func (p *semanticASTState) Request(target string) bool {
	if target == "" {
		p.conflict = true
		return true
	}
	p.targets[target] = true
	if len(p.targets) != 1 {
		p.conflict = true
	}
	return true
}

func (p *semanticASTState) Entity(kind, mode string) bool {
	if kind == "" {
		return false
	}
	switch mode {
	case "declare":
		if p.entities[kind] {
			p.conflict = true
		}
		p.entities[kind] = true
	case "refer":
		return p.entities[kind]
	case "mention":
		p.entities[kind] = true
	default:
		return false
	}
	return true
}

func (p *semanticASTState) Ref(kind string) bool { return p.Entity(kind, "refer") }

func semanticASTTokens(body string, lexicon []string) ([]semanticASTToken, bool) {
	return semanticASTTokensCompiled(body, semanticASTCompileLexicon(lexicon))
}

func semanticASTCompileLexicon(lexicon []string) *semanticASTLexicon {
	words := append([]string(nil), lexicon...)
	sort.SliceStable(words, func(i, j int) bool { return len(words[i]) > len(words[j]) })
	units := []string{"平方毫米", "平方厘米", "平方千米", "平方米", "人民币", "毫米", "厘米", "千米", "毫升", "千克", "公斤", "分钟", "小时", "米", "升", "元", "分", "件", "圈", "份", "kg", "cm", "mm", "km", "ml", "m", "l"}
	chineseNumbers := map[rune]string{'零': "0", '〇': "0", '一': "1", '二': "2", '两': "2", '三': "3", '四': "4", '五': "5", '六': "6", '七': "7", '八': "8", '九': "9", '十': "10"}
	lexicalNumbers := map[string]bool{"一律": true, "一旦": true, "一致": true, "同一": true, "一共": true, "两端": true, "两个端点": true}
	wordRunes := map[rune]bool{}
	wordStarts := map[rune][]string{}
	for _, word := range words {
		if word != "" {
			first, _ := utf8.DecodeRuneInString(word)
			wordStarts[first] = append(wordStarts[first], word)
		}
		for _, char := range word {
			if unicode.IsLetter(char) {
				wordRunes[char] = true
			}
		}
	}
	return &semanticASTLexicon{words, units, chineseNumbers, lexicalNumbers, wordRunes, wordStarts}
}

func semanticASTTokensCompiled(body string, compiled *semanticASTLexicon) ([]semanticASTToken, bool) {
	if len(body) > 16384 {
		return nil, false
	}
	units := compiled.units
	chineseNumbers, lexicalNumbers, wordRunes := compiled.chineseNumbers, compiled.lexicalNumbers, compiled.wordRunes
	var out []semanticASTToken
	for pos := 0; pos < len(body); {
		if len(out) >= 2048 {
			return nil, false
		}
		r, size := utf8.DecodeRuneInString(body[pos:])
		if r == utf8.RuneError && size == 1 {
			return nil, false
		}
		if unicode.IsSpace(r) {
			pos += size
			continue
		}
		start := pos
		kind, value, text := "unknown", "", ""
		if r >= '0' && r <= '9' || r == '-' && pos+1 < len(body) && body[pos+1] >= '0' && body[pos+1] <= '9' {
			pos += size
			for pos < len(body) && body[pos] >= '0' && body[pos] <= '9' {
				pos++
			}
			if pos+1 < len(body) && body[pos] == '.' && body[pos+1] >= '0' && body[pos+1] <= '9' {
				pos++
				for pos < len(body) && body[pos] >= '0' && body[pos] <= '9' {
					pos++
				}
			}
			text, kind = body[start:pos], "number"
			if len(text) > 64 {
				return nil, false
			}
			value = CanonicalNumber(text)
		} else {
			// A genuine lexical word such as 分别 wins over the unit prefix 分.
			// Exact units always remain typed. Dictionary entries cannot absorb a
			// unit-containing phrase (the sole morpheme exception is 分).
			for _, word := range compiled.wordStarts[r] {
				if word == "" || !strings.HasPrefix(body[pos:], word) {
					continue
				}
				safe := true
				for _, unit := range units {
					morpheme := unit == "分" && word != unit || unit == "件" && (word == "条件" || word == "事件") || unit == "元" && word == "元素" || unit == "升" && word == "升高"
					if strings.Contains(word, unit) && !morpheme {
						safe = false
						break
					}
				}
				for _, char := range word {
					if char >= '0' && char <= '9' {
						safe = false
						break
					}
					if chineseNumbers[char] != "" && !lexicalNumbers[word] {
						safe = false
						break
					}
				}
				if safe {
					text, kind = word, "word"
					break
				}
			}
			for _, unit := range units {
				if strings.HasPrefix(body[pos:], unit) && len(unit) >= len(text) {
					text, kind = unit, "unit"
					break
				}
			}
			if text == "" {
				text = body[pos : pos+size]
				if number := chineseNumbers[r]; number != "" {
					kind, value = "number", number
				} else if strings.ContainsRune("，,。；;：:、？！?!“”\"（）()[]【】<>≤≥=+-/×", r) {
					kind = "punct"
				} else if wordRunes[r] {
					kind = "word"
				}
			}
			pos += len(text)
		}
		if kind == "word" && !lexicalNumbers[text] {
			// A lexeme can be composed at its grammatical positions without a
			// longest-match dictionary accidentally hiding a shorter root. This
			// grants no free residual vocabulary: Take still names every root.
			for offset, char := range text {
				fragment := string(char)
				out = append(out, semanticASTToken{fragment, kind, "", start + offset, start + offset + len(fragment)})
			}
		} else {
			out = append(out, semanticASTToken{text, kind, value, start, pos})
		}
	}
	return out, true
}

func semanticASTSeparator(text string) bool {
	return strings.Contains("，,。；;：:、？！?!", text) && text != ""
}

func semanticASTStateKey(p *semanticASTState) string {
	value, _ := json.Marshal(struct {
		Pos               int
		Facts, Attrs      map[string]string
		Targets, Entities map[string]bool
		Conflict          bool
		HardConflict      bool
	}{p.Pos, p.Facts, p.Attrs, p.targets, p.entities, p.conflict, p.hardConflict})
	return string(value)
}

func semanticASTRun(body string, grammars []semanticASTGrammar) Result {
	result := Result{}
	identities := map[string]bool{}
	work := 0
	for _, grammar := range grammars {
		compiled := grammar.compiled
		if compiled == nil {
			compiled = semanticASTCompileLexicon(grammar.Lexicon)
		}
		tokens, ok := semanticASTTokensCompiled(body, compiled)
		if !ok {
			result.HardReject, result.Reason = true, "limits"
			return result
		}
		initial := &semanticASTState{Tokens: tokens, Facts: map[string]string{}, Attrs: map[string]string{}, targets: map[string]bool{}, entities: map[string]bool{}, typed: map[int]bool{}}
		queue := []*semanticASTState{initial}
		seen := map[string]bool{}
		for len(queue) != 0 {
			p := queue[len(queue)-1]
			queue = queue[:len(queue)-1]
			for !p.End() && semanticASTSeparator(p.Peek()) {
				p.Pos++
			}
			key := semanticASTStateKey(p)
			if seen[key] {
				continue
			}
			seen[key] = true
			if len(seen) > 512 || len(p.Nodes) > 128 {
				result.HardReject, result.Reason = true, "limits"
				return result
			}
			if p.End() {
				result.Recognized = true
				if p.conflict || grammar.Finish == nil || !grammar.Finish(p) || p.conflict || len(p.targets) != 1 || len(p.Attrs) != 0 && !p.attrsCanonical {
					result.HardReject, result.Reason = true, "conflict_or_incomplete_roles"
					continue
				}
				target := ""
				for target = range p.targets {
				}
				candidate := Candidate{grammar.Kind, target, semanticASTCopy(p.Facts), p.Nodes}
				raw, _ := json.Marshal(struct {
					Kind, Target string
					Facts        map[string]string
				}{candidate.Kind, candidate.Target, candidate.Facts})
				if !identities[string(raw)] {
					identities[string(raw)] = true
					result.Candidates = append(result.Candidates, candidate)
				}
				continue
			}
			for _, rule := range grammar.Rules {
				plans := [][]int{nil}
				seenPlans := map[string]bool{}
				for len(plans) != 0 {
					plan := plans[len(plans)-1]
					plans = plans[:len(plans)-1]
					for len(plan) != 0 && plan[len(plan)-1] == 0 {
						plan = plan[:len(plan)-1]
					}
					if len(plan) == 0 {
						plan = nil
					}
					encoded, _ := json.Marshal(plan)
					if seenPlans[string(encoded)] {
						continue
					}
					seenPlans[string(encoded)] = true
					if len(seenPlans) > 64 {
						result.HardReject, result.Reason = true, "limits"
						return result
					}
					work++
					if work > 8192 {
						result.HardReject, result.Reason = true, "limits"
						return result
					}
					q := p.Clone()
					trace := &semanticASTChoice{plan: plan}
					q.choice = trace
					start, bindingStart := q.Pos, len(q.bindings)
					parsed := rule.Parse != nil && rule.Parse(q)
					prefix := make([]int, 0, len(trace.counts))
					for index, count := range trace.counts {
						chosen := 0
						if index < len(plan) {
							chosen = plan[index]
						}
						for alternate := 0; alternate < count; alternate++ {
							if alternate != chosen {
								plans = append(plans, append(append([]int(nil), prefix...), alternate))
							}
						}
						prefix = append(prefix, chosen)
					}
					q.choice = nil
					if !parsed || q.Pos <= start || q.Pos > len(tokens) {
						continue
					}
					owned := true
					for i := start; i < q.Pos; i++ {
						if tokens[i].Kind == "unknown" || ((tokens[i].Kind == "number" || tokens[i].Kind == "unit") && !q.typed[i]) {
							owned = false
							break
						}
					}
					if !owned {
						continue
					}
					if q.hardConflict {
						result.HardReject, result.Reason = true, "proven_contradiction"
						return result
					}
					q.Nodes = append(q.Nodes, semanticASTNode{rule.Name, tokens[start].Start, tokens[q.Pos-1].End, append([]semanticASTBinding(nil), q.bindings[bindingStart:]...)})
					queue = append(queue, q)
				}
			}
		}
	}
	if len(result.Candidates) > 1 {
		result.HardReject, result.Reason = true, "ambiguous_ast"
	}
	return result
}
