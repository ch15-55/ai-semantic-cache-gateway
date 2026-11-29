// 模块边界声明
// 职责 有界流式 PII 匹配、替换及脱敏策略版本。
// 接口文档 docs/interfaces/api.md

package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp/syntax"
	"strings"
	"unicode/utf8"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/metrics"
)

type piiRule struct {
	name, pattern, replacement string
	stopOnMatch                bool
}

const piiZeroWidth = "\u200b\u200c\u200d\u2060\ufeff"

func piiTransparent(r rune) bool {
	return r >= '\u200b' && strings.ContainsRune(piiZeroWidth, r)
}

var piiBuiltins = []piiRule{
	{name: "private_key", pattern: `(?is)-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----.*?-----END (?:[A-Z0-9]+ )*PRIVATE KEY-----`, stopOnMatch: true},
	{name: "api_key", pattern: `(?i)sk-[A-Z0-9_-]{4,}`},
	{name: "bearer_token", pattern: `(?i)Bearer[ \t]+[A-Z0-9._~+/=-]{8,}`},
	{name: "email", pattern: `[A-Za-z0-9_+%.-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}`},
	{name: "id_card", pattern: `[0-9]{17}[0-9Xx]`},
	{name: "bank_card", pattern: `[0-9]{16,19}`},
	{name: "phone", pattern: `1[3-9][0-9]{9}`},
}

type piiInstruction struct {
	syntax.Inst
	rule int
}

type piiRedactor struct {
	mode, revision string
	limit          int
	rules          []piiRule
	starts         []uint32
	inst           []piiInstruction
	metrics        *metrics.Metrics
}

func newPIIRedactor(cfg config.PIIRedactionConfig, m *metrics.Metrics) *piiRedactor {
	if !cfg.Enabled {
		return nil
	}
	cfg.Mode, cfg.LookbackRunes = cfg.EffectiveMode(), cfg.EffectiveLookback()
	raw, _ := json.Marshal(cfg)
	sum := sha256.Sum256(append([]byte("pii-v3\x00"), raw...))
	p := &piiRedactor{mode: cfg.Mode, limit: cfg.LookbackRunes, revision: hex.EncodeToString(sum[:]), metrics: m}
	p.rules = append(p.rules, piiBuiltins...)
	for _, rule := range cfg.CustomPatterns {
		p.rules = append(p.rules, piiRule{name: rule.Name, pattern: rule.Pattern, replacement: rule.Replacement})
	}
	for i, rule := range p.rules {
		// Config.Validate checks custom programs before a snapshot is published.
		re, err := syntax.Parse(rule.pattern, syntax.Perl)
		if err != nil {
			panic(err)
		}
		prog, err := syntax.Compile(re.Simplify())
		if err != nil {
			panic(err)
		}
		offset := uint32(len(p.inst))
		p.starts = append(p.starts, offset+uint32(prog.Start))
		for _, inst := range prog.Inst {
			inst.Out += offset
			if inst.Op == syntax.InstAlt || inst.Op == syntax.InstAltMatch {
				inst.Arg += offset
			}
			p.inst = append(p.inst, piiInstruction{Inst: inst, rule: i})
		}
	}
	return p
}

func (p *piiRedactor) replacement(rule int, text string, overflow bool) string {
	name := "window_overflow"
	if rule >= 0 {
		name = p.rules[rule].name
	}
	if p.metrics != nil {
		p.metrics.Governance.PIIRedactions.WithLabelValues(name, p.mode).Inc()
	}
	if p.mode == "block" || rule < 0 {
		return "[REDACTED:" + name + "]"
	}
	switch name {
	case "api_key":
		return "sk-****REDACTED"
	case "bearer_token":
		return "Bearer ****REDACTED"
	case "private_key":
		return "[REDACTED:private_key]"
	}
	if overflow {
		return "[REDACTED:" + name + "]"
	}
	if strings.ContainsAny(text, piiZeroWidth) {
		text = strings.Map(func(r rune) rune {
			if piiTransparent(r) {
				return -1
			}
			return r
		}, text)
	}
	switch name {
	case "phone":
		return text[:3] + "****" + text[len(text)-4:]
	case "id_card", "bank_card":
		return text[:4] + strings.Repeat("*", len(text)-8) + text[len(text)-4:]
	case "email":
		at := strings.IndexByte(text, '@')
		return text[:1] + "***" + text[at:]
	default:
		if replacement := p.rules[rule].replacement; replacement != "" {
			return replacement
		}
		return "[REDACTED:" + name + "]"
	}
}

// piiWindow holds only the undecided suffix of one logical output track.
// Once an ambiguous span outgrows the window, mask it and retain only
// automaton states until that span ends.
type piiWindow struct {
	redactor *piiRedactor
	prev     rune
	tail     string
	discard  []uint32
	states   [2][]uint32
	seen     []uint32
	epoch    uint32
}

func (p *piiRedactor) window() *piiWindow {
	return &piiWindow{redactor: p, prev: -1, seen: make([]uint32, len(p.inst))}
}

func (p *piiRedactor) redact(text string) string { return p.window().push(text, true) }

func (w *piiWindow) push(fragment string, final bool) string {
	text := w.tail + fragment
	w.tail = ""
	var out strings.Builder
	for len(text) > 0 {
		if len(w.discard) > 0 {
			next, size := utf8.DecodeRuneInString(text)
			states, matched := w.advance(w.discard, 0, w.prev, next, piiTransparent(next))
			w.discard = append(w.discard[:0], states...)
			if len(states) != 0 && !w.stopOnMatch(matched) {
				w.prev, text = next, text[size:]
			} else {
				w.discard = w.discard[:0]
			}
			continue
		}
		used, rule, wait, overflow := w.span(text, final)
		switch {
		case wait:
			w.tail = strings.Clone(text)
			return out.String()
		case overflow:
			out.WriteString(w.redactor.replacement(rule, "", true))
		case rule >= 0:
			out.WriteString(w.redactor.replacement(rule, text[:used], false))
		default:
			out.WriteString(text[:used])
		}
		w.prev, _ = utf8.DecodeLastRuneInString(text[:used])
		text = text[used:]
	}
	if final {
		w.discard = nil
	}
	return out.String()
}

func (w *piiWindow) span(text string, final bool) (used, rule int, wait, overflow bool) {
	states := w.redactor.starts
	p, offset, best, rule := w.prev, 0, 0, -1
	for step := 0; ; step++ {
		next, size := rune(-1), 0
		if offset < len(text) {
			next, size = utf8.DecodeRuneInString(text[offset:])
		} else if !final {
			return 0, -1, true, false
		}
		advanced, match := w.advance(states, step%2, p, next, offset > 0 && piiTransparent(next))
		if match >= 0 && offset > 0 {
			best, rule = offset, match
		}
		if len(advanced) == 0 || w.stopOnMatch(match) {
			break
		}
		if step == w.redactor.limit {
			if rule < 0 {
				// Prefer an identified key rule over a generic partial word.
				for _, pc := range advanced {
					candidate := w.redactor.inst[pc].rule
					if w.redactor.rules[candidate].stopOnMatch {
						rule = candidate
						break
					}
				}
			}
			w.discard = append(w.discard[:0], advanced...)
			return offset + size, rule, false, true
		}
		states, p, offset = advanced, next, offset+size
	}
	if best > 0 {
		return best, rule, false, false
	}
	_, size := utf8.DecodeRuneInString(text)
	return size, -1, false, false
}

func (w *piiWindow) stopOnMatch(rule int) bool {
	return rule >= 0 && w.redactor.rules[rule].stopOnMatch
}

// advance implements a single RE2 program step with actual rune context.
// Only the active states for the earliest undecided start are needed.
func (w *piiWindow) advance(states []uint32, scratch int, before, next rune, skipBuiltins bool) ([]uint32, int) {
	w.epoch++
	if w.epoch == 0 {
		clear(w.seen)
		w.epoch = 1
	}
	matched := -1
	out := w.states[scratch][:0]
	context := syntax.EmptyOpContext(before, next)
	for _, pc := range states {
		// Built-in detectors see through format characters inside an
		// undecided span. Custom patterns still see the actual text.
		if skipBuiltins && w.redactor.inst[pc].rule < len(piiBuiltins) {
			if w.seen[pc] != w.epoch {
				w.seen[pc] = w.epoch
				out = append(out, pc)
			}
			continue
		}
		w.follow(pc, next, context, &out, &matched)
	}
	w.states[scratch] = out
	return out, matched
}

func (w *piiWindow) follow(pc uint32, next rune, context syntax.EmptyOp, out *[]uint32, matched *int) {
	if w.seen[pc] == w.epoch {
		return
	}
	w.seen[pc] = w.epoch
	i := &w.redactor.inst[pc]
	switch i.Op {
	case syntax.InstAlt, syntax.InstAltMatch:
		w.follow(i.Out, next, context, out, matched)
		w.follow(i.Arg, next, context, out, matched)
	case syntax.InstCapture, syntax.InstNop:
		w.follow(i.Out, next, context, out, matched)
	case syntax.InstEmptyWidth:
		if context&syntax.EmptyOp(i.Arg) == syntax.EmptyOp(i.Arg) {
			w.follow(i.Out, next, context, out, matched)
		}
	case syntax.InstMatch:
		if *matched < 0 || i.rule < *matched {
			*matched = i.rule
		}
	case syntax.InstRune, syntax.InstRune1, syntax.InstRuneAny, syntax.InstRuneAnyNotNL:
		if next >= 0 && i.MatchRune(next) {
			*out = append(*out, i.Out)
		}
	}
}
