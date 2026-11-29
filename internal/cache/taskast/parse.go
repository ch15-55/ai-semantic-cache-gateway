// 模块边界声明
// 职责 组合符号解析和可选答案单位语法，不承担缓存决策。
// 接口文档 docs/interfaces/taskast.md

package taskast

import "sync"

// Parse returns complete task candidates or a hard contradiction for a body.
func Parse(body string) Result {
	return semanticASTRun(body, semanticASTAllGrammars())
}

// ParseAnswer accepts the additional rectangle answer-unit production.
func ParseAnswer(body string) Result {
	return semanticASTRun(body, semanticAnswerGrammars())
}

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
