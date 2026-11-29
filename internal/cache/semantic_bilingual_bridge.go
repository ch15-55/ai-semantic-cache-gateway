// 模块边界声明
// 职责 中英混排的稀疏检索词元和融合权重，不生成答案等价证明。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"unicode"

	"maas-smart-gateway/internal/cache/bilingual"
)

// SemanticRetrievalOptions only affect candidate retrieval. Reuse still
// requires the same evidence, slot and equivalence checks.
type SemanticRetrievalOptions struct {
	Lexicon      *bilingual.Lexicon
	Multilingual bool
}

func (o SemanticOptions) retrieval() SemanticRetrievalOptions {
	if o.Retrieval == nil {
		return SemanticRetrievalOptions{Lexicon: bilingual.Default()}
	}
	return *o.Retrieval
}

func semanticSparseText(question string) []rune {
	text := make([]rune, 0, min(len(question), semanticSparseTextLimit))
	for _, r := range question {
		if len(text) == semanticSparseTextLimit {
			break
		}
		if r >= 0xff01 && r <= 0xff5e {
			r -= 0xfee0
		}
		text = append(text, unicode.ToLower(r))
	}
	return text
}

func bilingualLexicalSimilarity(base float64, q, d bilingual.Signature) float64 {
	switch q.Shared(d) {
	case 0:
		return base
	case 1:
		return max(base, .30)
	default:
		return max(base, .60)
	}
}

func (o SemanticRetrievalOptions) sparseWeight(q, d bilingual.Signature) float64 {
	if o.Multilingual && q.AcrossScripts(d) {
		return .5
	}
	if q.Shared(d) >= 2 {
		return 1.18
	}
	return 1
}
