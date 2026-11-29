// 模块边界声明
// 职责 Redis Stack 独立词法检索和双路候选 RRF 融合。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"math"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/redis/go-redis/v9"

	"maas-smart-gateway/internal/cache/bilingual"
)

const (
	redisSemanticLexicalField   = "lexical_v1"
	semanticSparseTermLimit     = 96
	semanticSparseTextLimit     = 384
	semanticRRFOffset           = 60
	semanticSparseDenseFraction = .90
	semanticSparseRerankFloor   = .95
)

func semanticRedisSparseLimit(opts SemanticOptions) int {
	if opts.VectorStore.Driver == "redis_stack" && opts.Reranker.Equivalence {
		return opts.SparseCandidates
	}
	return 0
}

// Encode each term as a single index word. No user text enters the query syntax.
// Entity and complete ASCII terms precede the smaller grams in the feature cap.
func semanticSparseTerms(entry semanticEntry, lexicon *bilingual.Lexicon) []string {
	terms := make([]string, 0, semanticSparseTermLimit)
	seen := make(map[string]bool)
	add := func(kind, raw string) {
		if raw == "" || len(terms) >= semanticSparseTermLimit {
			return
		}
		if len(raw) > 64 {
			return
		}
		term := kind + hex.EncodeToString([]byte(raw))
		if !seen[term] {
			seen[term] = true
			terms = append(terms, term)
		}
	}
	for _, slot := range []semanticSlotKind{slotEntity, slotModel, slotProduct, slotVersion, slotEndpoint} {
		for _, value := range strings.SplitN(entry.Slots[string(slot)], "|", 9) {
			if value != "" {
				add("e", string(slot)+"="+strings.ToLower(value))
			}
		}
	}

	text := semanticSparseText(entry.Question)
	var grams []string
	for i := 0; i < len(text); {
		r := text[i]
		if sparseASCIIWord(r) {
			start := i
			for i++; i < len(text) && sparseASCIIWord(text[i]); i++ {
			}
			word := string(text[start:i])
			if len(word) > 1 || r >= '0' && r <= '9' {
				add("w", word)
			}
			if len(word) >= 4 {
				for j := 0; j+3 <= len(word); j++ {
					grams = append(grams, word[j:j+3])
				}
			}
			// Preserve punctuation inside identifiers like A-107 and 4.2.
			if i+1 < len(text) && (text[i] == '-' || text[i] == '.' || text[i] == '_') && sparseASCIIWord(text[i+1]) {
				end := i + 2
				for end < len(text) && (sparseASCIIWord(text[end]) ||
					(end+1 < len(text) && (text[end] == '-' || text[end] == '.' || text[end] == '_') && sparseASCIIWord(text[end+1]))) {
					end++
				}
				add("i", string(text[start:end]))
			}
			continue
		}
		if i+1 < len(text) && unicode.Is(unicode.Han, r) && unicode.Is(unicode.Han, text[i+1]) {
			grams = append(grams, string(text[i:i+2]))
		}
		i++
	}
	if lexicon != nil {
		lexicon.Terms(lexicon.Signature(text), func(id string) { add("x", id) })
	}
	for _, gram := range grams {
		add("g", gram)
	}
	return terms
}

func sparseASCIIWord(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= '0' && r <= '9'
}

func (s *redisSemanticStore) searchSparse(ctx context.Context, fence string, q semanticEntry, vector []float64) ([]semanticEntry, error) {
	terms := semanticSparseTerms(q, s.lexicon)
	if len(terms) == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	deadline, _ := ctx.Deadline()
	// The caller supplies the exact tag, length and optional Stage-1 ID
	// filters used by HNSW. TEXT scores rank hits by lexical relevance.
	filter := fence + " @" + redisSemanticLexicalField + ":(" + strings.Join(terms, "|") + ")"
	finish := semanticObserveRPC(ctx)
	defer finish()
	semanticRecordRPC(ctx, semanticRPCSearch)
	reply, err := s.client.Do(ctx, "FT.SEARCH", s.index, filter, "RETURN", 2, "payload", "vector",
		"LIMIT", 0, s.sparseLimit, "TIMEOUT", max(1, time.Until(deadline).Milliseconds()), "DIALECT", 2).Slice()
	if redis.HasErrorPrefix(err, "Timeout limit was reached") {
		return nil, context.DeadlineExceeded
	}
	if err != nil {
		return nil, err
	}
	return s.decodeSparse(reply, vector), nil
}

func (s *redisSemanticStore) decodeSparse(reply []any, vector []float64) []semanticEntry {
	var entries []semanticEntry
	for i := 1; i+1 < len(reply); i += 2 {
		key, _ := reply[i].(string)
		fields, _ := reply[i+1].([]any)
		var payload, blob string
		for j := 0; j+1 < len(fields); j += 2 {
			switch fields[j] {
			case "payload":
				payload, _ = fields[j+1].(string)
			case "vector":
				blob, _ = fields[j+1].(string)
			}
		}
		entry, ok := s.decode(key, payload)
		if !ok || len(vector) == 0 || len(blob) != 4*len(vector) {
			continue
		}
		stored := make([]float64, len(vector))
		for j := range stored {
			stored[j] = float64(math.Float32frombits(binary.LittleEndian.Uint32([]byte(blob[4*j : 4*j+4]))))
		}
		entry.DenseScore = cosine(vector, stored)
		if !math.IsNaN(entry.DenseScore) && !math.IsInf(entry.DenseScore, 0) {
			entries = append(entries, entry)
		}
	}
	return entries
}

func semanticIndependentRRF(dense, sparse []semanticEntry, question string, retrieval SemanticRetrievalOptions) []semanticEntry {
	query := retrieval.Lexicon.Signature(semanticSparseText(question))
	type ranked struct {
		entry semanticEntry
		score float64
	}
	pool := make(map[string]ranked, len(dense)+len(sparse))
	for source, list := range [][]semanticEntry{dense, sparse} {
		seen := make(map[string]bool, len(list))
		for i, entry := range list {
			if seen[entry.ID] {
				continue
			}
			seen[entry.ID] = true
			item, found := pool[entry.ID]
			if !found {
				item.entry = entry
			}
			weight := 1.0
			if source == 1 && (retrieval.Lexicon != nil || retrieval.Multilingual) {
				weight = retrieval.sparseWeight(query, retrieval.Lexicon.Signature(semanticSparseText(entry.Question)))
			}
			item.score += weight / float64(semanticRRFOffset+i+1)
			pool[entry.ID] = item
		}
	}
	rows := make([]ranked, 0, len(pool))
	for _, row := range pool {
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].score == rows[j].score {
			return rows[i].entry.ID < rows[j].entry.ID
		}
		return rows[i].score > rows[j].score
	})
	out := make([]semanticEntry, len(rows))
	for i, row := range rows {
		out[i] = row.entry
	}
	return out
}

// A low cosine only gets a model vote when both questions bind the same
// concrete identifiers or measurements. Lexical scores never authorize reuse.
func semanticSparseAnchorsMatch(a, b map[string]string) bool {
	for _, kind := range []semanticSlotKind{slotEndpoint, slotModel, slotVersion, slotDuration,
		slotCacheLayer, slotQuantity, slotUnit, slotAmount, slotPercent, slotDate, slotClock} {
		if a[string(kind)] != b[string(kind)] {
			return false
		}
	}
	return a[string(slotEndpoint)] != "" || strings.ContainsAny(a[string(slotModel)], "0123456789") ||
		(a[string(slotDuration)] != "" && a[string(slotCacheLayer)] != "") ||
		(a[string(slotQuantity)] != "" && a[string(slotUnit)] != "")
}

func redisHybridCandidates(q semanticEntry, vector []float64, items, sparse []semanticEntry, opts SemanticOptions) ([]semanticCandidate, [semanticReasonCount]int) {
	q.guardedIntegerProof = opts.AnswerGuard.Enabled
	q.disableTaskAST = opts.DisableTaskAST
	q.Slots = semanticEntryQuestionFactSlots(q)
	lexical := make(map[string]struct{}, len(sparse))
	for _, entry := range sparse {
		lexical[entry.ID] = struct{}{}
	}
	var tally [semanticReasonCount]int
	out := make([]semanticCandidate, 0, min(opts.FusedCandidates, len(items)))
	remaining := opts.FusedCandidates
	for _, entry := range items {
		if remaining == 0 {
			break
		}
		dense := semanticDenseScore(vector, entry)
		entry.guardedIntegerProof = opts.AnswerGuard.Enabled
		entry.disableTaskAST = opts.DisableTaskAST
		entry.Slots = semanticEntryQuestionFactSlots(entry)
		_, lexicalHit := lexical[entry.ID]
		floor := opts.MinCosine
		anchored := dense < floor && lexicalHit && semanticSparseAnchorsMatch(q.Slots, entry.Slots)
		if anchored {
			floor *= semanticSparseDenseFraction
		}
		if !semanticCandidateAllowedAt(opts, q, entry, dense, floor) {
			tally[semanticReasonLowScore]++
			continue
		}
		if reason := semanticCandidateSlotRejection(q, entry, opts); reason != 0 {
			tally[reason]++
			continue
		}
		remaining--
		out = append(out, semanticCandidate{entry: entry, denseScore: dense, sparseAnchor: anchored,
			semantic: semanticSignalScore(q, entry, vector, opts)})
	}
	sortSemanticCandidateSignals(out)
	return out, tally
}
