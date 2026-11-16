package cache

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
)

// The configured service contract supplies raw logits, including zero and
// negative values. Response shape alone cannot identify a score's scale.
// Validate the complete batch before publishing any result: a missing rival
// must never become an implicit zero that manufactures a confident winner.
func decodeSemanticRerankScores(raw []byte, count int) ([]float64, error) {
	invalid := errors.New("reranker returned an invalid or incomplete score batch")
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if !semanticUniqueJSONValue(decoder) {
		return nil, invalid
	}
	var envelope struct {
		Results json.RawMessage `json:"results"`
		Data    json.RawMessage `json:"data"`
	}
	array, relevance := json.RawMessage(raw), false
	if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("[")) {
		if json.Unmarshal(raw, &envelope) != nil || (len(envelope.Results) > 0) == (len(envelope.Data) > 0) {
			return nil, invalid
		}
		if len(envelope.Results) > 0 {
			array, relevance = envelope.Results, true
		} else {
			array = envelope.Data
		}
	}
	var rows []struct {
		Index     *int     `json:"index"`
		Score     *float64 `json:"score"`
		Relevance *float64 `json:"relevance_score"`
	}
	if json.Unmarshal(array, &rows) != nil || len(rows) != count || count == 0 {
		return nil, invalid
	}
	scores, seen := make([]float64, count), make([]bool, count)
	for _, row := range rows {
		value, other := row.Score, row.Relevance
		if relevance {
			value, other = row.Relevance, row.Score
		}
		if row.Index == nil || *row.Index < 0 || *row.Index >= count || seen[*row.Index] ||
			value == nil || other != nil || math.IsNaN(*value) || math.IsInf(*value, 0) {
			return nil, invalid
		}
		seen[*row.Index], scores[*row.Index] = true, *value
	}
	return scores, nil
}
