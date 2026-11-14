package cache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"sort"
	"time"
)

func semanticLifecycleFilter(owner string, ids []string) map[string]any {
	must := []map[string]any{
		{"key": "entry_kind", "match": map[string]any{"value": "routecache_semantic"}},
		{"key": "lifecycle_owner", "match": map[string]any{"value": owner}},
	}
	if ids != nil {
		must = append(must, map[string]any{"has_id": ids})
	}
	return map[string]any{"must": must}
}

func (s *qdrantSemanticStore) loadLifecycle(ctx context.Context, owner string, maxPoints int) ([]semanticHeat, error) {
	if owner == "" || maxPoints <= 0 {
		return nil, errors.New("invalid lifecycle load scope or bound")
	}
	groups := make(map[string]*semanticHeat)
	var offset json.RawMessage
	total := 0
	client := *s.client
	// Keep the per-page HTTP timeout inside the owned total background budget.
	seenOffsets := make(map[string]bool)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if semanticVectorWarmStopped(ctx) {
			return nil, context.Canceled
		}
		body := map[string]any{"filter": semanticLifecycleFilter(owner, nil), "limit": min(s.opts.ScrollPageSize, maxPoints-total+1), "with_vector": false,
			"with_payload": map[string]any{"include": []string{"lifecycle_owner", "lifecycle_group", "lifecycle_created_ms", "lifecycle_last_hit_ms", "lifecycle_frequency", "lifecycle_frequency_at_ms", "stored_at", "expires_at"}}}
		if len(offset) > 0 {
			body["offset"] = offset
		}
		var response struct {
			Result struct {
				Points []struct {
					ID      string `json:"id"`
					Payload struct {
						Owner       string  `json:"lifecycle_owner"`
						Group       string  `json:"lifecycle_group"`
						Created     int64   `json:"lifecycle_created_ms"`
						LastHit     int64   `json:"lifecycle_last_hit_ms"`
						Frequency   float64 `json:"lifecycle_frequency"`
						FrequencyAt int64   `json:"lifecycle_frequency_at_ms"`
						Stored      int64   `json:"stored_at"`
						Expires     int64   `json:"expires_at"`
					} `json:"payload"`
				} `json:"points"`
				Next json.RawMessage `json:"next_page_offset"`
			} `json:"result"`
		}
		if err := s.doWithClient(ctx, &client, http.MethodPost, "/points/scroll", body, &response); err != nil {
			return nil, err
		}
		for _, point := range response.Result.Points {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			total++
			if total > maxPoints {
				return nil, errors.New("lifecycle point metadata exceeds configured max_entries")
			}
			p := point.Payload
			if p.Owner != owner || p.Group == "" || point.ID == "" || p.Stored <= 0 || p.Expires <= 0 || p.Frequency < 0 || math.IsNaN(p.Frequency) || math.IsInf(p.Frequency, 0) {
				return nil, errors.New("invalid lifecycle payload")
			}
			created := time.Unix(p.Stored, 0)
			if p.Created > 0 {
				created = time.UnixMilli(p.Created)
			}
			h := groups[p.Group]
			if h == nil {
				h = &semanticHeat{Group: p.Group, Owner: owner, Created: created}
				groups[p.Group] = h
			}
			if created.Before(h.Created) {
				h.Created = created
			}
			if expires := time.Unix(p.Expires, 0); expires.After(h.Expires) {
				h.Expires = expires
			}
			if p.LastHit > 0 && time.UnixMilli(p.LastHit).After(h.LastHit) {
				h.LastHit = time.UnixMilli(p.LastHit)
			}
			// A group snapshot is flushed identically to every chunk. A partial
			// old write is conservatively merged by the newest observation.
			if p.FrequencyAt > 0 && !time.UnixMilli(p.FrequencyAt).Before(h.FrequencyAt) {
				h.Frequency, h.FrequencyAt = p.Frequency, time.UnixMilli(p.FrequencyAt)
			}
			h.PointIDs = append(h.PointIDs, point.ID)
		}
		next := bytes.TrimSpace(response.Result.Next)
		if len(next) == 0 || bytes.Equal(next, []byte("null")) {
			break
		}
		if seenOffsets[string(next)] {
			return nil, errors.New("lifecycle scroll offset repeated")
		}
		seenOffsets[string(next)] = true
		offset = append(offset[:0], next...)
	}
	out := make([]semanticHeat, 0, len(groups))
	for _, h := range groups {
		sort.Strings(h.PointIDs)
		out = append(out, *h)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Group < out[j].Group })
	return out, nil
}

func semanticLifecycleMillis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func (s *qdrantSemanticStore) flushLifecycle(ctx context.Context, owner string, groups []semanticHeat) error {
	if owner == "" {
		return errors.New("empty lifecycle owner")
	}
	operations := make([]map[string]any, 0, len(groups))
	for _, h := range groups {
		if h.Owner != owner || h.Group == "" || len(h.PointIDs) == 0 {
			return errors.New("invalid lifecycle heat update scope")
		}
		payload := map[string]any{"lifecycle_created_ms": h.Created.UnixMilli(), "lifecycle_last_hit_ms": semanticLifecycleMillis(h.LastHit), "lifecycle_frequency": h.Frequency, "lifecycle_frequency_at_ms": semanticLifecycleMillis(h.FrequencyAt)}
		filter := semanticLifecycleFilter(owner, h.PointIDs)
		filter["must"] = append(filter["must"].([]map[string]any), map[string]any{"key": "lifecycle_group", "match": map[string]any{"value": h.Group}})
		operations = append(operations, map[string]any{"set_payload": map[string]any{"payload": payload, "filter": filter}})
	}
	if len(operations) == 0 {
		return nil
	}
	return s.do(ctx, http.MethodPost, "/points/batch?wait=true", map[string]any{"operations": operations}, nil)
}

func (s *qdrantSemanticStore) deleteLifecycle(ctx context.Context, owner string, ids []string) error {
	if owner == "" || len(ids) == 0 {
		return errors.New("unscoped lifecycle deletion")
	}
	return s.do(ctx, http.MethodPost, "/points/delete?wait=true", map[string]any{"filter": semanticLifecycleFilter(owner, ids)}, nil)
}
