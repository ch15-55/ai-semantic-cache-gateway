package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"sync"
)

// ---------------------------------------------------------------------------
// 回放答案与回源答案的一致性（M8 侧唯一可自证的「答案正确性」信号）
// ---------------------------------------------------------------------------

// answerDrift 记住「同一围栏、同一问题」最近一次答案的摘要，并区分它来自
// 回放还是回源。若先回放过 D1、随后同一问题回源得到 D2≠D1，那么这两份答案
// 至少有一份是错的——这是一次**可自证的 false positive**，不需要任何外部标注。
//
// 局限必须写明：它只能发现「同一问题两次得到不同答案」，发现不了
// 「一直稳定地返回同一个错误答案」；后者只能由离线验收集（内容层复核）承担。
type answerDrift struct {
	mu    sync.Mutex
	cap   int
	order []string
	seen  map[string]driftRecord
}

type driftRecord struct {
	digest     string
	fromReplay bool
}

func newAnswerDrift(capacity int) *answerDrift {
	if capacity <= 0 {
		capacity = DefaultSemanticTuning().AnswerDriftCapacity
	}
	return &answerDrift{cap: capacity, seen: make(map[string]driftRecord)}
}

func answerDigest(value []byte) string {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:])[:16]
}

// observe 返回 (是否发现漂移, 先前那次的摘要)。第二个返回值让调用方能把
// 「回放的摘要」与「回源的摘要」一起留档——只留一个就说不清是谁不一致。
func (d *answerDrift) observe(key, digest string, fromReplay bool) (bool, string) {
	if d == nil || key == "" || digest == "" {
		return false, ""
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	prev, ok := d.seen[key]
	if ok && prev.fromReplay && !fromReplay && prev.digest != digest {
		d.seen[key] = driftRecord{digest: digest, fromReplay: false}
		return true, prev.digest
	}
	if !ok {
		if len(d.order) >= d.cap && len(d.order) > 0 {
			oldest := d.order[0]
			d.order = d.order[1:]
			delete(d.seen, oldest)
		}
		d.order = append(d.order, key)
	}
	d.seen[key] = driftRecord{digest: digest, fromReplay: fromReplay}
	return false, ""
}

func (d *answerDrift) reset() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.seen = make(map[string]driftRecord)
	d.order = nil
	d.mu.Unlock()
}

// SemanticSample 是 false positive 的**脱敏**留档。
//
// 铁律 8：只含围栏作用域哈希、问题作用域哈希与答案摘要，**绝不含**提示词原文、
// 答案原文、租户标识或服务地址。它能回答「哪一类围栏、哪一个问题、什么分数」，
// 不能反推出用户问了什么。
type SemanticSample struct {
	FenceScope    string  `json:"fence_scope"`
	QuestionScope string  `json:"question_scope"`
	ReplayDigest  string  `json:"replay_digest"`
	OriginDigest  string  `json:"origin_digest"`
	Score         float64 `json:"score"`
	Margin        float64 `json:"margin"`
	AtUnixMS      int64   `json:"at_unix_ms"`
}
