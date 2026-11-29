package prefix

import (
	"encoding/json"
	"time"
)

func continuationBoundary(messages []json.RawMessage) int {
	start := len(messages) - 3
	if start < 0 {
		return -1
	}
	for i, role := range [...]string{"user", "assistant", "user"} {
		var message struct{ Role string }
		if json.Unmarshal(messages[start+i], &message) != nil || message.Role != role {
			return -1
		}
	}
	return start
}

// ContinuationInstance returns the latest replica that completed the previous
// user turn before the assistant reply and new question.
func (d *Directory) ContinuationInstance(chain BlockChain) string {
	if chain.previousTurn == "" {
		return ""
	}
	now := time.Now()
	d.mu.RLock()
	defer d.mu.RUnlock()
	var instance string
	var newest time.Time
	for id, at := range d.entries[chain.previousTurn] {
		if now.Sub(at) < d.ttl && (at.After(newest) || at.Equal(newest) && id < instance) {
			instance, newest = id, at
		}
	}
	return instance
}

// ObserveContinuation records a completed message in the soft block directory.
// Both inputs use the same normalized message encoding as the subsequent request.
func (d *Directory) ObserveContinuation(messages, next []byte, model, instanceID string) {
	if !d.BlockMode() {
		return
	}
	d.ObserveBlocks(d.Blocks(ExtendMessages(messages, next), model), instanceID)
}

// ExtendMessages joins the original and appended normalized message arrays.
func ExtendMessages(messages, next []byte) []byte {
	if len(messages) <= 2 || len(next) <= 2 {
		return nil
	}
	extended := make([]byte, 0, len(messages)+len(next)-1)
	extended = append(extended, messages[:len(messages)-1]...)
	extended = append(extended, ',')
	extended = append(extended, next[1:]...)
	return extended
}
