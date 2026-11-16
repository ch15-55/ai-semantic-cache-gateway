package cache

import (
	"crypto/sha256"
	"encoding/binary"
)

type semanticPendingProfile struct{ key [sha256.Size]byte }

// Only full input identity and exact payload identity may share pending work.
// Do not use semanticID alone: it intentionally does not identify an answer.
func semanticPendingProfileKey(in SemanticInput, value []byte, contentType string, generation uint64) ([sha256.Size]byte, bool) {
	input, ok := semanticWritebackFingerprint(in)
	if !ok {
		return [sha256.Size]byte{}, false
	}
	digest := sha256.New()
	_, _ = digest.Write(input[:])
	var epoch [8]byte
	binary.LittleEndian.PutUint64(epoch[:], generation)
	_, _ = digest.Write(epoch[:])
	writeSemanticRerankKey(digest, contentType)
	answer := sha256.Sum256(value)
	_, _ = digest.Write(answer[:])
	var key [sha256.Size]byte
	copy(key[:], digest.Sum(nil))
	return key, true
}

// Called immediately on dequeue, before dependency admission. A pending entry
// cannot suppress a changed update, a retry after failed work, or drain work.
func (s *semanticCache) forgetPendingProfile(task semanticTask) {
	if task.pending == nil {
		return
	}
	s.quiesceMu.Lock()
	if s.pendingProfileKeys[task.pending.key] == task.pending {
		delete(s.pendingProfileKeys, task.pending.key)
	}
	if s.latestPendingProfile == task.pending {
		s.latestPendingProfile = nil
	}
	s.quiesceMu.Unlock()
}
