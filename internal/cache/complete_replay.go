package cache

// joinReplayInput binds the request used by the answer guard to the exact key.
// Legacy key-only callers remain supported with the answer guard disabled.
func (o *Orchestrator) joinReplayInput(key Key, input []KeyInput) (*SemanticInput, bool) {
	if len(input) == 0 {
		return nil, !o.AnswerGuardEnabled()
	}
	if len(input) != 1 {
		return nil, false
	}
	rebuilt, err := BuildKey(input[0])
	if err != nil || rebuilt != key {
		return nil, false
	}
	if !o.AnswerGuardEnabled() {
		return nil, true
	}
	in := SemanticInputFromKeyInput(input[0])
	return &in, true
}

// completeReplayAllowed applies current policy to historical entries and to
// completed flights alike. Live production is not a completed answer replay.
func (o *Orchestrator) completeReplayAllowed(key Key, in *SemanticInput, entry *Entry) bool {
	if entry == nil || !o.isCurrentVersion(key) {
		return false
	}
	if o.AnswerGuardEnabled() {
		if in == nil || !o.cachedAnswerAllowed(*in, entry) {
			return false
		}
	}
	// Validation can overlap a model revision change.
	return o.isCurrentVersion(key)
}

// Called only with a guarded lookupExactQuiet result. Promotion and lock
// release may have overlapped a revision change since that read completed.
func (o *Orchestrator) storedJoinResult(key Key, entry *Entry, layer string) JoinResult {
	if layer != "L1" {
		_ = o.admitL1(key, entry)
	}
	if !o.isCurrentVersion(key) {
		return JoinResult{Status: JoinNotApplicable}
	}
	o.hits.Add(1)
	if layer == "L1" {
		o.layerHits[0].Add(1)
	} else {
		o.layerHits[1].Add(1)
	}
	return JoinResult{Status: JoinStoredHit, Entry: entry, Layer: layer}
}
