package cache

// Build synthetic profiles using the default options of the L3 test fixtures.
func semanticEntryFrom(in SemanticInput, knowledge string, contextTokens int, guardedInteger ...bool) semanticEntry {
	cache := semanticCache{opts: SemanticOptions{KnowledgeRevision: knowledge, ContextWindowTokens: contextTokens}}
	return cache.entryFrom(in, len(guardedInteger) != 0 && guardedInteger[0])
}
