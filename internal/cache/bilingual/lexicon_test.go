package bilingual

import (
	"slices"
	"testing"
)

func TestExtendLexicon(t *testing.T) {
	const custom = "version: 1\nconcepts: [{id: artifact_registry, zh: [制品仓库], en: 'artifact registr(?:y|ies)'}]\n"
	lexicon, err := parse([]byte(custom), Default())
	if err != nil {
		t.Fatal(err)
	}
	if Default().Fingerprint() == lexicon.Fingerprint() ||
		lexicon.Signature([]rune("打开制品仓库")).Shared(lexicon.Signature([]rune("artifact registry"))) != 1 {
		t.Fatal("extension did not add a cross-script concept")
	}
	var terms []string
	lexicon.Terms(lexicon.Signature([]rune("缓存超时")), func(id string) { terms = append(terms, id) })
	if !slices.Contains(terms, "cache") || !slices.Contains(terms, "request_timeout") {
		t.Fatalf("extension lost built-in concepts: %v", terms)
	}
	disabled := (*Lexicon)(nil)
	if disabled.Signature([]rune("缓存")).Shared(disabled.Signature([]rune("cache"))) != 0 {
		t.Fatal("disabled lexicon added a concept")
	}
	for _, raw := range []string{
		"version: 1\nconcepts: [{id: cache, zh: [缓存], en: cache}]",
		"version: 1\nconcepts: [{id: x, zh: [其他], en: '.*'}]",
		"version: 1\nconcepts: [{id: x, zh: [tenant], en: tenant}]",
		custom + "---\n{}",
	} {
		if _, err := parse([]byte(raw), Default()); err == nil {
			t.Fatalf("accepted invalid extension: %s", raw)
		}
	}
}
