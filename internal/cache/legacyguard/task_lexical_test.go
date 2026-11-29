package legacyguard

import (
	"regexp"
	"testing"
)

func TestSemanticLexicalOwnershipAndCanonicalBindings(t *testing.T) {
	p := newSemanticLexicalTask("001.0件，1件")
	p.take(regexp.MustCompile(`(?P<stock>[0-9.]+)件`), "given.stock")
	if !p.complete("stock") || p.facts["stock"] != "1" || len(p.spans) != 2 || len(p.rest) != len("001.0件，1件") {
		t.Fatal("repeated exact numeric fact did not merge with stable owned spans")
	}
	p.request("area")
	p.request("area")
	if !p.complete("stock") {
		t.Fatal("same requested quantity was treated as a second task")
	}
	p.request("diagonal_squared")
	if p.complete("stock") {
		t.Fatal("different requested quantity disappeared")
	}
	for _, text := range []string{"1件，2件", "1件，仅工作日", "1件，红色颜料多少"} {
		q := newSemanticLexicalTask(text)
		q.take(regexp.MustCompile(`(?P<stock>[0-9.]+)件`), "given.stock")
		if q.complete("stock") {
			t.Fatal("conflicting fact or an unowned semantic token passed")
		}
	}
	q := newSemanticLexicalTask("1件")
	q.take(regexp.MustCompile(`(?P<stock>[0-9.]+)件`), "given.stock")
	q.take(regexp.MustCompile(` +`), "borrowed")
	if q.complete("stock") {
		t.Fatal("a later production borrowed an already-owned span")
	}
}
