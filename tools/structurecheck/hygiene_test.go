package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGoFileSizeLimit(t *testing.T) {
	c := &checker{root: t.TempDir()}
	write := func(rel string, n int) {
		t.Helper()
		raw := strings.TrimSuffix(strings.Repeat("// line\n", n), "\n")
		path := c.abs(rel)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
	}
	const legacy = "newmodule/legacy.go"
	const fresh = "internal/fresh.go"
	const dependency = "vendor/example/dependency.go"
	write(legacy, 800)
	write(fresh, 800)
	write("internal/fresh_test.go", 1000)
	write(dependency, 800)
	c.checkGoFileSizes()
	if len(c.problems) != 0 {
		t.Fatal(c.problems)
	}

	write(legacy, 801)
	write(fresh, 801)
	write(dependency, 801)
	c.checkGoFileSizes()
	if len(c.problems) != 3 || !strings.Contains(c.problems[0], "800 行上限") ||
		!strings.Contains(c.problems[1], legacy) || !strings.Contains(c.problems[2], dependency) {
		t.Fatal(c.problems)
	}
}
