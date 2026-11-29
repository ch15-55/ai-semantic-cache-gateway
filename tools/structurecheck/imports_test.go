package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGoImportBoundaries(t *testing.T) {
	c := &checker{root: t.TempDir()}
	for name, body := range map[string]string{
		"go.mod":                "module example.test/gateway\n",
		"internal/cache/key.go": "package cache\nimport \"example.test/gateway/internal/cache/guardpolicy\"\n",
		"internal/cache/guardpolicy/reverse_linux.go": "package guardpolicy\nimport hidden `example.test/gateway/internal/cache`\n",
		"internal/cache/tagutil/reverse.go":           "package tagutil\nimport . \"example.test/gateway/internal/routing\"\n",
		"internal/ratelimit/reverse.go":               "package ratelimit\nimport _ \"example.test/gateway/internal/api\"\n",
		"internal/prefix/standard.go":                 "package prefix\nimport \"strings\"\n",
		"internal/prefix/ignore_test.go":              "package prefix\nimport \"example.test/gateway/internal/api\"\n",
	} {
		file := c.abs(name)
		if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if n := c.checkGoImportBoundaries(); n != 5 || len(c.problems) != 3 {
		t.Fatalf("checked %d, problems %v", n, c.problems)
	}
	for _, want := range []string{"guardpolicy/reverse_linux.go:2", "tagutil/reverse.go:2", "ratelimit/reverse.go:2"} {
		if !strings.Contains(strings.Join(c.problems, "\n"), want) {
			t.Errorf("missing diagnostic for %s: %v", want, c.problems)
		}
	}
}
