package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestEmbeddedPPU32KTemplatesMatchConfig(t *testing.T) {
	for _, name := range []string{
		"config.ppu32k.example.yaml",
		"config.ppu32k.compat.example.yaml",
		"config.ppu32k.cpu-fallback.yaml",
	} {
		t.Run(name, func(t *testing.T) {
			want, err := os.ReadFile(filepath.Join("..", "..", "config", name))
			if err != nil {
				t.Fatal(err)
			}
			got, err := assets.ReadFile("templates/" + name)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Errorf("embedded %s differs from config/%s", name, name)
			}
		})
	}
}
