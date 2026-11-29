package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestPPUDeploymentProfiles(t *testing.T) {
	t.Setenv("ROUTECACHE_GATEWAY_KEY", "test-gateway")
	t.Setenv("ROUTECACHE_PPU_EMBEDDING", "http://127.0.0.1:8911/v1/embeddings")
	preset, err := os.ReadFile("../../config/config.ppu32k.preset.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(strings.Split(strings.TrimSuffix(string(preset), "\n"), "\n")) > 35 {
		t.Fatal("preset exceeds 35 lines")
	}
	for profile, template := range map[string]string{
		"ppu32k": "example", "ppu32k_compat": "compat.example", "ppu32k_cpu_fallback": "cpu-fallback",
	} {
		t.Run(profile, func(t *testing.T) {
			expanded, err := expandEnv(strings.Replace(string(preset), "profile: ppu32k", "profile: "+profile, 1))
			if err != nil {
				t.Fatal(err)
			}
			got, err := Parse([]byte(expanded))
			if err != nil {
				t.Fatal(err)
			}
			if got.Profile != profile || !got.Routing.SoftPD.Enabled ||
				!got.Routing.Queue.SLO.Enabled || got.Routing.Queue.SLO.ShouldConserveWork() {
				t.Fatalf("profile did not activate the deployed routing settings")
			}
			path, err := filepath.Abs("../../config/config.ppu32k." + template + ".yaml")
			if err != nil {
				t.Fatal(err)
			}
			want, err := Load(path)
			if err != nil {
				t.Fatal(err)
			}
			got.Profile = ""
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("profile %s differs from %s", profile, template)
			}
		})
	}
}

func TestDeploymentProfileExplicitOverrides(t *testing.T) {
	base := "\nserver: {listen: '127.0.0.1:18090'}\nauth: {allow_anonymous: true}\n" +
		"models: [{name: m, max_context: 8192, endpoints: [{id: a, url: 'http://127.0.0.1:8000', weight: 1}]}]\n"
	for _, profile := range []string{"minimal", "balanced", "ppu32k", "ppu32k_compat", "ppu32k_cpu_fallback"} {
		raw := "profile: " + profile + base + "prefix: {block_runes: 256}\ncache: {enabled: false, l3: null}\n" +
			"routing: {soft_pd: {enabled: false}, queue: {slo: {enabled: false, work_conserving: false}}}\n"
		got, err := Parse([]byte(raw))
		if err != nil {
			t.Fatalf("%s: %v", profile, err)
		}
		if got.Prefix.BlockRunes != 256 || got.Cache.Enabled || got.Cache.L3 != nil ||
			got.Routing.SoftPD.Enabled || got.Routing.Queue.SLO.Enabled || got.Routing.Queue.SLO.ShouldConserveWork() {
			t.Fatalf("%s lost explicit false, null or an explicit scalar", profile)
		}
	}
	for _, raw := range []string{"profile: typo" + base, "profile: minimal" + base + "not_a_setting: true\n",
		"profile: minimal" + base + "---\n{}\n"} {
		if _, err := Parse([]byte(raw)); err == nil {
			t.Fatalf("accepted invalid profile document: %q", raw)
		}
	}
}
func TestBilingualRetrievalConfig(t *testing.T) {
	dir := t.TempDir()
	write := func(name, data string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	write("vocabulary.yaml", "version: 1\nconcepts: [{id: artifact_registry, zh: [制品仓库], en: 'artifact registry'}]\n")
	root := "profile: minimal\nserver: {listen: '127.0.0.1:8010'}\nauth: {allow_anonymous: true}\n" +
		"models: [{name: m, max_context: 8192, endpoints: [{id: a, url: 'http://127.0.0.1:8000'}]}]\n"
	for _, tc := range []struct {
		raw            string
		multi, enabled bool
	}{
		{"bilingual_lexicon_file: vocabulary.yaml", false, true},
		{"bilingual_bridge: false", false, false},
		{"embedding: {language_mode: multilingual}", true, false},
		{"embedding: {language_mode: multilingual}, bilingual_bridge: true, bilingual_lexicon_file: vocabulary.yaml", true, true},
	} {
		path := write("gateway.yaml", root+"cache: {l3: {"+tc.raw+"}}\n")
		cfg, err := Load(path)
		if err != nil {
			t.Fatal(err)
		}
		l3 := cfg.Cache.L3
		if l3.MultilingualEmbedding() != tc.multi || (l3.CompiledBilingualLexicon() != nil) != tc.enabled {
			t.Fatalf("incorrect retrieval selection for %s", tc.raw)
		}
	}
}

func TestTaskASTConfigurationToggle(t *testing.T) {
	base := "profile: minimal\nserver: {listen: '127.0.0.1:8010'}\nauth: {allow_anonymous: true}\n" +
		"models: [{name: m, max_context: 8192, endpoints: [{id: a, url: 'http://127.0.0.1:8000'}]}]\n"
	for _, tc := range []struct {
		raw    string
		active bool
	}{{"", false}, {"task_ast_enabled: true", true}, {"task_ast_enabled: false", false}} {
		cfg, err := Parse([]byte(base + "cache: {l3: {" + tc.raw + "}}\n"))
		if err != nil || cfg.Cache.L3.TaskASTActive() != tc.active {
			t.Fatalf("mode %q rejected or ignored: %v", tc.raw, err)
		}
	}
}
