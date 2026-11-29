package main

import (
	"encoding/json"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

const masked = "[REDACTED]"

type redactor struct {
	mu       sync.RWMutex
	values   []string
	replacer *strings.Replacer
}

func isSecretKey(key string) bool {
	key = strings.NewReplacer("-", "", "_", "", ".", "").Replace(strings.ToLower(key))
	return strings.Contains(key, "apikey") || strings.Contains(key, "password") ||
		strings.Contains(key, "secret") || strings.HasSuffix(key, "authkey") ||
		strings.Contains(key, "authorization") || strings.Contains(key, "credential") ||
		strings.HasSuffix(key, "admintoken") || strings.HasSuffix(key, "accesstoken") ||
		strings.HasSuffix(key, "authtoken") || strings.HasSuffix(key, "bearertoken") ||
		key == "key" || key == "token" || key == "privatekey"
}

func (m *redactor) add(values ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := false
	for _, v := range values {
		if v == "" || v == masked {
			continue
		}
		v = strings.TrimSpace(v)
		found := false
		for _, old := range m.values {
			if old == v {
				found = true
				break
			}
		}
		if !found && v != "" {
			m.values = append(m.values, v)
			changed = true
		}
	}
	if !changed {
		return
	}
	sort.Slice(m.values, func(i, j int) bool { return len(m.values[i]) > len(m.values[j]) })
	var pairs []string
	for _, value := range m.values {
		pairs = append(pairs, value, masked)
		escaped, _ := json.Marshal(value)
		if body := string(escaped[1 : len(escaped)-1]); body != value {
			pairs = append(pairs, body, masked)
		}
	}
	m.replacer = strings.NewReplacer(pairs...)
}

func (m *redactor) addEnvironment() {
	var values []string
	for _, env := range os.Environ() {
		key, value, found := strings.Cut(env, "=")
		if found && (isSecretKey(key) || strings.HasSuffix(strings.ToUpper(key), "_KEY")) {
			values = append(values, value)
		}
	}
	m.add(values...)
}

var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\bBearer[ \t]+[^"'\s,;\\]+`),
	regexp.MustCompile(`(?i)((?:[a-z0-9_-]*(?:api[-_]?keys?|password|secret|authorization|credential|admin[-_]?token|access[-_]?token)[a-z0-9_-]*)["']?\s*[:=]\s*)("[^"\r\n]*"|'[^'\r\n]*'|\[[^\]\r\n]*\]|[^\s,;}\]]+)`),
	regexp.MustCompile(`(?i)\b(sk|rck|ghp|gho|xox[bpa])-[_a-z0-9-]{10,}`),
	regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)[^/\s@]+@`),
}

func (m *redactor) text(s string) string {
	m.mu.RLock()
	replacer := m.replacer
	m.mu.RUnlock()
	if replacer != nil {
		s = replacer.Replace(s)
	}
	s = secretPatterns[0].ReplaceAllString(s, "Bearer "+masked)
	s = secretPatterns[1].ReplaceAllString(s, "${1}"+masked)
	s = secretPatterns[2].ReplaceAllString(s, masked)
	return secretPatterns[3].ReplaceAllString(s, "${1}"+masked+"@")
}

// Hold a partial configured key across visible SSE chunks.
func (m *redactor) answer(s string, finished bool) string {
	if !finished {
		m.mu.RLock()
		hold := 0
		for _, key := range m.values {
			for i := min(len(s), len(key)-1); i > hold; i-- {
				if strings.HasSuffix(s, key[:i]) {
					hold = i
					break
				}
			}
		}
		m.mu.RUnlock()
		s = s[:len(s)-hold]
	}
	return m.text(s)
}

func (m *redactor) value(v any) any {
	switch node := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(node))
		for k, n := range node {
			safeKey := m.text(k)
			if isSecretKey(k) {
				out[safeKey] = masked
			} else {
				out[safeKey] = m.value(n)
			}
		}
		return out
	case []any:
		out := make([]any, len(node))
		for i, n := range node {
			out[i] = m.value(n)
		}
		return out
	case string:
		return m.text(node)
	default:
		return v
	}
}

// Capture literal credentials before logging child output and optionally remove
// credential subtrees from a separate evidence copy of the YAML.
func (m *redactor) config(node *yaml.Node, scrub bool) {
	if scrub {
		node.HeadComment, node.LineComment, node.FootComment = "", "", ""
	}
	for i, child := range node.Content {
		if node.Kind == yaml.MappingNode && i%2 == 1 && isSecretKey(node.Content[i-1].Value) {
			if scrub {
				*child = yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: masked}
			} else {
				m.registerYAMLSecrets(child)
			}
			continue
		}
		m.config(child, scrub)
	}
	if scrub && node.Kind == yaml.ScalarNode && node.Tag == "!!str" {
		node.Value = m.text(node.Value)
	}
	if scrub && node.Kind == yaml.AliasNode {
		*node = yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: masked}
	}
}

func (m *redactor) registerYAMLSecrets(n *yaml.Node) {
	if n.Kind == yaml.ScalarNode && n.Tag == "!!str" && !strings.Contains(n.Value, "${") {
		m.add(n.Value)
	}
	for _, child := range n.Content {
		m.registerYAMLSecrets(child)
	}
}
