// 模块边界声明
// 职责 读取、编译与执行领域互斥策略，不依赖缓存或路由运行时。
// 接口文档 docs/interfaces/guardpolicy.md

package guardpolicy

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

type GuardMode string

const (
	Full        GuardMode = "full"
	GenericOnly GuardMode = "generic_only"
	ModelOnly   GuardMode = "model_only"
)

func (m GuardMode) Effective() GuardMode {
	if m == "" {
		return Full
	}
	return m
}

func (m GuardMode) Valid() bool {
	switch m.Effective() {
	case Full, GenericOnly, ModelOnly:
		return true
	default:
		return false
	}
}

type Pack struct {
	Version  int             `yaml:"version"`
	Rewrites []Rewrite       `yaml:"rewrites"`
	Groups   []PropertyGroup `yaml:"groups"`
}

type Rewrite struct {
	Pattern     string `yaml:"pattern"`
	Replacement string `yaml:"replacement"`
}

type PropertyGroup struct {
	Name    string   `yaml:"name"`
	Context string   `yaml:"context,omitempty"`
	Values  []string `yaml:"values"`
	// Consume matches non-overlapping spans, in declaration order at the
	// same position. Useful when a negated value contains its opposite.
	Consume bool `yaml:"consume,omitempty"`
	// CompareSets opts into equality of the entire explicit value set.
	CompareSets bool `yaml:"compare_sets,omitempty"`
}

type compiledRewrite struct {
	pattern     *regexp.Regexp
	replacement string
}

type compiledGroup struct {
	name        string
	context     *regexp.Regexp
	values      []*regexp.Regexp
	combined    *regexp.Regexp
	compareSets bool
}

type CompiledPack struct {
	rewrites []compiledRewrite
	groups   []compiledGroup
}

//go:embed default.yaml
var defaultYAML []byte

var defaultPack = func() *CompiledPack {
	pack, err := Parse(defaultYAML)
	if err != nil {
		panic(err)
	}
	return pack
}()

func Default() *CompiledPack { return defaultPack }

const (
	maxPackBytes   = 128 << 10
	maxRules       = 64
	maxPatternSize = 4096
)

var ruleName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`)

func LoadFile(path string) (*CompiledPack, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if info, err := file.Stat(); err != nil {
		return nil, err
	} else if !info.Mode().IsRegular() {
		return nil, errors.New("policy path must point to a regular file")
	}
	data, err := io.ReadAll(io.LimitReader(file, maxPackBytes+1))
	if err != nil {
		return nil, err
	}
	return Parse(data)
}

func Parse(data []byte) (*CompiledPack, error) {
	if len(data) > maxPackBytes {
		return nil, errors.New("domain policy exceeds 128 KiB")
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	var pack Pack
	if err := decoder.Decode(&pack); err != nil {
		return nil, err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, errors.New("domain policy must contain one YAML document")
	}
	return Compile(pack)
}

func compilePattern(pattern string) (*regexp.Regexp, error) {
	if pattern == "" || len(pattern) > maxPatternSize {
		return nil, errors.New("empty or oversized pattern")
	}
	re, err := regexp.Compile("(?i)" + pattern)
	if err != nil {
		return nil, err
	}
	if re.MatchString("") {
		return nil, errors.New("pattern must not match empty text")
	}
	return re, nil
}

func Compile(pack Pack) (*CompiledPack, error) {
	if pack.Version != 1 {
		return nil, errors.New("domain policy version must be 1")
	}
	if len(pack.Groups) == 0 || len(pack.Groups) > maxRules || len(pack.Rewrites) > maxRules {
		return nil, errors.New("domain policy needs 1–64 groups and at most 64 rewrites")
	}
	out := &CompiledPack{}
	for i, rewrite := range pack.Rewrites {
		pattern, err := compilePattern(rewrite.Pattern)
		if err != nil {
			return nil, fmt.Errorf("invalid domain rewrite %d: %w", i+1, err)
		}
		if len(rewrite.Replacement) > maxPatternSize {
			return nil, fmt.Errorf("domain rewrite %d replacement is oversized", i+1)
		}
		out.rewrites = append(out.rewrites, compiledRewrite{pattern, rewrite.Replacement})
	}
	names := make(map[string]bool, len(pack.Groups))
	for _, group := range pack.Groups {
		if !ruleName.MatchString(group.Name) || names[group.Name] {
			return nil, fmt.Errorf("invalid or duplicate domain rule name %q", group.Name)
		}
		names[group.Name] = true
		compiled, err := compileGroup(group)
		if err != nil {
			return nil, fmt.Errorf("domain policy %s: %w", group.Name, err)
		}
		out.groups = append(out.groups, compiled)
	}
	return out, nil
}

func compileGroup(group PropertyGroup) (compiledGroup, error) {
	out := compiledGroup{name: group.Name, compareSets: group.CompareSets}
	if len(group.Values) < 2 || len(group.Values) > maxRules {
		return out, errors.New("use 2–64 mutually exclusive values")
	}
	if group.Context != "" {
		var err error
		out.context, err = compilePattern(group.Context)
		if err != nil {
			return out, err
		}
	}
	for _, value := range group.Values {
		pattern, err := compilePattern(value)
		if err != nil {
			return out, err
		}
		out.values = append(out.values, pattern)
	}
	if group.Consume {
		combined := "(?i)(?:" + strings.Join(group.Values, ")|(?:") + ")"
		var err error
		out.combined, err = regexp.Compile(combined)
		if err != nil {
			return out, err
		}
	}
	return out, nil
}

func (g compiledGroup) matched(text string) uint64 {
	var bits uint64
	if g.combined == nil {
		for i, value := range g.values {
			if value.MatchString(text) {
				bits |= 1 << i
			}
		}
		return bits
	}
	for _, match := range g.combined.FindAllString(text, -1) {
		for i, value := range g.values {
			if value.MatchString(match) {
				bits |= 1 << i
				break
			}
		}
	}
	return bits
}

// HasConflict compares explicit property assertions and returns the first rule
// name in declaration order. Missing values leave the comparison undecided.
func (p *CompiledPack) HasConflict(a, b string) (conflict bool, ruleName string) {
	if p == nil || a == b {
		return false, ""
	}
	a, b = p.Rewrite(a), p.Rewrite(b)
	for _, group := range p.groups {
		if group.context != nil && (!group.context.MatchString(a) || !group.context.MatchString(b)) {
			continue
		}
		if left := group.matched(a); left != 0 {
			if right := group.matched(b); right != 0 &&
				(left&right == 0 || group.compareSets && left != right) {
				return true, group.name
			}
		}
	}
	return false, ""
}

// Rewrite applies the pack's configured aliases to a predicate or a property.
func (p *CompiledPack) Rewrite(text string) string {
	if p != nil {
		for _, rewrite := range p.rewrites {
			text = rewrite.pattern.ReplaceAllString(text, rewrite.replacement)
		}
	}
	return text
}

// Mask removes explicit spans of one group before a separate syntax parser
// interprets words such as "before" as time or numeric comparisons.
func (p *CompiledPack) Mask(name, text string) string {
	for _, group := range p.groups {
		if group.name == name && group.combined != nil {
			return group.combined.ReplaceAllString(text, "")
		}
	}
	return text
}
