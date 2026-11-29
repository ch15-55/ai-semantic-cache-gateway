// 模块边界声明
// 职责 加载有界的跨脚本检索词表并生成概念签名。
// 接口文档 docs/interfaces/cache.md

package bilingual

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"os"
	"regexp"
	"strings"
	"unicode"

	"gopkg.in/yaml.v3"
)

const maxLexiconBytes = 64 << 10
const maxConcepts = 64

//go:embed default.yaml
var builtinYAML []byte

var builtin = func() *Lexicon {
	result, err := parse(builtinYAML, nil)
	if err != nil {
		panic(err)
	}
	return result
}()

type conceptSpec struct {
	ID string   `yaml:"id"`
	ZH []string `yaml:"zh"`
	EN string   `yaml:"en"`
}

type concept struct {
	id string
	zh []string
	en *regexp.Regexp
}

type Lexicon struct {
	concepts    []concept
	fingerprint string
}

func Default() *Lexicon { return builtin }

var conceptID = regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`)

// LoadFile extends the built-in vocabulary with deployment-specific aliases.
func LoadFile(path string) (*Lexicon, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("lexicon path must point to a regular file")
	}
	data, err := io.ReadAll(io.LimitReader(file, maxLexiconBytes+1))
	if err != nil {
		return nil, err
	}
	return parse(data, builtin)
}

func parse(data []byte, base *Lexicon) (*Lexicon, error) {
	if len(data) > maxLexiconBytes {
		return nil, errors.New("lexicon exceeds 64 KiB")
	}
	var spec struct {
		Version  int           `yaml:"version"`
		Concepts []conceptSpec `yaml:"concepts"`
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&spec); err != nil {
		return nil, err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, errors.New("lexicon must contain one YAML document")
	}
	out := &Lexicon{}
	var baseID string
	if base != nil {
		out.concepts = append(out.concepts, base.concepts...)
		baseID = base.fingerprint
	}
	if spec.Version != 1 || len(spec.Concepts) == 0 || len(spec.Concepts)+len(out.concepts) > maxConcepts {
		return nil, errors.New("lexicon requires version 1 and 1–64 total concepts")
	}
	seen := make(map[string]bool, len(out.concepts)+len(spec.Concepts))
	for _, c := range out.concepts {
		seen[c.id] = true
	}
	for _, c := range spec.Concepts {
		if !conceptID.MatchString(c.ID) || seen[c.ID] || len(c.ZH) == 0 || len(c.ZH) > 16 || len(c.EN) > 512 {
			return nil, fmt.Errorf("invalid or duplicate concept %q", c.ID)
		}
		for _, alias := range c.ZH {
			if len(alias) > 128 || !strings.ContainsFunc(alias, func(r rune) bool { return unicode.Is(unicode.Han, r) }) {
				return nil, fmt.Errorf("invalid Chinese alias for %q", c.ID)
			}
		}
		re, err := regexp.Compile(`\b(?:` + c.EN + `)\b`)
		if err != nil || c.EN == "" {
			return nil, fmt.Errorf("invalid English pattern for %q", c.ID)
		}
		raw, err := regexp.Compile(c.EN)
		if err != nil || raw.MatchString("") {
			return nil, fmt.Errorf("English pattern matches empty text for %q", c.ID)
		}
		out.concepts = append(out.concepts, concept{c.ID, c.ZH, re})
		seen[c.ID] = true
	}
	hash := sha256.Sum256(append([]byte(baseID), data...))
	out.fingerprint = hex.EncodeToString(hash[:8])
	return out, nil
}

func (l *Lexicon) Fingerprint() string {
	if l == nil {
		return "off"
	}
	return l.fingerprint
}

type Signature struct {
	Han, Latin bool
	concepts   uint64
}

func (l *Lexicon) Signature(text []rune) Signature {
	var sig Signature
	for _, r := range text {
		sig.Han = sig.Han || unicode.Is(unicode.Han, r)
		sig.Latin = sig.Latin || unicode.Is(unicode.Latin, r)
	}
	if l == nil || (!sig.Han && !sig.Latin) {
		return sig
	}
	s := string(text)
	for i, c := range l.concepts {
		match := sig.Latin && c.en.MatchString(s)
		if sig.Han && !match {
			for _, alias := range c.zh {
				if strings.Contains(s, alias) {
					match = true
					break
				}
			}
		}
		if match {
			sig.concepts |= 1 << i
		}
	}
	return sig
}

func (l *Lexicon) Terms(sig Signature, add func(string)) {
	if l != nil {
		for i, c := range l.concepts {
			if sig.concepts&(1<<i) != 0 {
				add(c.id)
			}
		}
	}
}

func (s Signature) AcrossScripts(other Signature) bool {
	return (s.Han && other.Latin || s.Latin && other.Han) &&
		(s.Han != other.Han || s.Latin != other.Latin)
}

func (s Signature) Shared(other Signature) int {
	if !s.AcrossScripts(other) {
		return 0
	}
	return bits.OnesCount64(s.concepts & other.concepts)
}
