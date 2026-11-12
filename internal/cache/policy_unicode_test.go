package cache

import (
	"math/rand"
	"regexp"
	"strings"
	"testing"
	"unicode"
)

func TestSensitivePrefilterUnicodeFold(t *testing.T) {
	p := DefaultPolicy()
	for _, text := range []string{"sK: abcdefghijklmnop", "-----BEGIN PRIVATE KEY-----", "paſſword=abcdefgh", "api_Key=abcdefgh"} {
		matched := false
		for _, re := range p.SensitivePatterns {
			matched = matched || re.MatchString(text)
		}
		if !matched {
			t.Fatalf("fixture does not match original regex: %q", text)
		}
		for _, bypass := range []bool{false, true} {
			p.SensitiveBypassOnly = bypass
			d := p.Check(CheckInput{Temperature: &zeroTemp, Text: text})
			if !d.Sensitive || d.Allowed != bypass || d.BypassOnly != bypass {
				t.Fatalf("text=%q bypass=%v decision=%+v", text, bypass, d)
			}
		}
	}
}

func TestSensitivePrefilterMatchesOriginalRules(t *testing.T) {
	p := DefaultPolicy()
	rng := rand.New(rand.NewSource(42))
	seeds := []string{"sk: abcdefghijklmnop", "Bearer abcdefghijklmnop", "-----BEGIN RSA PRIVATE KEY-----", "110105199001011234", "13800138000", "1234567890123456", "abc@example.com", "api_key=abcdefgh", "paſſword=abcdefgh", "api_Key=abcdefgh", "PASSWORD=abcdefgh", "ordinary Chinese 中文内容", "\xff\xfe"}
	for i := 0; i < 2000; i++ {
		var text strings.Builder
		for j := 0; j < rng.Intn(12)+1; j++ {
			text.WriteString(seeds[rng.Intn(len(seeds))])
			text.WriteByte(' ')
		}
		value := text.String()
		want := false
		for _, re := range p.SensitivePatterns {
			want = want || re.MatchString(value)
		}
		if got := p.Check(CheckInput{Temperature: &zeroTemp, Text: value}); got.Sensitive != want {
			t.Fatalf("prefilter changed original rules: %q", value)
		}
	}
}

func BenchmarkSensitivePrefilterLongPrompt(b *testing.B) {
	text := strings.Repeat("规范要求：回答清晰，避免冗余。", 200)
	b.Run("previous", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if strings.ContainsAny(text, "Kſ") || strings.Contains(text, "@") || hasDigitRun(text, 11) {
				continue
			}
			for _, word := range [...]string{"bearer", "private key", "apikey", "api_key", "api-key", "password", "passwd", "pwd", "secret", "token", "sk", "pk"} {
				if containsFoldASCII(text, word) {
					break
				}
			}
		}
	})
	b.Run("single_scan", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			sensitivePatternMayMatch(text)
		}
	})
}

// Verify the prefilter remains conservative against the Unicode tables used
// by this Go version, including future additions to ASCII folding classes.
func TestSensitivePrefilterASCIIFoldClasses(t *testing.T) {
	for ascii := rune('a'); ascii <= 'z'; ascii++ {
		for folded := unicode.SimpleFold(ascii); folded != ascii; folded = unicode.SimpleFold(folded) {
			if folded > unicode.MaxASCII && !sensitivePatternMayMatch(string(folded)) {
				t.Fatalf("ASCII %c folds to unsupported %U", ascii, folded)
			}
		}
	}
	if sensitivePatternMayMatch(strings.Repeat("规范要求：回答清晰，避免冗余。", 40)) {
		t.Fatal("ordinary Chinese text should retain the prefilter fast path")
	}
}

func TestSensitivePrefilterCustomUnicodePattern(t *testing.T) {
	p := DefaultPolicy()
	p.SensitivePatterns = []*regexp.Regexp{regexp.MustCompile(`机密`)}
	if sensitivePatternMayMatch("这是机密") {
		t.Fatal("fixture must exercise the custom-rule path")
	}
	for _, bypass := range []bool{false, true} {
		p.SensitiveBypassOnly = bypass
		d := p.Check(CheckInput{Temperature: &zeroTemp, Text: "这是机密"})
		if !d.Sensitive || d.Allowed != bypass || d.BypassOnly != bypass {
			t.Fatalf("bypass=%v decision=%+v", bypass, d)
		}
	}
}
