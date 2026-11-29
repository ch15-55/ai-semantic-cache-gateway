package api

import (
	"encoding/json"
	"strings"
	"testing"

	"maas-smart-gateway/internal/config"
)

func TestPIIRedactsEverySplit(t *testing.T) {
	p := newPIIRedactor(config.PIIRedactionConfig{
		Enabled:        true,
		CustomPatterns: []config.PIICustomRule{{Name: "account", Pattern: `账户[A-Z]{3}[0-9]{3}`, Replacement: "账户***"}},
	}, nil)
	cases := []struct{ raw, expected string }{
		{"前电话13812345678。后", "前电话138****5678。后"},
		{"前证件110101199003071234。后", "前证件1101**********1234。后"},
		{"前银行卡6222021234567890。后", "前银行卡6222********7890。后"},
		{"前邮件user@example.com。后", "前邮件u***@example.com。后"},
		{"前sk-fake0123456789012345678901234567890123456789。后", "前sk-****REDACTED。后"},
		{"前Bearer fixture01234567890123456789012345。后", "前Bearer ****REDACTED。后"},
		{"前-----BEGIN PRIVATE KEY-----\nfixture\n-----END PRIVATE KEY-----。后", "前[REDACTED:private_key]。后"},
		{"前账户ABC123。后", "前账户***。后"},
		{"普通中文照常直出", "普通中文照常直出"},
		{"Normal English. 中文和123。", "Normal English. 中文和123。"},
	}
	for _, tt := range cases {
		runes := []rune(tt.raw)
		for i := range len(runes) + 1 {
			w := p.window()
			got := w.push(string(runes[:i]), false) + w.push(string(runes[i:]), false) + w.push("", true)
			if got != tt.expected {
				t.Fatalf("split %d of %q: got %q, want %q", i, tt.raw, got, tt.expected)
			}
		}
	}
	if got := p.window().push("正常汉字", false); got != "正常汉字" {
		t.Fatalf("unexpected carry %q", got)
	}
	block := newPIIRedactor(config.PIIRedactionConfig{Enabled: true, Mode: "block"}, nil)
	if got := block.redact("电话13812345678和邮箱user@example.com"); got != "电话[REDACTED:phone]和邮箱[REDACTED:email]" {
		t.Fatal(got)
	}
}

func TestPIISSEFlushAndIndependentTracks(t *testing.T) {
	p := newPIIRedactor(config.PIIRedactionConfig{Enabled: true}, nil)
	var frames []string
	filter := newPIISSE(p, func(frame []byte) error {
		frames = append(frames, string(frame))
		return nil
	})
	for _, line := range []string{
		"data: {\"choices\":[\r\n",
		"data: {\"index\":0,\"delta\":{\"content\":\"电话138\",\"reasoning_content\":\"邮箱user@\"}}]}\r\n", "\r\n",
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"12345678\",\"reasoning_content\":\"example.com\"}}]}\n", "\n",
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n", "\n",
		"data: [DONE]", "\n\n",
	} {
		if err := filter.line([]byte(line)); err != nil {
			t.Fatal(err)
		}
	}
	var content, reasoning string
	for _, frame := range frames[:len(frames)-1] {
		var ch struct {
			Choices []struct {
				Delta struct {
					Content, Reasoning string
				}
			}
		}
		if err := json.Unmarshal([]byte(strings.ReplaceAll(strings.TrimPrefix(frame, "data: "), `"reasoning_content"`, `"reasoning"`)), &ch); err != nil {
			t.Fatal(err)
		}
		content += ch.Choices[0].Delta.Content
		reasoning += ch.Choices[0].Delta.Reasoning
		if strings.Contains(frame, "user@") || strings.Contains(frame, "13812345678") {
			t.Fatal(frame)
		}
	}
	if content != "电话138****5678" || reasoning != "邮箱u***@example.com" || frames[len(frames)-1] != "data: [DONE]\n\n" {
		t.Fatalf("%q %q %q", content, reasoning, frames)
	}
}
