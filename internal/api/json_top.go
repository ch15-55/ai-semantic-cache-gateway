package api

import (
	"bytes"
	"encoding/json"
	"unicode/utf8"
)

// lookupParameterFields keeps views into the request body during parameter
// extraction. Large messages are already available in chatRequest.Messages.
func lookupParameterFields(body []byte) (map[string]json.RawMessage, bool) {
	i := skipWS(body, 0)
	if i >= len(body) || body[i] != '{' || !json.Valid(body) {
		return nil, false
	}
	fields := make(map[string]json.RawMessage)
	for i = skipWS(body, i+1); body[i] != '}'; i = skipWS(body, i+1) {
		end, ok := skipJSONString(body, i)
		if !ok {
			return nil, false
		}
		rawKey := body[i+1 : end-1]
		key := string(rawKey)
		if bytes.IndexByte(rawKey, '\\') >= 0 || !utf8.Valid(rawKey) {
			// Match encoding/json for escaped keys and for Unicode replacement.
			if json.Unmarshal(body[i:end], &key) != nil {
				return nil, false
			}
		}
		i = skipWS(body, skipWS(body, end)+1)
		end, ok = skipValue(body, i)
		if !ok {
			return nil, false
		}
		switch key {
		case "messages", "model", "stream", "stream_options", "user":
		default:
			fields[key] = body[i:end]
		}
		i = skipWS(body, end)
		if body[i] == '}' {
			break
		}
	}
	return fields, true
}

// topLevelJSONString 返回对象顶层最后一个字符串字段。
// 文档不是对象、键不存在、值不是字符串或后面还有多余字节时 ok 为 false，
// 调用方应退回完整解码。后出现的同名键覆盖先出现的键，与 encoding/json 一致。
func topLevelJSONString(body []byte, want string) (string, bool) {
	i := skipWS(body, 0)
	if i >= len(body) || body[i] != '{' {
		return "", false
	}
	i++
	i = skipWS(body, i)
	if i < len(body) && body[i] == '}' {
		return "", false
	}
	found := false
	var value string
	for {
		key, next, ok := parseJSONString(body, i)
		if !ok {
			return "", false
		}
		i = skipWS(body, next)
		if i >= len(body) || body[i] != ':' {
			return "", false
		}
		i = skipWS(body, i+1)
		if key == want {
			if i >= len(body) || body[i] != '"' {
				return "", false
			}
			s, n, sok := parseJSONString(body, i)
			if !sok {
				return "", false
			}
			value = s
			found = true
			i = n
		} else {
			n, vok := skipValue(body, i)
			if !vok {
				return "", false
			}
			i = n
		}
		i = skipWS(body, i)
		if i >= len(body) {
			return "", false
		}
		switch body[i] {
		case ',':
			i = skipWS(body, i+1)
		case '}':
			if skipWS(body, i+1) != len(body) {
				return "", false
			}
			return value, found
		default:
			return "", false
		}
	}
}

func skipWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\n', '\r', '\t':
			i++
		default:
			return i
		}
	}
	return i
}

func skipValue(b []byte, i int) (int, bool) {
	i = skipWS(b, i)
	if i >= len(b) {
		return i, false
	}
	switch b[i] {
	case '"':
		return skipJSONString(b, i)
	case '{':
		return skipContainer(b, i, '{', '}')
	case '[':
		return skipContainer(b, i, '[', ']')
	case 't':
		return skipLit(b, i, "true")
	case 'f':
		return skipLit(b, i, "false")
	case 'n':
		return skipLit(b, i, "null")
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return skipNumber(b, i)
	default:
		return i, false
	}
}

func skipLit(b []byte, i int, lit string) (int, bool) {
	if i+len(lit) > len(b) {
		return i, false
	}
	for k := 0; k < len(lit); k++ {
		if b[i+k] != lit[k] {
			return i, false
		}
	}
	return i + len(lit), true
}

func skipNumber(b []byte, i int) (int, bool) {
	start := i
	if i < len(b) && b[i] == '-' {
		i++
	}
	if i >= len(b) || b[i] < '0' || b[i] > '9' {
		return start, false
	}
	if b[i] == '0' {
		i++
	} else {
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < len(b) && b[i] == '.' {
		i++
		frac := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if i == frac {
			return start, false
		}
	}
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			i++
		}
		exp := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if i == exp {
			return start, false
		}
	}
	return i, true
}

func skipContainer(b []byte, i int, open, close byte) (int, bool) {
	if i >= len(b) || b[i] != open {
		return i, false
	}
	i++
	i = skipWS(b, i)
	if i < len(b) && b[i] == close {
		return i + 1, true
	}
	for {
		if open == '{' {
			next, ok := skipJSONString(b, i)
			if !ok {
				return i, false
			}
			i = skipWS(b, next)
			if i >= len(b) || b[i] != ':' {
				return i, false
			}
			i++
		}
		next, ok := skipValue(b, i)
		if !ok {
			return i, false
		}
		i = skipWS(b, next)
		if i >= len(b) {
			return i, false
		}
		switch b[i] {
		case ',':
			i = skipWS(b, i+1)
		case close:
			return i + 1, true
		default:
			return i, false
		}
	}
}

func skipJSONString(b []byte, i int) (int, bool) {
	if i >= len(b) || b[i] != '"' {
		return i, false
	}
	i++
	esc := false
	for i < len(b) {
		c := b[i]
		if esc {
			esc = false
			i++
			continue
		}
		if c == '\\' {
			esc = true
			i++
			continue
		}
		if c == '"' {
			return i + 1, true
		}
		if c < 0x20 {
			return i, false
		}
		i++
	}
	return i, false
}

func parseJSONString(b []byte, i int) (string, int, bool) {
	if i >= len(b) || b[i] != '"' {
		return "", i, false
	}
	i++
	start := i
	esc := false
	for i < len(b) {
		c := b[i]
		if esc {
			esc = false
			i++
			continue
		}
		if c == '\\' {
			esc = true
			i++
			continue
		}
		if c == '"' {
			s, ok := unescapeJSONString(b[start:i])
			return s, i + 1, ok
		}
		if c < 0x20 {
			return "", i, false
		}
		i++
	}
	return "", i, false
}

func unescapeJSONString(raw []byte) (string, bool) {
	for _, c := range raw {
		if c == '\\' {
			return unescapeJSONStringSlow(raw)
		}
	}
	return string(raw), true
}

func unescapeJSONStringSlow(raw []byte) (string, bool) {
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			out = append(out, raw[i])
			continue
		}
		i++
		if i >= len(raw) {
			return "", false
		}
		switch raw[i] {
		case '"', '\\', '/':
			out = append(out, raw[i])
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			if i+4 >= len(raw) {
				return "", false
			}
			r, ok := hex4(raw[i+1 : i+5])
			if !ok {
				return "", false
			}
			i += 4
			out = appendRune(out, r)
		default:
			return "", false
		}
	}
	return string(out), true
}

func hex4(b []byte) (rune, bool) {
	var r rune
	for _, c := range b {
		r <<= 4
		switch {
		case c >= '0' && c <= '9':
			r += rune(c - '0')
		case c >= 'a' && c <= 'f':
			r += rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			r += rune(c-'A') + 10
		default:
			return 0, false
		}
	}
	return r, true
}

func appendRune(dst []byte, r rune) []byte {
	var buf [4]byte
	n := 0
	switch {
	case r < 0x80:
		buf[0] = byte(r)
		n = 1
	case r < 0x800:
		buf[0] = 0xC0 | byte(r>>6)
		buf[1] = 0x80 | byte(r&0x3F)
		n = 2
	case r < 0x10000:
		buf[0] = 0xE0 | byte(r>>12)
		buf[1] = 0x80 | byte(r>>6&0x3F)
		buf[2] = 0x80 | byte(r&0x3F)
		n = 3
	default:
		buf[0] = 0xF0 | byte(r>>18)
		buf[1] = 0x80 | byte(r>>12&0x3F)
		buf[2] = 0x80 | byte(r>>6&0x3F)
		buf[3] = 0x80 | byte(r&0x3F)
		n = 4
	}
	return append(dst, buf[:n]...)
}
