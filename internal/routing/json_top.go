package routing

// scanOutputTokenFields 只读顶层的 max_tokens / max_completion_tokens。
// 完整 json.Unmarshal 会把 messages 里的长文本再复制一份，而这两个字段
// 都在对象顶层。ok 为 false 时调用方必须退回 Unmarshal，数字保持原口径：
// 后出现的键覆盖先出现的键，null 视为未设置，非整数视为整份解析失败。
func scanOutputTokenFields(body []byte) (maxCompletion, maxTokens *int, ok bool) {
	i := skipWS(body, 0)
	if i >= len(body) || body[i] != '{' {
		return nil, nil, false
	}
	i++
	i = skipWS(body, i)
	if i < len(body) && body[i] == '}' {
		i++
		return finishTop(body, i, nil, nil, true)
	}
	var bad bool
	for {
		key, next, keyOK := parseJSONString(body, i)
		if !keyOK {
			return nil, nil, false
		}
		i = skipWS(body, next)
		if i >= len(body) || body[i] != ':' {
			return nil, nil, false
		}
		i = skipWS(body, i+1)
		if key == "max_tokens" || key == "max_completion_tokens" {
			n, kind, next, fieldOK := classifyTokenValue(body, i)
			if !fieldOK {
				return nil, nil, false
			}
			i = next
			var dst **int
			if key == "max_completion_tokens" {
				dst = &maxCompletion
			} else {
				dst = &maxTokens
			}
			switch kind {
			case tokenInt:
				v := n
				*dst = &v
			case tokenNull:
				*dst = nil
			default:
				bad = true
			}
		} else {
			next, fieldOK := skipValue(body, i)
			if !fieldOK {
				return nil, nil, false
			}
			i = next
		}
		i = skipWS(body, i)
		if i >= len(body) {
			return nil, nil, false
		}
		switch body[i] {
		case ',':
			i = skipWS(body, i+1)
			continue
		case '}':
			i++
			if bad {
				return nil, nil, false
			}
			return finishTop(body, i, maxCompletion, maxTokens, true)
		default:
			return nil, nil, false
		}
	}
}

func finishTop(body []byte, i int, maxCompletion, maxTokens *int, ok bool) (*int, *int, bool) {
	i = skipWS(body, i)
	if i != len(body) {
		return nil, nil, false
	}
	return maxCompletion, maxTokens, ok
}

const (
	tokenOther = iota
	tokenInt
	tokenNull
)

func classifyTokenValue(b []byte, i int) (n int, kind int, next int, ok bool) {
	if i >= len(b) {
		return 0, tokenOther, i, false
	}
	if b[i] == 'n' {
		next, ok = skipLit(b, i, "null")
		return 0, tokenNull, next, ok
	}
	if b[i] == '-' || (b[i] >= '0' && b[i] <= '9') {
		end, numOK := skipNumber(b, i)
		if !numOK {
			return 0, tokenOther, i, false
		}
		if jsonInt(b[i:end]) {
			v, conv := atoi(b[i:end])
			if !conv {
				return 0, tokenOther, end, true
			}
			return v, tokenInt, end, true
		}
		return 0, tokenOther, end, true
	}
	next, ok = skipValue(b, i)
	return 0, tokenOther, next, ok
}

func jsonInt(span []byte) bool {
	if len(span) == 0 {
		return false
	}
	if span[0] == '-' {
		span = span[1:]
		if len(span) == 0 {
			return false
		}
	}
	for _, c := range span {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func atoi(span []byte) (int, bool) {
	neg := false
	if len(span) > 0 && span[0] == '-' {
		neg = true
		span = span[1:]
	}
	if len(span) == 0 {
		return 0, false
	}
	var n int
	for _, c := range span {
		digit := int(c - '0')
		if n > (int(^uint(0)>>1)-digit)/10 {
			return 0, false
		}
		n = n*10 + digit
	}
	if neg {
		n = -n
	}
	return n, true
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
	if !hasByte(raw, '\\') {
		return string(raw), true
	}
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

func hasByte(b []byte, c byte) bool {
	for _, x := range b {
		if x == c {
			return true
		}
	}
	return false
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
