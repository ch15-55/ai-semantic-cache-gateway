// 模块边界声明
// 职责 SSE 数据行和终止帧分隔符。
// 接口文档 docs/interfaces/api.md

package api

import (
	"bufio"
	"bytes"
	"encoding/json"
	"time"
)

// isSSEDataLine 判断一行 SSE 是否携带输出增量。
//
// 只有 `data:` 开头、且载荷非空、且不是结束标记 `[DONE]` 的行才算。
// 空行是 SSE 的事件分隔符，把它计入会让进度凭空增长。
func isSSEDataLine(line []byte) bool {
	const prefix = "data:"
	trimmed := bytes.TrimLeft(line, " \t\r\n")
	if !bytes.HasPrefix(trimmed, []byte(prefix)) {
		return false
	}
	payload := bytes.TrimSpace(trimmed[len(prefix):])
	if len(payload) == 0 {
		return false
	}
	// 结束标记不是一次输出增量：把它计入会让最后一个区间多一个"块"，
	// 分母偏大、TPOT 偏小。
	return !bytes.Equal(payload, []byte("[DONE]"))
}

// isSSESeparatorPrefix 判断读缓冲里紧跟的字节是否**就是**一个 SSE 事件结束空行
// （`\n` 或 `\r\n`）。
//
// 只用于把一个输出增量与其结束空行合并到同一次 Flush 里（见 pipeStream）。
// 判据刻意保守：**只有确定是空行才返回 true**——
//   - 缓冲里还有别的内容（例如上游少发了空行的下一行数据）⇒ false，
//     那一行留给下一轮走原本的处理路径（那里有 `[DONE]` 判定与块计数）；
//   - 只看到 `\r` 而没看到后续字节 ⇒ false，不猜。
//
// ⚠️ 调用方必须只传**已经在读缓冲里**的字节（`head` 的长度不得超过调用前的
// `reader.Buffered()`）：靠 `Peek` 去"等"下一个字节会阻塞上游读取，实测会把
// 首 Token 推迟一个 TPOT 区间。本函数只做判断，不做等待。
//
// 传进来的切片由 `bufio.Reader.Peek` 给出，本函数不保留它。
func isSSESeparatorPrefix(head []byte) bool {
	if len(head) == 0 {
		return false
	}
	if head[0] == '\n' {
		return true
	}
	return head[0] == '\r' && len(head) > 1 && head[1] == '\n'
}

// terminalSSEBlankLine completes the terminal event using the line-ending style
// of its data line. The caller has already written line itself.
func terminalSSEBlankLine(line []byte) []byte {
	switch {
	case bytes.HasSuffix(line, []byte("\r\n")):
		return []byte("\r\n")
	case bytes.HasSuffix(line, []byte("\n")):
		return []byte("\n")
	case bytes.HasSuffix(line, []byte("\r")):
		// Finish the CRLF line ending, then emit a blank CRLF line.
		return []byte("\n\r\n")
	default:
		// A terminal payload without a line ending needs both the data-line
		// terminator and the empty event-delimiter line.
		return []byte("\n\n")
	}
}

// Never wait for more upstream bytes to combine writes. A complete buffered
// line can be forwarded immediately; an incomplete line requires a flush
// before ReadBytes can block. First visible output is always flushed separately.
func bufferedSSELineReady(reader *bufio.Reader) bool {
	buffered := reader.Buffered()
	if buffered == 0 {
		return false
	}
	data, _ := reader.Peek(buffered)
	return bytes.IndexByte(data, '\n') >= 0
}

// sseFrameHasVisibleContent validates the complete event and inspects only
// choices[].delta.content. A single data line is borrowed without copying;
// multiline events are joined according to SSE semantics.
func sseFrameHasVisibleContent(frame []byte) bool {
	var data []byte
	combined := false
	for len(frame) > 0 {
		line := frame
		if i := bytes.IndexByte(frame, '\n'); i >= 0 {
			line, frame = frame[:i], frame[i+1:]
		} else {
			frame = nil
		}
		line = bytes.TrimSuffix(line, []byte("\r"))
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		value := bytes.TrimSpace(line[len("data:"):])
		if data == nil {
			data = value
			continue
		}
		if !combined {
			data = append([]byte(nil), data...)
			combined = true
		}
		data = append(data, '\n')
		data = append(data, value...)
	}
	if len(data) == 0 || bytes.Equal(data, []byte("[DONE]")) {
		return false
	}
	if !json.Valid(data) {
		return false
	}
	if visible, handled := sseJSONVisibleContent(data); handled {
		return visible
	}
	var payload struct {
		Choices []struct {
			Delta struct {
				Content json.RawMessage `json:"content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if json.Unmarshal(data, &payload) != nil {
		return false
	}
	for _, choice := range payload.Choices {
		content := bytes.TrimSpace(choice.Delta.Content)
		// Unmarshal above has already validated the value. A JSON string
		// with anything between its quotes decodes to non-empty text; an
		// array with any element retains the existing visible-parts rule.
		if len(content) > 2 && (content[0] == '"' ||
			(content[0] == '[' && len(bytes.TrimSpace(content[1:len(content)-1])) > 0)) {
			return true
		}
	}
	return false
}

// sseVisibilityObserver observes event boundaries without buffering delivery.
// ReadBytes owns each line, so the first data line can be borrowed until the
// separator; only multi-data events need a bounded private concatenation.
type sseVisibilityObserver struct {
	limit    int
	data     []byte
	combined bool
	overflow bool
}

func (o *sseVisibilityObserver) Observe(line []byte) (bool, time.Time) {
	if bytes.Equal(line, []byte("\n")) || bytes.Equal(line, []byte("\r\n")) {
		data, overflow := o.data, o.overflow
		*o = sseVisibilityObserver{limit: o.limit}
		if overflow || len(data) == 0 {
			return false, time.Time{}
		}
		at := time.Now()
		return sseFrameHasVisibleContent(data), at
	}
	if o.overflow || !bytes.HasPrefix(line, []byte("data:")) {
		return false, time.Time{}
	}
	if len(line) > o.limit-len(o.data) {
		o.data = nil
		o.overflow = true
		return false, time.Time{}
	}
	if o.data == nil {
		o.data = line
		return false, time.Time{}
	}
	need := len(o.data) + len(line)
	if !o.combined || need > cap(o.data) {
		capacity := min(o.limit, max(need, 2*len(o.data)))
		data := make([]byte, len(o.data), capacity)
		copy(data, o.data)
		o.data = data
		o.combined = true
	}
	o.data = append(o.data, line...)
	return false, time.Time{}
}
