// 模块边界声明
// 职责 流式和非流式读回、计时与答案指纹。
// 接口文档 docs/interfaces/tooling.md

package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"hash"
	"io"
	"strconv"
	"sync"
	"time"
)

// measureStream 逐行读取 SSE，分别记录首数据帧与首个可见正文时刻。
func measureStream(r io.Reader, s *Sample, start time.Time) {
	measureStreamWithClock(r, s, start, time.Now)
}

var streamReaderPool = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, 64<<10) }}

func measureStreamWithClock(r io.Reader, s *Sample, start time.Time, now func() time.Time) {
	reader := streamReaderPool.Get().(*bufio.Reader)
	reader.Reset(r)
	defer func() {
		reader.Reset(nil)
		streamReaderPool.Put(reader)
	}()
	var (
		firstFrameAt   time.Time
		firstContentAt time.Time
		lastContentAt  time.Time
		completion     int
		prompt         int
		mockDecodeMS   float64
		mockWorkUnits  int
		doneCount      int
		doneDelimited  bool
		dataAfterDone  bool
		readErr        error
		invalidJSON    bool
		// fp 累积**助手回答内容**（`choices[].delta.content`）的散列，
		// 用于事后核对"命中的是不是同一份答案"。只存散列不存正文
		// （日志与产物都必须脱敏，铁律 8）。
		//
		// 为什么散列内容而不是原始载荷：实测 Mock 的 SSE 信封里带一个
		// **每次请求都不同**的 `id`（`chatcmpl-mock-mock-a-…`），
		// 于是"同一份答案"的原始字节永远不同——第一版按载荷散列，
		// 结果 88 条命中没有一条能与生成行对上，那一列等于废掉。
		fp        = sha256.New()
		contentSz int
	)

	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) == 0 && doneCount > 0 {
				doneDelimited = true
			}
			if bytes.HasPrefix(trimmed, []byte("data: ")) {
				payload := bytes.TrimPrefix(trimmed, []byte("data: "))
				presentationAt := time.Time{}
				if doneCount > 0 && !bytes.Equal(payload, []byte("[DONE]")) {
					dataAfterDone = true
				}
				if bytes.Equal(payload, []byte("[DONE]")) {
					doneCount++
				} else {
					frameAt := now()
					presentationAt = frameAt
					if !json.Valid(payload) {
						invalidJSON = true
					}
					if firstFrameAt.IsZero() {
						firstFrameAt = frameAt
					}
					// Record the event's receive time before parsing. A role-only,
					// finish, or usage-only frame is not visible generated content.
					visibleBytes := hashStreamContent(fp, payload)
					if visibleBytes > 0 {
						if firstContentAt.IsZero() {
							firstContentAt = frameAt
						}
						lastContentAt = frameAt
						contentSz += visibleBytes
					}
				}
				observeUsage(payload, s)
				s.tokenObserver.observe(payload)
				if p, c, ok := extractUsage(payload); ok {
					prompt, completion = p, c
				}
				if wall, units, ok := extractMockDiagnostic(payload); ok {
					mockDecodeMS, mockWorkUnits = wall, units
				}
				if s.presentation != nil {
					if presentationAt.IsZero() {
						presentationAt = now()
					}
					s.presentation.frame(s, payload, presentationAt)
				}
				// 解析与散列都放在**所有时间戳之后**：它们只占几十微秒，
				// 放在计时之前会让首 Token 时刻里混进这段开销。
				// 首可见事件和答案指纹共用同一个非空正文判定，
				// 避免缓存回放出现“指纹有正文、TTFT 却缺失”。
			}
		}
		if err != nil {
			if err != io.EOF {
				readErr = err
			}
			break
		}
	}

	s.FirstFrameObserved = !firstFrameAt.IsZero()
	s.FirstContentObserved = !firstContentAt.IsZero()
	if s.FirstFrameObserved {
		s.FirstFrameElapsedNS = firstFrameAt.Sub(start).Nanoseconds()
	}
	if s.FirstContentObserved {
		s.FirstContentElapsedNS = firstContentAt.Sub(start).Nanoseconds()
		s.LastContentElapsedNS = lastContentAt.Sub(start).Nanoseconds()
	}
	s.ResponseComplete = readErr == nil && !invalidJSON && doneCount == 1 && doneDelimited && !dataAfterDone
	end := now()
	s.TotalElapsedNS = end.Sub(start).Nanoseconds()
	s.TotalMS = durationMS(end.Sub(start))
	if !firstFrameAt.IsZero() {
		s.TTFTMS = durationMS(firstFrameAt.Sub(start))
	} else {
		s.TTFTMS = s.TotalMS
	}
	if !firstContentAt.IsZero() {
		visibleElapsed := firstContentAt.Sub(start)
		if visibleElapsed <= 0 {
			s.FirstVisibleTTFTMS = s.TotalMS
			s.FirstVisibleTTFTUpperBound = s.TotalMS > 0
		} else {
			s.FirstVisibleTTFTMS = durationMS(visibleElapsed)
		}
	}

	s.PromptTokens = prompt
	s.CompletionTokens = completion
	if doneCount == 1 && doneDelimited && !dataAfterDone && mockDecodeMS > 0 && mockWorkUnits > 0 && completion == mockWorkUnits {
		s.MockDecodeTPOTMS = mockDecodeMS / float64(mockWorkUnits)
		s.MockDecodeDiagnostic = true
	}
	if contentSz > 0 {
		s.AnswerFingerprint = shortFingerprint(fp)
	}

	// TPOT = (last visible content frame − first visible content frame) /
	// (usage.completion_tokens − 1). Role, finish, and usage-only frames do not
	// move the content-generation endpoint.
	//
	// 只有在拿到 usage 时才计算。拿不到 usage 就用分片数近似是不行的：
	// 分片边界取决于引擎的分块策略，用它算出的 TPOT 跨引擎不可比。
	if completion > 1 && !firstContentAt.IsZero() && !lastContentAt.IsZero() {
		genMS := durationMS(lastContentAt.Sub(firstContentAt))
		if genMS > 0 {
			s.TPOTMS = genMS / float64(completion-1)
		}
	}

	if s.StatusCode != 200 {
		s.Error = "HTTP " + strconv.Itoa(s.StatusCode)
	} else if doneCount == 0 {
		// 缺 [DONE] 说明流被截断，数据不可用。
		s.Error = "流未正常结束（缺少 [DONE]）"
	} else if doneCount != 1 {
		s.Error = "SSE 终止标记数量错误"
	} else if dataAfterDone {
		s.Error = "SSE 终止标记后仍有数据事件"
	} else if !doneDelimited {
		s.Error = "SSE 终止事件缺少空行分隔符"
	}
	if readErr != nil {
		s.TransportError = readErr.Error()
		s.TransportErrorClass = transportClass(readErr)
		s.Error = readErr.Error()
	}
	if invalidJSON {
		s.Error = "invalid JSON SSE event"
	}

}

// extractMockDiagnostic reads only the independent mock_decode_v1 contract.
// Invalid, incomplete, or mismatched diagnostics remain missing observations.
func extractMockDiagnostic(payload []byte) (float64, int, bool) {
	var event struct {
		Diagnostic struct {
			Contract           string  `json:"contract"`
			GenerationComplete bool    `json:"generation_complete"`
			DecodeWallMS       float64 `json:"decode_wall_ms"`
			OutputWorkUnits    int     `json:"output_work_units"`
			OutputWorkUnit     string  `json:"output_work_unit"`
		} `json:"mock_diagnostic"`
	}
	if json.Unmarshal(payload, &event) != nil {
		return 0, 0, false
	}
	d := event.Diagnostic
	if d.Contract != "mock_decode_v1" || !d.GenerationComplete || d.DecodeWallMS <= 0 || d.OutputWorkUnits <= 0 || d.OutputWorkUnit != "mock_output_work_unit" {
		return 0, 0, false
	}
	return d.DecodeWallMS, d.OutputWorkUnits, true
}

// measureWhole 读取完整响应体。
func measureWhole(r io.Reader, s *Sample, start time.Time) {
	data, err := io.ReadAll(io.LimitReader(r, (32<<20)+1))
	end := time.Now()
	s.TotalElapsedNS = end.Sub(start).Nanoseconds()
	s.TotalMS = durationMS(end.Sub(start))
	// 非流式拿不到真实首 Token 时刻，用总耗时作为上界。
	// 这个口径与网关内部的记录保持一致，保证可比。
	s.TTFTMS = s.TotalMS

	if err != nil {
		s.TransportError = err.Error()
		s.TransportErrorClass = transportClass(err)
		s.Error = err.Error()
		return
	}
	if len(data) > 32<<20 {
		s.Error = "response exceeds 32 MiB"
		return
	}
	if !json.Valid(data) {
		s.Error = "invalid JSON response"
		return
	}
	s.ResponseComplete = true
	observeUsage(data, s)
	// 非流式路径的指纹同样是**助手正文**的散列（流式是逐片 delta.content 拼接）。
	// 两条路径各自内部可比：同一份答案必然给出同一个指纹。
	s.AnswerFingerprint = contentFingerprint(data)
	if s.AnswerFingerprint != "" {
		s.FirstContentObserved = true
		s.FirstContentElapsedNS = end.Sub(start).Nanoseconds()
		// Non-streaming APIs reveal the body only after completion; this is the
		// first client-visible instant available to this measurement.
		s.FirstVisibleTTFTMS = s.TotalMS
	}
	if p, c, ok := extractUsage(data); ok {
		s.PromptTokens = p
		s.CompletionTokens = c
	}
	if wall, units, ok := extractMockDiagnostic(data); ok && units == s.CompletionTokens {
		s.MockDecodeTPOTMS = wall / float64(units)
		s.MockDecodeDiagnostic = true
	}
	// 非流式无法测 TPOT：没有逐 Token 的时间信息。
	// 留 0 而不是用 total/completion 近似——那会把 TTFT 也算进生成阶段，
	// 系统性低估 TPOT，写进报告会误导结论。
	if s.StatusCode != 200 {
		s.Error = "HTTP " + strconv.Itoa(s.StatusCode)
	}
}

// extractUsage 从 JSON 中提取 usage。
func extractUsage(data []byte) (prompt, completion int, ok bool) {
	var doc struct {
		Usage *struct {
			PromptTokens     *int `json:"prompt_tokens"`
			CompletionTokens *int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if json.Unmarshal(data, &doc) != nil || doc.Usage == nil || doc.Usage.PromptTokens == nil || doc.Usage.CompletionTokens == nil {
		return 0, 0, false
	}
	p, c := *doc.Usage.PromptTokens, *doc.Usage.CompletionTokens
	if p < 0 || c < 0 {
		return 0, 0, false
	}
	return p, c, true
}

// hashStreamContent 把一条 SSE 载荷里的助手正文写进散列器，返回写入的字节数。
//
// 只认流式分片里的 `choices[].delta.content`；首个只带 role 的 chunk、
// 以及末尾只带 usage 的 chunk 都不贡献内容（返回 0）。
// 解析失败按"没有内容"处理，绝不猜。
func hashStreamContent(h hash.Hash, payload []byte) int {
	if h == nil || !bytes.Contains(payload, []byte(`"delta"`)) {
		return 0
	}
	var chunk struct {
		Choices []struct {
			Delta struct {
				Content string `json:"content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(payload, &chunk); err != nil {
		return 0
	}
	n := 0
	for _, c := range chunk.Choices {
		if c.Delta.Content == "" {
			continue
		}
		_, _ = h.Write([]byte(c.Delta.Content))
		n += len(c.Delta.Content)
	}
	return n
}

// contentFingerprint 从非流式响应体里取助手正文并算指纹。
func contentFingerprint(body []byte) string {
	var doc struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return ""
	}
	h := sha256.New()
	n := 0
	for _, c := range doc.Choices {
		if c.Message.Content == "" {
			continue
		}
		_, _ = h.Write([]byte(c.Message.Content))
		n += len(c.Message.Content)
	}
	if n == 0 {
		return ""
	}
	return shortFingerprint(h)
}

func durationMS(d time.Duration) float64 {
	return float64(d.Nanoseconds()) / 1_000_000.0
}

// shortFingerprint 把散列器的当前状态压成 16 位十六进制字符串。
//
// 取前 8 字节（64 bit）足够区分"同一份答案"与"别人的答案"，
// 又比完整 256 bit 短一半，CSV 里好读。取不到内容时返回空串——
// 空串必须与"指纹不同"区分开：前者是没有响应体，后者是答案不一致。
func shortFingerprint(h hash.Hash) string {
	if h == nil {
		return ""
	}
	sum := h.Sum(nil)
	if len(sum) == 0 {
		return ""
	}
	n := 8
	if len(sum) < n {
		n = len(sum)
	}
	return hex.EncodeToString(sum[:n])
}
