package main

import (
	"bufio"
	"encoding/json"
	"os"
	"regexp"
	"sync"
	"sync/atomic"
	"time"
)

// 实时诊断事件通道（**默认关闭**）。
//
// 为什么需要它
//
// 正式 CSV 是**运行结束时一次性写出的**：压测过程中看不到任何逐请求结果，
// 因此「最后 CSV 里有 37 条连接拒绝」只能证明「发生过」，不能证明
// 「何时发生」。要在一个异常窗口里抓取网关的短时 runtime trace，
// 外部触发器必须**实时**知道具体错误何时产生——这正是 CSV 做不到的事。
//
// 它是什么
//
//   - 一条**独立**的 JSONL 事件流（默认关闭，启用时用 -diagnostic-events 指定路径）；
//   - 只登记两类事件：具体传输错误、长等待候选；
//   - 每条事件带本地请求身份（run_id / index / trace_index）与时间戳；
//   - 输出到独立文件，**不污染**正式 CSV，也不改变任何统计语义。
//
// 它不是什么
//
//   - 不是第二套结果账：成功率、失败率、TTFT/TPOT 仍以 CSV 为准；
//   - 不是 profiler：只写几十行 JSON，不采样调用栈；
//   - 不阻塞请求热路径：热路径只做一次**非阻塞** channel 发送，
//     队列满时丢弃并计数（丢弃必须可见，不能静默）。
//
// 失败可见性
//
//   - 队列溢出 → dropped_total 逐事件递增，并写进关闭时的汇总文件；
//   - 写文件失败 → write_errors 计数，事件流就此中断（不重试掩盖问题）；
//   - 观察延迟 → 每条事件带 observation_unix_ns 与 queue_delay_ms。

const (
	diagEventTransportError = "transport_error"
	diagEventLongWait       = "long_wait_candidate"
)

// diagProcessStart 是进程起点。单调耗时都以它为基准，
// 因此**同进程内**的耗时比较不受墙钟调整影响。
var diagProcessStart = time.Now()

// diagErrorPatterns 是传输错误分类表。
//
// 关键语义：**connectex 本身不等于连接拒绝**。Windows 上 connectex 是
// 一族套接字错误的总称，连接被拒绝只是其中一种（错误文本含
// "actively refused"）。因此分类必须按文本逐项匹配，
// 匹配不上的一律落到 unknown，**不得**猜成拒绝。
//
// 顺序与 tests/tail-opt/diagnose_gateway_runtime.py 的 classify_transport_error
// 保持一致，便于事后复算时逐条交叉核对。
var diagErrorPatterns = []struct {
	name string
	re   *regexp.Regexp
}{
	{"connection_refused", regexp.MustCompile(`(?i)connection refused|actively refused|\brefused\b`)},
	{"connection_reset", regexp.MustCompile(`(?i)connection reset|reset by peer|winsock.*reset`)},
	{"eof", regexp.MustCompile(`(?i)\bEOF\b|unexpected end of file`)},
	{"dial_timeout", regexp.MustCompile(`(?i)dial tcp .*(timeout|timed out)|context deadline exceeded.*dial`)},
	{"read_timeout", regexp.MustCompile(`(?i)(Client\.Timeout|context deadline exceeded)`)},
	{"broken_pipe", regexp.MustCompile(`(?i)broken pipe`)},
	{"connection_closed", regexp.MustCompile(`(?i)connection.*closed|server closed`)},
}

// classifyDiagError 把一条错误文本归入具体类别。
func classifyDiagError(text string) string {
	if text == "" {
		return "empty_error"
	}
	for _, pattern := range diagErrorPatterns {
		if pattern.re.MatchString(text) {
			return pattern.name
		}
	}
	return "unknown"
}

// diagEvent 是一条实时诊断事件。
type diagEvent struct {
	// Event 是事件类型：transport_error / long_wait_candidate。
	Event string `json:"event"`
	// Class 是传输错误的具体类别（仅 transport_error 有值）。
	Class string `json:"class,omitempty"`
	// RunID / Index / TraceIndex 是本地请求身份，与 CSV 的身份口径一致。
	RunID      string `json:"run_id"`
	Index      int    `json:"index"`
	TraceIndex int    `json:"trace_index"`
	// Warmup 标记该事件来自预热阶段。预热请求不进入正式计量账，
	// 因此事件流必须能把它与正式请求区分开（正式轮里预热是**另一次**
	// 进程调用，不带本通道；这个标记用于兜底）。
	Warmup bool `json:"warmup"`
	// Error 是原始错误文本（已截断）。它是事后复算分类的唯一依据。
	Error string `json:"error,omitempty"`

	// EventUnixNS 是检测时刻的墙钟（跨进程可比的唯一量，但受墙钟精度限制）。
	EventUnixNS int64 `json:"event_unix_ns"`
	// EventElapsedNS 是检测时刻相对进程起点的**单调**耗时（同进程可比）。
	EventElapsedNS int64 `json:"event_elapsed_ns"`
	// ObservationUnixNS 是写入事件流时的墙钟。
	ObservationUnixNS int64 `json:"observation_unix_ns"`
	// QueueDelayMS 是观察延迟（毫秒）。
	QueueDelayMS float64 `json:"queue_delay_ms"`
	// DroppedTotal 是截至本条事件为止被丢弃的事件数（队列溢出）。
	DroppedTotal uint64 `json:"dropped_total"`

	// WroteElapsedNS / FirstByteElapsedNS / ElapsedNS 是请求内相对时刻（纳秒）。
	WroteElapsedNS     int64 `json:"wrote_elapsed_ns,omitempty"`
	FirstByteElapsedNS int64 `json:"first_byte_elapsed_ns,omitempty"`
	ElapsedNS          int64 `json:"elapsed_ns,omitempty"`
}

// diagSink 是诊断事件通道。
type diagSink struct {
	queue   chan diagEvent
	file    *os.File
	writer  *bufio.Writer
	encoder *json.Encoder

	mu   sync.Mutex
	err  error
	done bool

	dropped   atomic.Uint64
	written   atomic.Uint64
	writeFail atomic.Uint64
	maxDelay  atomic.Int64

	stop     chan struct{}
	finished chan struct{}
	watchdog *diagWatchdog
	path     string
}

// newDiagSink 打开诊断事件文件并启动写出协程。
//
// longWait <= 0 表示不启用长等待候选检测（只登记传输错误）。
func newDiagSink(path string, longWait time.Duration) (*diagSink, error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	sink := &diagSink{
		// 队列有界：突发异常时宁可丢事件（并计数）也不能阻塞请求热路径。
		queue:    make(chan diagEvent, 4096),
		file:     file,
		writer:   bufio.NewWriterSize(file, 32*1024),
		stop:     make(chan struct{}),
		finished: make(chan struct{}),
		path:     path,
	}
	sink.encoder = json.NewEncoder(sink.writer)
	if longWait > 0 {
		sink.watchdog = newDiagWatchdog(sink, longWait)
	}
	go sink.run()
	return sink, nil
}

// emit 登记一条事件。**永不阻塞**：队列满时丢弃并计数。
func (s *diagSink) emit(event diagEvent) {
	if s == nil {
		return
	}
	select {
	case s.queue <- event:
	default:
		s.dropped.Add(1)
	}
}

// run 是写出协程：逐条编码、逐条 flush。
//
// 逐条 flush 是刻意的：外部触发器要**实时**看到事件，
// 批量 flush 会把观察延迟拉长到批大小。
func (s *diagSink) run() {
	defer close(s.finished)
	for {
		select {
		case <-s.stop:
			for {
				select {
				case event := <-s.queue:
					s.writeEvent(event)
					continue
				default:
				}
				break
			}
			return
		case event := <-s.queue:
			s.writeEvent(event)
		}
	}
}

// writeEvent 写出一条事件并累计统计。
func (s *diagSink) writeEvent(event diagEvent) {
	now := time.Now()
	event.ObservationUnixNS = now.UnixNano()
	event.QueueDelayMS = float64(event.ObservationUnixNS-event.EventUnixNS) / 1e6
	event.DroppedTotal = s.dropped.Load()
	s.mu.Lock()
	if s.err == nil {
		if err := s.encoder.Encode(&event); err != nil {
			s.err = err
			s.writeFail.Add(1)
		} else if err := s.writer.Flush(); err != nil {
			s.err = err
			s.writeFail.Add(1)
		}
	}
	s.mu.Unlock()
	if s.err == nil {
		s.written.Add(1)
		if delay := event.ObservationUnixNS - event.EventUnixNS; delay > s.maxDelay.Load() {
			s.maxDelay.Store(delay)
		}
	}
}

// failure 返回写出过程中的错误（如果有）。
func (s *diagSink) failure() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// summary 是关闭时写出的通道汇总。
type diagSummary struct {
	Path              string  `json:"path"`
	EventsWritten     uint64  `json:"events_written"`
	EventsDropped     uint64  `json:"events_dropped"`
	WriteErrors       uint64  `json:"write_errors"`
	MaxQueueDelayMS   float64 `json:"max_queue_delay_ms"`
	LongWaitThreshold int64   `json:"long_wait_threshold_ms"`
	ClosedUnixNS      int64   `json:"closed_unix_ns"`
	WriteError        string  `json:"write_error,omitempty"`
}

// close 停止通道、排空队列并写出汇总文件。
func (s *diagSink) close() {
	if s == nil {
		return
	}
	if s.watchdog != nil {
		s.watchdog.shutdown()
	}
	close(s.stop)
	<-s.finished
	s.mu.Lock()
	flushErr := s.writer.Flush()
	if s.err == nil {
		s.err = flushErr
	}
	closeErr := s.file.Close()
	if s.err == nil {
		s.err = closeErr
	}
	s.mu.Unlock()
	summary := diagSummary{
		Path:            s.path,
		EventsWritten:   s.written.Load(),
		EventsDropped:   s.dropped.Load(),
		WriteErrors:     s.writeFail.Load(),
		MaxQueueDelayMS: float64(s.maxDelay.Load()) / 1e6,
		ClosedUnixNS:    time.Now().UnixNano(),
	}
	if s.watchdog != nil {
		summary.LongWaitThreshold = s.watchdog.threshold.Milliseconds()
	}
	if s.err != nil {
		summary.WriteError = s.err.Error()
	}
	if closeErr != nil && summary.WriteError == "" {
		summary.WriteError = closeErr.Error()
	}
	data, err := json.MarshalIndent(summary, "", "  ")
	if err == nil {
		err = os.WriteFile(s.path+".summary.json", data, 0o600)
	}
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
}

// ---------------------------------------------------------------------------
// 长等待候选看门狗
// ---------------------------------------------------------------------------

// diagEntry 是一条在途请求的看门狗登记。
type diagEntry struct {
	runID      string
	index      int
	traceIndex int
	warmup     bool
	wroteAt    time.Time
	emitted    bool
}

// diagWatchdog 检测「请求写完之后迟迟收不到首字节」的候选。
//
// 语义（与既有冻结判据一致，但只是**实时候选**）：
//
//	请求写完 → 仍未收到首字节 → 达到阈值
//
// 触发候选时**不断言**这就是最终异常：最终判定仍需运行结束后按完整判据
// 核对（同请求唯一且有序的写入/首字节事件，写完→首字节 ≥10000ms，
// 且客户端 TTFT 减 handler TTFT ≥1000ms）。
type diagWatchdog struct {
	mu        sync.Mutex
	entries   map[int64]*diagEntry
	threshold time.Duration
	sink      *diagSink

	stop     chan struct{}
	finished chan struct{}
}

// newDiagWatchdog 启动看门狗协程。
func newDiagWatchdog(sink *diagSink, threshold time.Duration) *diagWatchdog {
	watchdog := &diagWatchdog{
		entries:   map[int64]*diagEntry{},
		threshold: threshold,
		sink:      sink,
		stop:      make(chan struct{}),
		finished:  make(chan struct{}),
	}
	go watchdog.run()
	return watchdog
}

// register 登记一条「已写完、尚未收到首字节」的请求。
func (w *diagWatchdog) register(key int64, entry *diagEntry) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.entries[key] = entry
	w.mu.Unlock()
}

// unregister 注销一条请求（收到首字节或请求结束时调用）。
func (w *diagWatchdog) unregister(key int64) {
	if w == nil {
		return
	}
	w.mu.Lock()
	delete(w.entries, key)
	w.mu.Unlock()
}

// run 周期性检查在途登记，登记长等待候选。
func (w *diagWatchdog) run() {
	defer close(w.finished)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-w.stop:
			return
		case <-ticker.C:
			w.check()
		}
	}
}

// check 扫描登记并为超阈值的请求登记一次候选（去重：每请求只登记一次）。
func (w *diagWatchdog) check() {
	now := time.Now()
	var candidates []diagEvent
	w.mu.Lock()
	for key, entry := range w.entries {
		if entry.emitted {
			continue
		}
		elapsed := now.Sub(entry.wroteAt)
		if elapsed < w.threshold {
			continue
		}
		entry.emitted = true
		candidates = append(candidates, diagEvent{
			Event:          diagEventLongWait,
			Class:          "long_wait_candidate",
			RunID:          entry.runID,
			Index:          entry.index,
			TraceIndex:     entry.traceIndex,
			Warmup:         entry.warmup,
			EventUnixNS:    now.UnixNano(),
			EventElapsedNS: now.Sub(diagProcessStart).Nanoseconds(),
			ElapsedNS:      elapsed.Nanoseconds(),
			WroteElapsedNS: 0,
		})
		delete(w.entries, key)
	}
	w.mu.Unlock()
	for _, candidate := range candidates {
		w.sink.emit(candidate)
	}
}

// shutdown 停止看门狗。
func (w *diagWatchdog) shutdown() {
	if w == nil {
		return
	}
	close(w.stop)
	<-w.finished
}

// ---------------------------------------------------------------------------
// 单请求诊断上下文
// ---------------------------------------------------------------------------

// diagRequest 是一条请求的诊断上下文。
//
// 它挂在 Sample 上（而不是全局表）上，因此身份（run_id / index / trace_index）
// 与该请求在 CSV 里的身份**逐字一致**，不存在第二套编号。
type diagRequest struct {
	sink       *diagSink
	watchdog   *diagWatchdog
	key        int64
	runID      string
	index      int
	traceIndex int
	warmup     bool

	mu             sync.Mutex
	wroteAt        time.Time
	wroteElapsedNS int64
	firstByteSeen  bool
}

// newDiagRequest 为一条请求建立诊断上下文。
func newDiagRequest(sink *diagSink, runID string, index, traceIndex int, warmup bool) *diagRequest {
	if sink == nil {
		return nil
	}
	return &diagRequest{
		sink:       sink,
		watchdog:   sink.watchdog,
		key:        int64(index),
		runID:      runID,
		index:      index,
		traceIndex: traceIndex,
		warmup:     warmup,
	}
}

// onWrote 在请求写完后调用：登记看门狗候选。
func (d *diagRequest) onWrote(elapsedNS int64) {
	if d == nil {
		return
	}
	d.mu.Lock()
	if !d.wroteAt.IsZero() {
		d.mu.Unlock()
		return
	}
	d.wroteAt = time.Now()
	d.wroteElapsedNS = elapsedNS
	wroteAt := d.wroteAt
	d.mu.Unlock()
	d.watchdog.register(d.key, &diagEntry{
		runID: d.runID, index: d.index, traceIndex: d.traceIndex, warmup: d.warmup, wroteAt: wroteAt,
	})
}

// onFirstByte 在收到首字节时调用：注销候选登记。
func (d *diagRequest) onFirstByte() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.firstByteSeen = true
	d.mu.Unlock()
	d.watchdog.unregister(d.key)
}

// transportError 登记一次具体传输错误。
func (d *diagRequest) transportError(text string, elapsedNS int64) {
	if d == nil {
		return
	}
	now := time.Now()
	d.sink.emit(diagEvent{
		Event:          diagEventTransportError,
		Class:          classifyDiagError(text),
		RunID:          d.runID,
		Index:          d.index,
		TraceIndex:     d.traceIndex,
		Warmup:         d.warmup,
		Error:          truncateDiagText(text),
		EventUnixNS:    now.UnixNano(),
		EventElapsedNS: now.Sub(diagProcessStart).Nanoseconds(),
		ElapsedNS:      elapsedNS,
	})
}

// finish 在请求结束时调用：注销候选登记。
func (d *diagRequest) finish() {
	if d == nil {
		return
	}
	d.watchdog.unregister(d.key)
}

// truncateDiagText 截断超长错误文本，避免事件文件被单条撑大。
func truncateDiagText(text string) string {
	const limit = 512
	if len(text) <= limit {
		return text
	}
	return text[:limit] + "...[truncated]"
}
