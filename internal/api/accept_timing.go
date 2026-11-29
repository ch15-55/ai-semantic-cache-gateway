// --- 模块边界声明 ---
// 模块 ID：M11（接入层）
// 职责：HTTP 接入、请求级分段归因、以及本文件描述的「Accept 之前」入口观测。
// 允许修改：internal/api/ 下属于接入层的文件。
// 禁止修改：internal/config（M0）、internal/metrics（M2）、cmd/gateway（M12）、config/*.yaml（M0）。
// 接口文档：docs/interfaces/api.md
// 改接口时必须同步：docs/interfaces/api.md 的「对外接口」与「变更记录」。
//
// 本文件提供的是**观测层**，不是修复：它只测量三段**可观测窗口**——
// 「本次 Accept() 调用历时」「相邻两次 Accept 返回取样之间的间隔」
// 「Accept 返回取样到 Serve 接收循环调用 ConnContext 之间的间隔」——
// 不改变任何排队、调度或转发行为。
//
// 重要边界（依据当前被测工具链 Go 1.27 的 net/http 源码核对）：
//   - net/http 的 Serve 接收循环里，ConnContext 是在 Accept 返回之后
//     **同步**调用的，位于 newConn / StateNew / go c.serve 之前。
//     因此「Accept 返回 → ConnContext」这一段**不含**连接 goroutine
//     的启动或调度等待。
//   - 「连接 goroutine 的调度等待」在当前打点下**无法直接测量**，
//     任何声称测到它的说法都不成立。

package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// acceptSample 是**一次连接**在 Accept 侧的观测。
//
// 三个量的口径必须分开看，混在一起就会得出错误结论：
//
//   - waitNS：本次 Accept() 调用在本包装层测得的**调用历时**。
//     它可能同时包含：等待连接到达、系统调用返回延迟，以及本 goroutine
//     被调度走的因素。因此 wait 大**不能**单独断言「连接尚未到达」，
//     wait 小也**不能**断言「连接早就在内核队列里」。
//   - gapNS：上一次 Accept 返回取样时刻到本次 Accept 返回取样时刻之间的间隔。
//     它只是**相邻两次 Accept 返回之间**的时间差，单凭它无法区分
//     「应用自身繁忙」与「内核队列积压」。
//   - acceptedAt：Accept 返回的时刻。它与 ConnContext 时刻之间只隔着
//     Serve 接收循环里同步调用 ConnContext 的那一小段（见 ingress_timing.go），
//     **不含**连接 goroutine 的启动或调度等待。
type acceptSample struct {
	acceptedAt time.Time
	waitNS     int64
	gapNS      int64
}

// acceptRing 是有界的整数样本环形缓冲，用于分位数聚合。
type acceptRing struct {
	mu    sync.Mutex
	buf   []int64
	next  int
	full  bool
	count int64
	max   int64
	sum   int64
}

func newAcceptRing(capacity int) *acceptRing {
	if capacity <= 0 {
		capacity = 1
	}
	return &acceptRing{buf: make([]int64, capacity)}
}

func (r *acceptRing) add(v int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buf[r.next] = v
	r.next = (r.next + 1) % len(r.buf)
	if r.next == 0 {
		r.full = true
	}
	r.count++
	r.sum += v
	if v > r.max {
		r.max = v
	}
}

// snapshot 给出该环的分位数视图（纳秒）。
func (r *acceptRing) snapshot() map[string]any {
	if r == nil {
		return map[string]any{"count": 0}
	}
	r.mu.Lock()
	n := r.next
	if r.full {
		n = len(r.buf)
	}
	values := make([]int64, n)
	copy(values, r.buf[:n])
	count, sum, max := r.count, r.sum, r.max
	r.mu.Unlock()

	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	out := map[string]any{
		"count": count,
		"max":   max,
	}
	if count == 0 {
		return out
	}
	out["mean"] = float64(sum) / float64(count)
	out["p50"] = percentileOf(values, 0.50)
	out["p90"] = percentileOf(values, 0.90)
	out["p99"] = percentileOf(values, 0.99)
	return out
}

// percentileOf 返回已排序样本中的分位数（线性插值）。
func percentileOf(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 1 {
		return sorted[len(sorted)-1]
	}
	pos := p * float64(len(sorted)-1)
	lo := int(pos)
	hi := lo + 1
	if hi >= len(sorted) {
		return sorted[len(sorted)-1]
	}
	frac := pos - float64(lo)
	return int64(float64(sorted[lo])*(1-frac) + float64(sorted[hi])*frac)
}

// AcceptTiming 是 Accept 前窗口观测器。
//
// 由 M11 构造（依据 M0 的配置），由 M12 装配到监听器上。
// 关闭时根本不会被创建，因此默认路径逐位不变。
type AcceptTiming struct {
	capacity        int
	backlogInterval time.Duration

	mu          sync.Mutex
	accepts     int64
	listenAddr  string
	backlogMax  int
	backlogLast int
	backlogSeen int64
	backlogOK   bool

	waits     *acceptRing
	gaps      *acceptRing
	toConnCtx *acceptRing
}

// NewAcceptTiming 构造观测器。
//
// capacity 是每类样本的环形缓冲大小；backlogInterval 为 0 表示不采样内核队列深度。
func NewAcceptTiming(capacity int, backlogInterval time.Duration) *AcceptTiming {
	return &AcceptTiming{
		capacity:        capacity,
		backlogInterval: backlogInterval,
		waits:           newAcceptRing(capacity),
		gaps:            newAcceptRing(capacity),
		toConnCtx:       newAcceptRing(capacity),
	}
}

// recordAccept 记录一次 Accept 返回。
func (t *AcceptTiming) recordAccept(sample *acceptSample) {
	if t == nil || sample == nil {
		return
	}
	t.mu.Lock()
	t.accepts++
	t.mu.Unlock()
	t.waits.add(sample.waitNS)
	t.gaps.add(sample.gapNS)
}

// recordConnContext 记录 Accept 返回到 ConnContext 被调用之间的间隔。
func (t *AcceptTiming) recordConnContext(delayNS int64) {
	if t == nil {
		return
	}
	t.toConnCtx.add(delayNS)
}

// Wrap 把监听器包上观测层。
//
// 包装后每次 Accept 会额外记录三个时间点与两个时长，
// 并给返回的连接套一层 acceptTimedConn，供 ConnContext 取用。
//
// keepalive：本包装层**不再**显式设置 TCP keepalive。
// 依据当前被测工具链 Go 1.27 的 net/http 源码核对：
// (*Server).ListenAndServe 内部只是 net.Listen("tcp", addr) + s.Serve(ln)，
// 已经没有 tcpKeepAliveListener，也不存在「3 分钟周期」这回事；
// keepalive 完全由 net.Listen 的默认 ListenConfig 建立
// （KeepAlive=0 → Enable=true、Idle 15s / Interval 15s / Count 9）。
// 显式设置反而会让「开启观测」把传输层参数改成与默认路径不同的值。
//
// 观测开启**不是零扰动**：每条连接会多若干次 time.Now() 取样、
// 环形缓冲加锁，以及 ConnContext / ConnState 钩子调用。
func (t *AcceptTiming) Wrap(l net.Listener) net.Listener {
	if t == nil || l == nil {
		return l
	}
	t.mu.Lock()
	t.listenAddr = l.Addr().String()
	t.mu.Unlock()
	return &acceptTimingListener{Listener: l, timing: t}
}

// Start 启动内核 accept 队列深度采样。
//
// 采样只在支持的平台（Linux）生效；其它平台会明确报告「不支持」，
// 而不是静默给出 0——0 与「队列真的是空的」必须能区分开。
func (t *AcceptTiming) Start(ctx context.Context) {
	if t == nil || t.backlogInterval <= 0 {
		return
	}
	go func() {
		ticker := time.NewTicker(t.backlogInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				t.sampleBacklog()
			}
		}
	}()
}

// sampleBacklog 采一次内核 accept 队列深度。
func (t *AcceptTiming) sampleBacklog() {
	if t == nil {
		return
	}
	t.mu.Lock()
	addr := t.listenAddr
	t.mu.Unlock()
	depth, ok, err := kernelAcceptQueueDepth(addr)
	if err != nil || !ok {
		return
	}
	t.mu.Lock()
	t.backlogSeen++
	t.backlogOK = true
	t.backlogLast = depth
	if depth > t.backlogMax {
		t.backlogMax = depth
	}
	t.mu.Unlock()
}

// Snapshot 给出聚合视图。
func (t *AcceptTiming) Snapshot() map[string]any {
	if t == nil {
		return map[string]any{"enabled": false}
	}
	t.mu.Lock()
	accepts := t.accepts
	addr := t.listenAddr
	maxDepth, lastDepth, seen, ok := t.backlogMax, t.backlogLast, t.backlogSeen, t.backlogOK
	t.mu.Unlock()

	backlog := map[string]any{
		"supported": kernelAcceptQueueSupported(),
		"samples":   seen,
	}
	if ok {
		backlog["max"] = maxDepth
		backlog["last"] = lastDepth
	} else {
		backlog["max"] = nil
		backlog["last"] = nil
		backlog["note"] = "尚无有效采样：目标平台不支持，或采样间隔为 0"
	}

	return map[string]any{
		"enabled":              true,
		"listen_addr":          addr,
		"accepts":              accepts,
		"accept_wait_ns":       t.waits.snapshot(),
		"accept_gap_ns":        t.gaps.snapshot(),
		"accept_to_connctx_ns": t.toConnCtx.snapshot(),
		"kernel_accept_queue":  backlog,
		"semantics": map[string]string{
			"accept_wait_ns":       "本次 Accept() 调用在包装层测得的历时：可能含等待连接到达、系统调用返回与调度因素；不能仅凭它大就断言「连接尚未到达」",
			"accept_gap_ns":        "相邻两次 Accept 返回取样时刻之间的间隔；单凭它无法区分「应用繁忙」与「内核队列积压」",
			"accept_to_connctx_ns": "Accept 返回取样时刻 → Serve 接收循环同步调用 ConnContext 的间隔；不含连接 goroutine 的启动或调度等待",
			"kernel_accept_queue":  "内核 accept 队列深度（Linux 读 /proc/net/tcp；不支持的平台为 null）",
			"residency":            "客户端 connection_established_unix_ns（Dial 成功返回后的取样时刻）→ 本机 gateway_accept_return_unix_ns（Accept 返回取样时刻）的跨进程墙钟差：仅是辅助代理量，不是内核队列驻留时间的直接测量，也不保证非负",
		},
	}
}

// acceptTimingListener 包装 net.Listener。
type acceptTimingListener struct {
	net.Listener
	timing *AcceptTiming

	mu         sync.Mutex
	lastReturn time.Time
}

// Accept 接受一个连接并记录 Accept 侧的窗口。
func (l *acceptTimingListener) Accept() (net.Conn, error) {
	begin := time.Now()
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	end := time.Now()
	wait := end.Sub(begin)

	l.mu.Lock()
	gap := time.Duration(0)
	if !l.lastReturn.IsZero() {
		gap = end.Sub(l.lastReturn)
	}
	l.lastReturn = end
	l.mu.Unlock()

	// 不在这里设置 TCP keepalive：Go 1.27 的 net/http 已经没有
	// tcpKeepAliveListener，ListenAndServe 与 net.Listen+Serve 走的是同一条
	// 默认 keepalive 路径（Idle 15s / Interval 15s / Count 9）。
	// 显式改写会制造「开启观测即改变传输层参数」的可比对性差异。

	sample := &acceptSample{acceptedAt: end, waitNS: wait.Nanoseconds(), gapNS: gap.Nanoseconds()}
	l.timing.recordAccept(sample)
	return &acceptTimedConn{Conn: conn, timing: l.timing, sample: sample}, nil
}

// closeWriterConn 是 net/http 关闭连接时依赖的可选接口。
//
// net/http 的 (*conn).closeWriteAndWait 会做 c.rwc.(closeWriter) 断言，
// 断言成功才发 FIN 半关闭，避免客户端收到 RST 而丢掉已发出的响应体。
type closeWriterConn interface {
	CloseWrite() error
}

// acceptTimedConn 是带 Accept 侧观测信息的连接。
//
// 读写、关闭、地址、deadline 全部直接落到内层连接。
// 此外**转发**两个 net/http 服务端调用链实际依赖的可选接口：
//
//   - closeWriter（CloseWrite）：见上。包装层不转发就会让断言静默失败，
//     关闭语义从「FIN 半关闭」退化为「直接 RST」。
//   - io.ReaderFrom：net/http 的 (*response).ReadFrom 用它走 splice/sendfile
//     路径；包装层不转发只会退化成 io.CopyBuffer。
//
// TLS 相关断言（*tls.Conn / connectionStater / handshakeContexter）**不**转发：
// 本网关当前是明文 TCP 部署（配置里没有 TLS 项），这些断言没有调用方；
// 凭空转发反而会声称一条不存在的 TLS 能力。
type acceptTimedConn struct {
	net.Conn
	timing *AcceptTiming
	sample *acceptSample
}

// CloseWrite 转发内层连接的半关闭能力。
func (c *acceptTimedConn) CloseWrite() error {
	if cw, ok := c.Conn.(closeWriterConn); ok {
		return cw.CloseWrite()
	}
	return errors.New("api: 内层连接不支持 CloseWrite")
}

// ReadFrom 转发内层连接的 io.ReaderFrom 能力。
func (c *acceptTimedConn) ReadFrom(r io.Reader) (int64, error) {
	if rf, ok := c.Conn.(io.ReaderFrom); ok {
		return rf.ReadFrom(r)
	}
	// 内层没有 ReaderFrom 时退化成普通拷贝。
	// 用 writerOnly 包一层，避免 io.Copy 回头再命中本方法的 ReaderFrom 造成递归。
	return io.Copy(writerOnly{c.Conn}, r)
}

// writerOnly 隐藏 io.Writer 上可选的 ReadFrom 方法（与 net/http 同名技巧）。
type writerOnly struct {
	io.Writer
}

// handleAcceptTiming 暴露 Accept 前窗口的聚合视图。
//
// 路径与其它 /debug/* 一致，复用同一套鉴权。
// 只含时长与计数，不含任何请求内容、连接标识或凭据。
func (s *Server) handleAcceptTiming(w http.ResponseWriter, r *http.Request) {
	if err := s.authorize(r); err != nil {
		WriteError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	writeJSON(w, s.acceptTiming.Snapshot())
}

// ---------------------------------------------------------------- 内核队列探针

// kernelAcceptQueueSupported 报告当前平台是否支持读取内核 accept 队列深度。
func kernelAcceptQueueSupported() bool {
	return procNetTCPAvailable()
}

// kernelAcceptQueueDepth 返回监听地址对应的内核 accept 队列深度。
//
// ok=false 表示**没有取到**（不支持、地址不匹配、文件读不到），
// 与「取到了且队列确实是空的（depth=0）」是两回事。
func kernelAcceptQueueDepth(listenAddr string) (int, bool, error) {
	if listenAddr == "" {
		return 0, false, nil
	}
	return procNetTCPListenQueue(listenAddr)
}

// procNetTCPAvailable 报告 /proc/net/tcp 是否可用于读取队列深度。
func procNetTCPAvailable() bool {
	if _, err := os.Stat("/proc/net/tcp"); err != nil {
		return false
	}
	return true
}

// procNetTCPListenQueue 从 /proc/net/tcp{,6} 里读出监听地址的 accept 队列深度。
func procNetTCPListenQueue(listenAddr string) (int, bool, error) {
	tcpAddr, err := net.ResolveTCPAddr("tcp", listenAddr)
	if err != nil {
		return 0, false, err
	}
	port := tcpAddr.Port
	ip4 := tcpAddr.IP.To4()

	if ip4 != nil {
		local := procIPv4Hex(ip4) + ":" + strconv.FormatInt(int64(port), 16)
		depth, found, err := parseProcNetTCPQueue("/proc/net/tcp", local)
		if err != nil || !found {
			return depth, found, err
		}
		return depth, true, nil
	}
	if tcpAddr.IP == nil {
		// 通配地址（0.0.0.0 / ::）按 v4 族处理。
		local := procIPv4Hex(net.IPv4zero.To4()) + ":" + strconv.FormatInt(int64(port), 16)
		return parseProcNetTCPQueue("/proc/net/tcp", local)
	}
	local := procIPv6Hex(tcpAddr.IP) + ":" + strconv.FormatInt(int64(port), 16)
	return parseProcNetTCPQueue("/proc/net/tcp6", local)
}

// procIPv4Hex 把 IPv4 地址转成 /proc/net/tcp 的十六进制写法（小端）。
func procIPv4Hex(ip net.IP) string {
	b := ip.To4()
	if b == nil {
		return ""
	}
	return fmt.Sprintf("%02X%02X%02X%02X", b[3], b[2], b[1], b[0])
}

// procIPv6Hex 把 IPv6 地址转成 /proc/net/tcp6 的十六进制写法。
func procIPv6Hex(ip net.IP) string {
	b := ip.To16()
	if b == nil {
		return ""
	}
	var sb strings.Builder
	for i := 0; i < 4; i++ {
		word := uint32(b[i*4]) | uint32(b[i*4+1])<<8 | uint32(b[i*4+2])<<16 | uint32(b[i*4+3])<<24
		sb.WriteString(fmt.Sprintf("%08X", word))
	}
	return sb.String()
}

// parseProcNetTCPQueue 从 /proc/net/tcp 文本中解析出指定本地地址的
// LISTEN 套接字的 accept 队列深度。
//
// /proc/net/tcp 的每行形如：
//
//	sl local_address rem_address st tx_queue:rx_queue ...
//
// 对 LISTEN 套接字，rx_queue 就是「已建立但还没被应用 Accept 走」的连接数，
// 也就是 accept 队列深度；tx_queue 恒为 0。
func parseProcNetTCPQueue(path, localHex string) (int, bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, false, err
	}
	defer f.Close()
	return parseProcNetTCPQueueFrom(f, localHex)
}

// parseProcNetTCPQueueFrom 是可单测的纯解析函数。
func parseProcNetTCPQueueFrom(r io.Reader, localHex string) (int, bool, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return 0, false, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 5 {
			continue
		}
		if fields[0] != "sl:" && !strings.HasSuffix(fields[0], ":") {
			continue
		}
		if fields[1] != localHex {
			continue
		}
		if fields[3] != "0A" { // 0A = TCP_LISTEN
			continue
		}
		queues := strings.Split(fields[4], ":")
		if len(queues) != 2 {
			continue
		}
		depth, err := strconv.ParseInt(queues[1], 16, 64)
		if err != nil {
			continue
		}
		return int(depth), true, nil
	}
	return 0, false, nil
}
