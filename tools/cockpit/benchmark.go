package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type jobPoint struct {
	Time     time.Time `json:"time"`
	Phase    string    `json:"phase"`
	RPS      float64   `json:"rps"`
	InFlight int64     `json:"in_flight"`
	TTFT     *float64  `json:"ttft_p99_ms"`
	TPOT     *float64  `json:"mean_tpot_ms"`
}

type jobView struct {
	ID           string      `json:"id,omitempty"`
	Status       string      `json:"status"`
	Phase        string      `json:"phase,omitempty"`
	PhaseStarted time.Time   `json:"phase_started,omitempty"`
	PhaseSeconds int         `json:"phase_seconds,omitempty"`
	Offered      int64       `json:"offered"`
	Completed    int64       `json:"completed"`
	Dropped      int64       `json:"client_dropped"`
	InFlight     int64       `json:"in_flight"`
	Series       []jobPoint  `json:"series"`
	Result       *runSummary `json:"result,omitempty"`
}

type job struct {
	id     string
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	view   jobView
}

func (j *job) snapshot() jobView {
	j.mu.Lock()
	defer j.mu.Unlock()
	v := j.view
	v.Series = append([]jobPoint{}, v.Series...)
	return v
}

func (j *job) phase(name string, seconds int) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.view.Phase, j.view.PhaseStarted, j.view.PhaseSeconds = name, time.Now(), seconds
	j.view.Offered, j.view.Completed, j.view.Dropped, j.view.InFlight = 0, 0, 0, 0
}

type jobState struct {
	mu      sync.Mutex
	current *job
}

func (s *jobState) active() *job {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current == nil {
		return nil
	}
	select {
	case <-s.current.done:
		return nil
	default:
		return s.current
	}
}

func (s *jobState) view() jobView {
	s.mu.Lock()
	j := s.current
	s.mu.Unlock()
	if j == nil {
		return jobView{Status: "idle"}
	}
	return j.snapshot()
}

func (a *app) startBenchmark(w http.ResponseWriter, r *http.Request) {
	in := newBenchmarkInput()
	if !readInput(w, r, &in) || !a.idle(w) {
		return
	}
	defer a.ops.Unlock()
	s := a.siteView()
	if err := in.validate(s); err != nil {
		problem(w, 400, err.Error())
		return
	}
	work, err := loadWorkload(a.root, s.Model, in)
	if err != nil {
		problem(w, 400, err.Error())
		return
	}
	salt := make([]byte, 5)
	if _, err := rand.Read(salt); err != nil {
		problem(w, 500, "无法生成运行编号")
		return
	}
	id := time.Now().UTC().Format("20060102T150405") + "-" + hex.EncodeToString(salt)
	dir := filepath.Join(a.runs, id)
	if os.Mkdir(dir, 0700) != nil {
		problem(w, 500, "无法创建压测归档")
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	j := &job{id: id, ctx: ctx, cancel: cancel, done: make(chan struct{}), view: jobView{ID: id, Status: "running", Phase: "准备"}}
	a.jobs.mu.Lock()
	a.jobs.current = j
	a.jobs.mu.Unlock()
	go a.execute(j, s, in, work, dir)
	httpJSON(w, 202, j.snapshot())
}

func (a *app) stopBenchmark(w http.ResponseWriter, r *http.Request) {
	j := a.jobs.active()
	if j == nil {
		problem(w, 409, "当前没有运行中的压测")
		return
	}
	j.mu.Lock()
	j.view.Status = "stopping"
	j.mu.Unlock()
	j.cancel()
	httpJSON(w, 202, j.snapshot())
}

type observation struct {
	Arm           string   `json:"arm"`
	Warmup        bool     `json:"warmup"`
	Sequence      int      `json:"sequence"`
	ID            string   `json:"id"`
	Kind          string   `json:"kind"`
	PayloadSHA    string   `json:"payload_sha256"`
	Replica       string   `json:"replica,omitempty"`
	LagMS         *float64 `json:"dispatch_lag_ms"`
	Expectation   *bool    `json:"answer_correct"`
	UnexpectedHit bool     `json:"unexpected_cache_hit"`
	streamSample
}

type distribution struct {
	N    int      `json:"n"`
	P50  *float64 `json:"p50"`
	P95  *float64 `json:"p95"`
	P99  *float64 `json:"p99"`
	Mean *float64 `json:"mean"`
}

func distributionOf(v []float64) distribution {
	d := distribution{N: len(v)}
	if len(v) == 0 {
		return d
	}
	sort.Float64s(v)
	var sum float64
	for _, x := range v {
		sum += x
	}
	p := func(q float64) *float64 { return finite(v[max(0, int(math.Ceil(q*float64(len(v))))-1)]) }
	d.P50, d.P95, d.P99, d.Mean = p(.50), p(.95), p(.99), finite(sum/float64(len(v)))
	return d
}

type armSummary struct {
	Name            string         `json:"name"`
	Concurrency     int            `json:"concurrency"`
	IssueSeconds    float64        `json:"issue_seconds"`
	DrainSeconds    float64        `json:"drain_seconds"`
	Planned         int            `json:"planned,omitempty"`
	Offered         int            `json:"offered"`
	Success         int            `json:"success"`
	Dropped         int            `json:"client_dropped"`
	Failures        int            `json:"failed"`
	ExpectedChecked int            `json:"expected_checked"`
	WrongAnswers    int            `json:"wrong_answers"`
	BadHits         int            `json:"unexpected_hits"`
	DrainTimedOut   bool           `json:"drain_timed_out"`
	RPS             float64        `json:"rps"`
	TTFT            distribution   `json:"ttft_ms"`
	TPOT            distribution   `json:"tpot_ms_per_token"`
	DispatchLag     distribution   `json:"dispatch_lag_ms"`
	Excluded        map[string]int `json:"tpot_exclusions"`
	Layers          map[string]int `json:"cache_layers"`
}

type target struct{ id, url, key string }

func directTargets(s siteSettings) []target {
	out := make([]target, 0, len(s.Origins))
	for _, n := range s.Origins {
		out = append(out, target{n.ID, n.URL, s.DirectKey})
	}
	return out
}

type isolationReceipt struct {
	Stage     string `json:"stage"`
	Target    string `json:"target"`
	Confirmed bool   `json:"confirmed"`
	Detail    string `json:"detail"`
}

func (a *app) resetOrigin(ctx context.Context, n origin, s siteSettings) (string, bool) {
	b, status, err := fetch(ctx, a.probe, "GET", n.URL+"/metrics", s.DirectKey)
	metrics, parseErr := parseScrape(b)
	if err != nil || status != 200 || parseErr != nil {
		return "无法核对后端指标", false
	}
	if mockMarker(metrics) {
		state, _, err := a.mockStatus(ctx, n, s.DirectKey)
		if err != nil || *state.InFlight != 0 || *state.Waiting != 0 || *state.Down {
			return "Mock 未就绪或尚未排空", false
		}
		b, code, err := fetch(ctx, a.probe, "POST", n.URL+"/admin/reset", s.DirectKey)
		if err != nil || code != 200 || !jsonTrue(b, "ok") {
			return fmt.Sprintf("Mock 复位未确认（HTTP %d）", code), false
		}
		return "Mock 复位已确认", true
	}
	for _, name := range []string{"vllm:num_requests_running", "vllm:num_requests_waiting"} {
		found := false
		for _, m := range metrics[name].GetMetric() {
			if !forModel(m, s.Model) {
				continue
			}
			found = true
			if metricValue(m) != 0 {
				return "vLLM 尚未排空", false
			}
		}
		if !found {
			return "缺少 vLLM 可验证的在途指标", false
		}
	}
	b, code, err := fetch(ctx, a.probe, "POST", n.URL+"/reset_prefix_cache", s.DirectKey)
	if err == nil && code == 200 && jsonTrue(b, "success") {
		return "vLLM 前缀复位已确认", true
	}
	return fmt.Sprintf("vLLM 前缀复位未确认（HTTP %d）", code), false
}

func (a *app) isolate(j *job, s siteSettings, stage string, resetGateway bool) []isolationReceipt {
	j.phase(stage, 0)
	out := make([]isolationReceipt, len(s.Origins))
	var wg sync.WaitGroup
	for i, n := range s.Origins {
		wg.Go(func() { message, ok := a.resetOrigin(j.ctx, n, s); out[i] = isolationReceipt{stage, n.ID, ok, message} })
	}
	wg.Wait()
	if resetGateway {
		for _, part := range []string{"cache", "instances"} {
			res := isolationReceipt{stage, "gateway-" + part, true, "网关复位已确认"}
			if err := a.gatewayIdle(j.ctx, s); err != nil {
				res.Confirmed, res.Detail = false, err.Error()
			} else if err := a.gatewayReset(j.ctx, s, part); err != nil {
				b, status, _ := fetch(j.ctx, a.probe, "GET", s.Gateway+"/debug/"+part, s.GatewayKey)
				var enabled struct {
					Value *bool `json:"enabled"`
				}
				if status == 200 && json.Unmarshal(b, &enabled) == nil && enabled.Value != nil && !*enabled.Value {
					res.Detail = "组件明确未启用"
				} else {
					res.Confirmed, res.Detail = false, err.Error()
				}
			}
			out = append(out, res)
		}
	}
	return out
}

func allConfirmed(receipts []isolationReceipt) bool {
	for _, r := range receipts {
		if !r.Confirmed {
			return false
		}
	}
	return len(receipts) > 0
}

type runSummary struct {
	ID         string             `json:"id"`
	Started    time.Time          `json:"started"`
	Finished   time.Time          `json:"finished"`
	Status     string             `json:"status"`
	Error      string             `json:"error,omitempty"`
	Site       topology           `json:"site"`
	Options    benchmarkInput     `json:"options"`
	TraceSHA   string             `json:"trace_sha256,omitempty"`
	Isolation  []isolationReceipt `json:"isolation"`
	Arms       []armSummary       `json:"arms"`
	Comparison *comparison        `json:"comparison,omitempty"`
	Knee       *int               `json:"recommended_concurrency,omitempty"`
	KneeReason string             `json:"knee_reason,omitempty"`
}

func (a *app) execute(j *job, s siteSettings, p benchmarkInput, work workload, dir string) {
	defer close(j.done)
	defer j.cancel()
	result := runSummary{ID: j.id, Started: time.Now(), Status: "done", Site: s.topology, Options: p, TraceSHA: work.hash}
	result.Site = a.safeTopology(result.Site)
	result.Options.Path = a.mask.text(p.Path)
	logStart := uint64(0)
	if _, seq := a.process.log.snapshot(); seq > 0 {
		logStart = seq
	}
	file, err := os.OpenFile(filepath.Join(dir, "requests.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	configErr := a.snapshotConfig(dir, s)
	if err == nil {
		enc := json.NewEncoder(file)
		switch p.Kind {
		case "pair":
			err = a.runPair(j, s, p, work, enc, &result)
		case "knee":
			err = a.runKnee(j, s, p, enc, &result)
		}
		if closeErr := file.Close(); err == nil && closeErr != nil {
			err = errors.New("逐请求证据文件写入失败")
		}
	} else {
		err = errors.New("无法创建逐请求证据文件")
	}
	if err == nil && configErr != nil {
		err = configErr
	}
	switch {
	case j.ctx.Err() != nil:
		result.Status, result.Error = "aborted", "请求已停止派发，排空结果见各阶段记录"
	case err != nil:
		result.Status, result.Error = "failed", a.mask.text(err.Error())
	}
	result.Finished = time.Now()
	j.phase("保存证据", 0)
	if err := a.saveRun(dir, result, logStart); err != nil {
		result.Status, result.Error = "failed", "无法完整保存运行证据"
		_ = writeJSON(filepath.Join(dir, "summary.json"), result)
	}
	if result.Status == "done" && len(result.Arms) == 2 && result.Arms[0].Name == "Direct" && result.Arms[0].TTFT.N > 0 {
		_ = a.storeBaseline(result.ID)
	}
	j.mu.Lock()
	j.view.Status, j.view.Result, j.view.Phase, j.view.InFlight = result.Status, &result, "", 0
	j.mu.Unlock()
}

func (a *app) runPair(j *job, s siteSettings, p benchmarkInput, work workload, enc *json.Encoder, result *runSummary) error {
	var previous []observation
	for i, name := range []string{"Direct", "Gateway"} {
		if j.ctx.Err() != nil {
			break
		}
		stage := "Direct 前复位"
		if i == 1 {
			stage = "Gateway 前复位"
		}
		receipts := a.isolate(j, s, stage, i == 1)
		result.Isolation = append(result.Isolation, receipts...)
		if !allConfirmed(receipts) && !p.AllowUnverified {
			return errors.New("未确认双臂隔离，已停止发压")
		}
		targets := directTargets(s)
		if i == 1 {
			targets = []target{{"gateway", s.Gateway, s.GatewayKey}}
		}
		metrics, rows, err := a.runArm(j, s, p, work, enc, name, targets, j.id)
		result.Arms = append(result.Arms, metrics)
		if err != nil {
			return err
		}
		if i == 0 {
			previous = rows
		} else {
			c := compareArms(previous, rows, result.Arms[0], metrics, allConfirmed(result.Isolation))
			result.Comparison = &c
		}
	}
	return nil
}

func (a *app) runKnee(j *job, s siteSettings, p benchmarkInput, enc *json.Encoder, result *runSummary) error {
	var chosen origin
	for _, n := range s.Origins {
		if n.ID == p.Origin {
			chosen = n
			break
		}
	}
	targets := []target{{chosen.ID, chosen.URL, s.DirectKey}}
	for _, level := range p.Levels {
		if j.ctx.Err() != nil {
			break
		}
		p.Concurrency = level
		label := fmt.Sprintf("C=%d", level)
		j.phase(label+" 复位", 0)
		detail, ok := a.resetOrigin(j.ctx, chosen, s)
		result.Isolation = append(result.Isolation, isolationReceipt{label, chosen.ID, ok, detail})
		if !ok && !p.AllowUnverified {
			return errors.New("未确认单副本复位，已停止快扫")
		}
		m, _, err := a.runArm(j, s, p, workload{}, enc, label, targets, j.id+"-"+label)
		result.Arms = append(result.Arms, m)
		if err != nil {
			return err
		}
	}
	result.Knee, result.KneeReason = chooseKnee(result.Arms)
	return nil
}

func chooseKnee(arms []armSummary) (*int, string) {
	var prev *armSummary
	for i := range arms {
		cur := &arms[i]
		if cur.Success == 0 || cur.DrainTimedOut || cur.Failures > 0 || cur.Dropped > 0 {
			if prev != nil {
				return &prev.Concurrency, "下一档出现失败、欠发或排空超时"
			}
			return nil, "首档未取得完整观测"
		}
		if prev != nil {
			gain := (cur.RPS - prev.RPS) / math.Max(prev.RPS, .001)
			worse := func(now, old *float64) bool { return now != nil && old != nil && *now >= 1.2**old }
			if gain < .10 && (worse(cur.TTFT.P99, prev.TTFT.P99) || worse(cur.TPOT.Mean, prev.TPOT.Mean)) {
				return &prev.Concurrency, "下一档吞吐增幅低于 10%，TTFT P99 或平均 TPOT 恶化至少 20%"
			}
		}
		prev = cur
	}
	if prev != nil && len(arms) > 1 {
		return &prev.Concurrency, "本次扫档未见明显拐点，建议值为最高已完成档"
	}
	return nil, "完成档不足"
}

func (a *app) runArm(j *job, s siteSettings, p benchmarkInput, work workload, enc *json.Encoder, name string, targets []target, salt string) (armSummary, []observation, error) {
	client := newClient(p.Concurrency)
	defer client.CloseIdleConnections()
	if p.Warmup > 0 {
		warm, _, err := a.runPhase(j, client, s, p, work.warm, enc, name, true, targets, salt)
		if err != nil {
			return armSummary{Name: name}, nil, err
		}
		if warm.DrainTimedOut || warm.Failures > 0 || warm.Dropped > 0 {
			return armSummary{Name: name}, nil, errors.New("预热出现失败、欠发或排空超时")
		}
	}
	if j.ctx.Err() != nil {
		return armSummary{Name: name}, nil, j.ctx.Err()
	}
	return a.runPhase(j, client, s, p, work.timed, enc, name, false, targets, salt)
}

type phaseCounter struct {
	offered, completed, dropped, inflight atomic.Int64
}

type phaseData struct {
	rows []observation
	err  error
}

func waitFor(ctx context.Context, at time.Time) bool {
	left := time.Until(at)
	if left <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(left)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func plannedRows(p benchmarkInput, duration time.Duration, trace []trialRequest) int {
	if p.Mode == "closed" {
		return len(trace)
	}
	if p.UseTraceTiming && len(trace) > 0 {
		return sort.Search(len(trace), func(i int) bool {
			return time.Duration(trace[i].AtMS-trace[0].AtMS)*time.Millisecond >= duration
		})
	}
	count := int(math.Ceil(duration.Seconds() * max(p.Rate, .1)))
	if len(trace) > 0 {
		count = min(count, len(trace))
	}
	return count
}

func (a *app) runPhase(j *job, client *http.Client, s siteSettings, p benchmarkInput, trace []trialRequest, enc *json.Encoder, name string, warm bool, targets []target, salt string) (armSummary, []observation, error) {
	seconds, label := p.Duration, name+" 发压"
	if warm {
		seconds, label = p.Warmup, name+" 预热"
	}
	j.phase(label, seconds)
	start := time.Now()
	duration := time.Duration(seconds) * time.Second
	issue, stopIssue := context.WithDeadline(j.ctx, start.Add(duration))
	defer stopIssue()
	inflight, cancel := context.WithCancel(context.Background())
	defer cancel()
	semaphore := make(chan struct{}, p.Concurrency)
	results := make(chan observation, p.Concurrency)
	collected := make(chan phaseData, 1)
	var count phaseCounter
	go collect(j, enc, results, collected, label, &count)
	var wg sync.WaitGroup
	open := p.Mode == "open"
	frozen := len(trace) > 0
	planned := plannedRows(p, duration, trace)
	limit := maxRequests
	if planned > 0 {
		limit = min(limit, planned)
	}
	capReached := false
	for i := 0; i < limit; i++ {
		if issue.Err() != nil {
			break
		}
		at := start
		switch {
		case open && p.UseTraceTiming && frozen:
			at = start.Add(time.Duration(trace[i].AtMS-trace[0].AtMS) * time.Millisecond)
		case open:
			rate := p.Rate
			if rate < .1 {
				rate = 10
			}
			at = start.Add(time.Duration(float64(time.Second) * float64(i) / rate))
		}
		if open && (!at.Before(start.Add(duration)) || !waitFor(issue, at)) {
			break
		}
		var t trialRequest
		if frozen {
			t = trace[i]
		} else {
			t = generated(p, s.Model, salt, i, warm)
		}
		dst := targets[i%len(targets)]
		o := observation{ID: a.mask.text(t.ID), Kind: a.mask.text(t.Kind), Arm: name, Warmup: warm, Sequence: i, Replica: dst.id, PayloadSHA: digest(t.Body)}
		if open {
			count.offered.Add(1)
			select {
			case semaphore <- struct{}{}:
			default:
				count.dropped.Add(1)
				o.Reason = "client_dropped"
				results <- o
				continue
			}
		} else {
			select {
			case semaphore <- struct{}{}:
			case <-issue.Done():
			}
			if issue.Err() != nil {
				break
			}
			count.offered.Add(1)
		}
		if i == maxRequests-1 && planned != maxRequests {
			capReached = true
		}
		count.inflight.Add(1)
		wg.Go(func() {
			defer func() { <-semaphore; count.inflight.Add(-1) }()
			if open {
				o.LagMS = finite(max(0, float64(time.Since(at).Microseconds())/1000))
			}
			reqCtx, stop := context.WithTimeout(inflight, 120*time.Second)
			defer stop()
			var answer strings.Builder
			var cb streamCallbacks
			if t.Expected != "" {
				cb.content = func(chunk string) {
					if answer.Len()+len(chunk) <= 256<<10 {
						answer.WriteString(chunk)
					}
				}
			}
			o.streamSample = upstream(reqCtx, client, dst.url, dst.key, t.Body, t.Stream, cb)
			if t.Expected != "" {
				pass := o.OK && expectedAnswer(t.Kind, answer.String(), t.Expected)
				o.Expectation = &pass
			}
			hit := o.CacheStatus == "HIT" || o.CacheStatus == "MERGED"
			o.UnexpectedHit = (hit && (t.Kind == "new" || strings.HasPrefix(t.Kind, "hard_"))) || (t.ExpectNoL3 && hit && o.CacheLayer == "L3")
			o.chatHeaders = o.chatHeaders.safe(a.mask)
			o.Finish = a.mask.text(o.Finish)
			count.completed.Add(1)
			results <- o
		})
	}
	issued := time.Since(start)
	if open && j.ctx.Err() == nil && !capReached {
		window := duration
		if frozen && !p.UseTraceTiming {
			window = min(duration, time.Duration(float64(time.Second)*float64(planned)/max(p.Rate, .1)))
		} else if frozen && p.UseTraceTiming && planned == len(trace) {
			// Frozen timing ends at the final dispatch; keep its tail in the
			// issue window instead of inflating the first or last second.
			step := time.Second
			if len(trace) > 1 {
				step = time.Duration(trace[len(trace)-1].AtMS-trace[len(trace)-2].AtMS) * time.Millisecond
			}
			window = min(duration, time.Duration(trace[len(trace)-1].AtMS-trace[0].AtMS)*time.Millisecond+max(step, time.Millisecond))
		}
		_ = waitFor(j.ctx, start.Add(window))
		issued = time.Since(start)
	}
	j.phase(name+" 排空", p.Drain)
	j.mu.Lock()
	j.view.Offered, j.view.Completed, j.view.Dropped, j.view.InFlight = count.offered.Load(), count.completed.Load(), count.dropped.Load(), count.inflight.Load()
	j.mu.Unlock()
	drainStart := time.Now()
	workers := make(chan struct{})
	go func() { wg.Wait(); close(workers) }()
	clock := time.NewTimer(time.Duration(p.Drain) * time.Second)
	defer clock.Stop()
	drainTimedOut := false
	select {
	case <-workers:
	case <-clock.C:
		select {
		case <-workers:
		default:
			drainTimedOut = true
			cancel()
			<-workers
		}
	}
	close(results)
	data := <-collected
	sum := summarize(name, p.Concurrency, issued, time.Since(drainStart), drainTimedOut, data.rows)
	sum.Planned = planned
	if data.err != nil {
		return sum, data.rows, errors.New("逐请求证据写入失败")
	}
	if capReached {
		return sum, data.rows, errors.New("达到单阶段请求上限")
	}
	if sum.Offered == 0 && j.ctx.Err() == nil {
		return sum, data.rows, errors.New("本阶段未派发任何请求")
	}
	if drainTimedOut {
		return sum, data.rows, errors.New("有请求未在排空时限内完成")
	}
	return sum, data.rows, nil
}

func collect(j *job, enc *json.Encoder, input <-chan observation, output chan<- phaseData, label string, count *phaseCounter) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	previous := time.Now()
	var values phaseData
	var n int
	var ttfts, tpots []float64
	publish := func() {
		now := time.Now()
		point := jobPoint{Time: now, Phase: label, RPS: float64(n) / math.Max(.1, now.Sub(previous).Seconds()), InFlight: count.inflight.Load(), TTFT: distributionOf(ttfts).P99, TPOT: distributionOf(tpots).Mean}
		j.mu.Lock()
		j.view.Offered, j.view.Completed, j.view.Dropped, j.view.InFlight = count.offered.Load(), count.completed.Load(), count.dropped.Load(), point.InFlight
		if len(j.view.Series) >= 120 {
			j.view.Series = j.view.Series[1:]
		}
		j.view.Series = append(j.view.Series, point)
		j.mu.Unlock()
		previous, n, ttfts, tpots = now, 0, ttfts[:0], tpots[:0]
	}
	for {
		select {
		case o, ok := <-input:
			if !ok {
				if time.Since(previous) > 100*time.Millisecond || n > 0 {
					publish()
				}
				output <- values
				return
			}
			if values.err == nil {
				values.err = enc.Encode(o)
			}
			values.rows = append(values.rows, o)
			if o.OK {
				n++
				if o.TTFT != nil {
					ttfts = append(ttfts, *o.TTFT)
				}
				if o.TPOT != nil {
					tpots = append(tpots, *o.TPOT)
				}
			}
		case <-tick.C:
			publish()
		}
	}
}

func summarize(name string, concurrency int, issue, drain time.Duration, timeout bool, rows []observation) armSummary {
	m := armSummary{
		Name: name, Concurrency: concurrency, IssueSeconds: issue.Seconds(), DrainSeconds: drain.Seconds(), DrainTimedOut: timeout,
		Offered: len(rows), Excluded: make(map[string]int), Layers: make(map[string]int),
	}
	var ttft, tpot, lag []float64
	for _, r := range rows {
		if r.OK {
			m.Success++
		} else if r.Reason == "client_dropped" {
			m.Dropped++
		} else {
			m.Failures++
		}
		if r.TTFT != nil && r.OK {
			ttft = append(ttft, *r.TTFT)
		}
		if r.TPOT != nil {
			tpot = append(tpot, *r.TPOT)
		} else {
			m.Excluded[r.Reason]++
		}
		if r.LagMS != nil {
			lag = append(lag, *r.LagMS)
		}
		if r.Expectation != nil {
			m.ExpectedChecked++
			if !*r.Expectation {
				m.WrongAnswers++
			}
		}
		if r.UnexpectedHit {
			m.BadHits++
		}
		if r.CacheLayer != "" {
			m.Layers[r.CacheLayer]++
		}
	}
	m.RPS = float64(m.Success) / math.Max(.001, m.IssueSeconds)
	m.TTFT, m.TPOT, m.DispatchLag = distributionOf(ttft), distributionOf(tpot), distributionOf(lag)
	return m
}
