package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	tunedName       = "config.ppu32k.tuned.yaml"
	smokeSeconds    = 20
	tuneDefaultSecs = 12
	tuneMaxSecs     = 30
	tuneCapacityPct = 75
	tuneGuidance    = "先确认重复类型与侧车算力再执行校准。32K 长请求使用保守并发，并按现场时延延长探测窗口。"
)

type tuneInput struct {
	Levels  []int `json:"levels"`
	Seconds int   `json:"seconds_per_level"`
}

type tunePlan struct {
	Origins     int    `json:"origins"`
	Context     int    `json:"max_context"`
	KV          int64  `json:"kv_capacity_tokens"`
	Knee        int    `json:"knee_concurrency"`
	Concurrency int    `json:"max_concurrency_per_instance"`
	L2          string `json:"l2"`
	L3          string `json:"l3"`
	Config      string `json:"config"`
	SHA256      string `json:"config_sha256"`
	CheckExit   int    `json:"check_config_exit_code"`
}

type smokeResult struct {
	Scope     string           `json:"scope"`
	Requests  []theaterRequest `json:"requests"`
	HTTP200   int              `json:"http_200"`
	Anomalies int              `json:"anomalies"`
	Success   float64          `json:"http_200_rate"`
	Latency   distribution     `json:"latency_ms"`
}

func tuneDefaults() tuneInput {
	return tuneInput{Levels: []int{1, 4, 8, 16}, Seconds: tuneDefaultSecs}
}

func (in tuneInput) validate() error {
	if len(in.Levels) < 2 || len(in.Levels) > 4 || in.Seconds < 1 || in.Seconds > tuneMaxSecs {
		return fmt.Errorf("请输入 2–4 个并发档，单档 1–%d 秒", tuneMaxSecs)
	}
	last := 0
	for _, level := range in.Levels {
		if level <= last || level > 64 {
			return errors.New("并发档须递增，取值 1–64")
		}
		last = level
	}
	return nil
}

func (in tuneInput) drainSeconds() int {
	return max(15, in.Seconds)
}

func (in tuneInput) timeLimit() time.Duration {
	// Reserve time for preflight, the 32K Mock probe, config validation and the smoke.
	return time.Duration(90+len(in.Levels)*(in.Seconds+in.drainSeconds())) * time.Second
}

func (a *app) startTune(w http.ResponseWriter, r *http.Request) {
	in := tuneDefaults()
	if !readInput(w, r, &in) {
		return
	}
	if err := in.validate(); err != nil {
		problem(w, 400, err.Error())
		return
	}
	a.startV2(w, tuneKind, in.timeLimit(), func(j *v2Operation, s siteSettings) error {
		return a.runTune(j, s, in)
	})
}

func (a *app) runTune(j *v2Operation, s siteSettings, in tuneInput) error {
	var preflight preflightReport
	err := a.v2Step(j, 1, "全链路探测与 KV 读取", func() (string, string, any, error) {
		preflight = a.runPreflight(j.ctx, s)
		a.verifyMockContexts(j.ctx, s, &preflight)
		for _, node := range preflight.Origins {
			if !node.Healthy || node.Context < context32K || node.Capacity < context32K {
				return "", "", preflight, fmt.Errorf("%s 未确认健康、32K 上下文或足够的 KV 容量", node.ID)
			}
		}
		if preflight.Rows[0].Status != "ok" || preflight.Rows[1].Status == "error" || preflight.Rows[2].Status != "ok" {
			return "", "", preflight, errors.New("当前 Gateway 未通过健康、就绪或模型探测")
		}
		return "verified", fmt.Sprintf("%d 个副本可支持 32K，最小 KV 容量 %d tokens", len(preflight.Origins), preflight.Capacity), preflight, nil
	})
	if err != nil {
		return err
	}
	var knee int
	if err := a.v2Step(j, 2, "首副本快速拐点扫描", func() (string, string, any, error) {
		arms, at, why, err := a.scanTuneKnee(j, s, in)
		data := struct {
			Levels          []armSummary `json:"levels"`
			Knee            *int         `json:"knee_concurrency"`
			Reason          string       `json:"reason"`
			SecondsPerLevel int          `json:"seconds_per_level"`
			DrainSeconds    int          `json:"drain_seconds"`
			CapacityPercent int          `json:"capacity_percent"`
		}{arms, at, why, in.Seconds, in.drainSeconds(), tuneCapacityPct}
		if err != nil {
			return "", "", data, err
		}
		if at == nil {
			return "", "", data, errors.New(why)
		}
		knee = *at
		return "verified", fmt.Sprintf("推荐档 C=%d。%s", knee, why), data, nil
	}); err != nil {
		return err
	}
	if err := a.v2Step(j, 3, "生成并校验 PPU32K 配置", func() (string, string, any, error) {
		plan, err := a.saveTuneConfig(j, s, preflight, knee)
		if err != nil {
			return "", "", nil, err
		}
		j.view.Tune = &plan
		return "verified", "Gateway -check-config 退出码 0", plan, nil
	}); err != nil {
		return err
	}
	return a.v2Step(j, 4, "当前网关 20 秒烟测", func() (string, string, any, error) {
		stats := a.smokeTune(j, s)
		if stats.HTTP200 == 0 || stats.Anomalies != 0 {
			return "", "", stats, errors.New("当前网关烟测存在异常或没有取得成功响应")
		}
		return "verified", fmt.Sprintf("HTTP 200 %d/%d，异常 %d", stats.HTTP200, len(stats.Requests), stats.Anomalies), stats, nil
	})
}

func (a *app) verifyMockContexts(ctx context.Context, s siteSettings, report *preflightReport) {
	// The installed Mock may return 404 for /v1/models. Confirm its reported
	// input and output usage with one direct 32K request per such replica.
	const input = 2*(context32K-2) - 4
	prompt := strings.Repeat("RouteCache ", input/11) + strings.Repeat("x", input%11)
	payload := requestPayload(s.Model, "", prompt, 1, false)
	rows := make([]probeRow, len(report.Origins))
	var wg sync.WaitGroup
	for i, n := range report.Origins {
		if n.Kind != "mock" || !n.Healthy || n.Context != 0 || n.Capacity < context32K {
			continue
		}
		wg.Go(func() {
			request, stop := context.WithTimeout(ctx, 18*time.Second)
			defer stop()
			start := time.Now()
			got := upstream(request, a.probe, s.Origins[i].URL, s.DirectKey, payload, false, streamCallbacks{})
			r := probeRow{ID: n.ID + "-32k", Label: n.ID + " Mock 32K 实测", HTTP: got.Status, Elapsed: elapsed(start), Status: "error",
				Detail: fmt.Sprintf("Mock 报告输入 %d、输出 %d tokens", got.PromptTokens, got.Tokens)}
			if got.OK && got.PromptTokens == context32K-1 && got.Tokens == 1 {
				report.Origins[i].Context = context32K
				r.Status = "ok"
			}
			rows[i] = r
		})
	}
	wg.Wait()
	for _, r := range rows {
		if r.ID != "" {
			report.Rows = append(report.Rows, r)
		}
	}
}

func (a *app) scanTuneKnee(run *v2Operation, s siteSettings, in tuneInput) ([]armSummary, *int, string, error) {
	raw, err := os.OpenFile(filepath.Join(run.dir, "knee-requests.jsonl"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, nil, "", errors.New("无法创建快扫证据")
	}
	defer raw.Close()
	enc := json.NewEncoder(raw)
	j := &job{id: run.view.ID, ctx: run.ctx}
	p := benchmarkInput{Mode: "closed", Duration: in.Seconds, Drain: in.drainSeconds(), MaxTokens: 16}
	first := s.Origins[0]
	targets := []target{{first.ID, first.URL, s.DirectKey}}
	arms := make([]armSummary, 0, len(in.Levels))
	for _, level := range in.Levels {
		p.Concurrency = level
		label := fmt.Sprintf("C=%d", level)
		arm, _, err := a.runArm(j, s, p, workload{}, enc, label, targets, j.id+label)
		arms = append(arms, arm)
		if arm.DrainTimedOut && run.ctx.Err() == nil {
			break
		}
		if err != nil {
			return arms, nil, "", err
		}
	}
	if err := raw.Close(); err != nil {
		return arms, nil, "", errors.New("无法完成快扫证据写入")
	}
	knee, why := chooseKnee(arms)
	return arms, knee, why, nil
}

func (a *app) smokeTune(j *v2Operation, s siteSettings) smokeResult {
	result := smokeResult{Scope: "current_gateway"}
	start := time.Now()
	window, cancel := context.WithTimeout(j.ctx, smokeSeconds*time.Second)
	defer cancel()
	var latencies []float64
	for i := 0; ; i++ {
		next := start.Add(time.Duration(i) * time.Second)
		if time.Until(start.Add(smokeSeconds*time.Second)) < time.Second || !waitFor(window, next) {
			break
		}
		if time.Until(start.Add(smokeSeconds*time.Second)) < time.Second {
			break
		}
		ctx, stop := context.WithTimeout(j.ctx, 5*time.Second)
		b := requestPayload(s.Model, "", fmt.Sprintf("请只回答 OK。校准轮次 %s/%d", j.view.ID, i), 12, true)
		sample := a.sendTheater(ctx, s, fmt.Sprintf("烟测 %d", i+1), "", b)
		stop()
		result.Requests = append(result.Requests, sample)
		if sample.Status == http.StatusOK {
			result.HTTP200++
		}
		if !sample.OK || !sample.Done || sample.TTFT == nil {
			result.Anomalies++
		} else {
			latencies = append(latencies, sample.Duration)
		}
	}
	_ = waitFor(j.ctx, start.Add(smokeSeconds*time.Second))
	if n := len(result.Requests); n > 0 {
		result.Success = float64(result.HTTP200) / float64(n)
	}
	result.Latency = distributionOf(latencies)
	return result
}

func (a *app) applyTune(w http.ResponseWriter, r *http.Request) {
	if !a.idle(w) {
		return
	}
	defer a.ops.Unlock()
	s := a.siteView()
	a.v2.mu.Lock()
	j, rev := a.v2.applicable, a.v2.revision
	a.v2.mu.Unlock()
	if j == nil || j.view.ID != r.PathValue("id") || s.revision != rev {
		problem(w, 409, "当前拓扑或配置已变更，请重新校准")
		return
	}
	path := filepath.Join(j.dir, tunedName)
	raw, err := readBounded(path, configLimit)
	if err != nil || digest(raw) != j.view.Tune.SHA256 {
		problem(w, 409, "校验后的 YAML 已变更，请重新校准")
		return
	}
	doc, err := parseYAML(raw)
	if err == nil {
		err = a.checkConfig(r.Context(), s, path, doc)
	}
	if err != nil {
		problem(w, 422, a.mask.text(err.Error()))
		return
	}
	current := a.process.view()
	if current.Running {
		if err := a.gatewayIdle(r.Context(), s); err != nil {
			problem(w, 409, err.Error())
			return
		}
	}
	next := s
	next.managed = path
	ctx, cancel := context.WithTimeout(a.ctx, 36*time.Second)
	defer cancel()
	if err := a.restartGateway(ctx, next); err != nil {
		message := a.mask.text(err.Error())
		if current.Running && !a.process.view().Running && a.ctx.Err() == nil {
			rollback := s
			rollback.managed = current.Config
			recoverCtx, stop := context.WithTimeout(a.ctx, 24*time.Second)
			recoverErr := a.startGateway(recoverCtx, rollback)
			stop()
			if recoverErr != nil {
				message += "。原网关恢复失败，请查看脱敏日志"
			} else {
				message += "。原网关已恢复"
			}
		}
		problem(w, 409, message)
		return
	}
	a.setSite(next)
	j.view.Applied = true
	a.v2.publish(j)
	if err := j.save(); err != nil {
		problem(w, 500, "配置已应用且网关健康，回执写入失败")
		return
	}
	ok(w, j.view)
}
