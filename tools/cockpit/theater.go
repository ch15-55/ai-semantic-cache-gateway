package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	dto "github.com/prometheus/client_model/go"
)

var theaterTitles = [...]string{
	"毫秒级精确命中",
	"语义复用与零误命中护栏",
	"多轮前缀与 KV 实时同步",
	"软 PD 防干扰与工具策略",
	"SLO 护航与故障自愈",
}

type theaterRequest struct {
	Label string `json:"label"`
	Tier  string `json:"tier,omitempty"`
	streamSample
	Answer string `json:"answer,omitempty"`
}

type theaterEvidence struct {
	Requests        []theaterRequest   `json:"requests"`
	ExactHit        bool               `json:"exact_hit,omitempty"`
	SemanticHit     bool               `json:"semantic_hit,omitempty"`
	SafeNegative    *bool              `json:"safe_negative,omitempty"`
	NegativeCorrect *bool              `json:"negative_answer_correct,omitempty"`
	L3              *l3Telemetry       `json:"l3,omitempty"`
	KVBefore        *kvTelemetry       `json:"kv_before,omitempty"`
	KVRounds        []kvTelemetry      `json:"kv_rounds,omitempty"`
	PDDeltas        map[string]float64 `json:"soft_pd_delta,omitempty"`
	PDNodes         []replica          `json:"soft_pd_replicas,omitempty"`
	ToolDeltas      map[string]float64 `json:"tool_policy_delta,omitempty"`
	ReadOnlyHit     *bool              `json:"read_only_hit,omitempty"`
	WriteBypass     *bool              `json:"write_bypass,omitempty"`
	SLO             map[string]sloTier `json:"slo,omitempty"`
	SLODeltas       map[string]float64 `json:"slo_requests_delta,omitempty"`
	Failover        *failoverEvidence  `json:"failover,omitempty"`
}

func (a *app) startTheater(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Act int `json:"act"`
	}
	if !readInput(w, r, &in) {
		return
	}
	if in.Act < 0 || in.Act > len(theaterTitles) {
		problem(w, 400, "幕次应为 1–5，0 为全部连播")
		return
	}
	a.startV2(w, theaterKind, 180*time.Second, func(j *v2Operation, s siteSettings) error {
		return a.runTheater(j, s, in.Act)
	})
}

type theaterAct func(*v2Operation, siteSettings) (string, string, theaterEvidence, error)

func (a *app) runTheater(j *v2Operation, s siteSettings, act int) error {
	acts := []theaterAct{a.exactAct, a.semanticAct, a.prefixAct, a.pdToolAct, a.sloAct}
	for i, play := range acts {
		if act != 0 && act != i+1 {
			continue
		}
		if err := a.v2Step(j, i+1, theaterTitles[i], func() (string, string, any, error) {
			return play(j, s)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (a *app) sendTheater(ctx context.Context, s siteSettings, label, tier string, body []byte) theaterRequest {
	evidence, _ := a.theaterCall(ctx, s, label, tier, body)
	return evidence
}

func (a *app) theaterCall(ctx context.Context, s siteSettings, label, tier string, body []byte) (theaterRequest, string) {
	ctx, stop := context.WithTimeout(ctx, 12*time.Second)
	defer stop()
	var answer strings.Builder
	sample := upstream(ctx, a.probe, s.Gateway, s.GatewayKey, body, true, streamCallbacks{
		tier: tier,
		content: func(chunk string) {
			if answer.Len()+len(chunk) <= 16<<10 {
				answer.WriteString(chunk)
			}
		},
	})
	sample.chatHeaders = sample.chatHeaders.safe(a.mask)
	sample.Finish = a.mask.text(sample.Finish)
	raw := answer.String()
	brief := []rune(strings.Join(strings.Fields(a.mask.answer(raw, true)), " "))
	if len(brief) > 112 {
		brief = append(brief[:112], '…')
	}
	return theaterRequest{label, tier, sample, string(brief)}, raw
}

func isExactHit(v theaterRequest) bool {
	return v.OK && v.CacheStatus == "HIT" && (v.CacheLayer == "L1" || v.CacheLayer == "L2")
}

func (a *app) exactAct(j *v2Operation, s siteSettings) (string, string, theaterEvidence, error) {
	body := requestPayload(s.Model, "", "答辩回执 "+j.view.ID+"。请只输出数字 42。", 32, true)
	d := theaterEvidence{Requests: []theaterRequest{
		a.sendTheater(j.ctx, s, "冷请求", "", body),
		a.sendTheater(j.ctx, s, "完全相同的请求", "", body),
	}}
	cold, warm := d.Requests[0], d.Requests[1]
	d.ExactHit = cold.OK && cold.CacheStatus == "MISS" && cold.BackendID != "" && isExactHit(warm)
	if d.ExactHit {
		return "verified", fmt.Sprintf("MISS %.1f ms → %s HIT %.1f ms（端到端）", cold.Duration, warm.CacheLayer, warm.Duration), d, nil
	}
	return "observed", "保留真实回执，本轮未观察到完整的 MISS → L1/L2 HIT 序列", d, nil
}

func (a *app) cacheRead(ctx context.Context, s siteSettings) l3Telemetry {
	b, status, err := fetch(ctx, a.probe, "GET", s.Gateway+"/debug/cache", s.GatewayKey)
	if err != nil || status != http.StatusOK {
		return l3Telemetry{}
	}
	return readL3(b)
}

func (a *app) semanticAct(j *v2Operation, s siteSettings) (string, string, theaterEvidence, error) {
	l3 := a.cacheRead(j.ctx, s)
	d := theaterEvidence{L3: &l3}
	for i, name := range []string{"anchor", "paraphrase", "negative"} {
		steps, err := demoPlan(demoInput{Preset: name})
		if err != nil {
			return "", "", d, err
		}
		caseSpec := steps[0]
		request, answer := a.theaterCall(j.ctx, s, caseSpec.label, "", requestPayload(s.Model, "", caseSpec.prompt, 32, true))
		d.Requests = append(d.Requests, request)
		if i == 2 && isExactHit(request) {
			// Avoid interpreting a warmed exact key from an earlier show as a
			// negative control for this show. Keep the conflicting value.
			prompt := caseSpec.prompt + "\n场次标记 " + j.view.ID + "。只按工单内容回答。"
			request, answer = a.theaterCall(j.ctx, s, "困难负例 · 新精确键", "", requestPayload(s.Model, "", prompt, 32, true))
			d.Requests = append(d.Requests, request)
		}
		switch i {
		case 0:
			if l3.Enabled && !l3.Shadow && request.OK && request.CacheStatus == "MISS" {
				deadline := time.Now().Add(3 * time.Second)
				for time.Now().Before(deadline) && waitFor(j.ctx, time.Now().Add(150*time.Millisecond)) {
					if a.cacheRead(j.ctx, s).Stores > l3.Stores {
						break
					}
				}
			}
		case 1:
			d.SemanticHit = request.OK && request.CacheStatus == "HIT" && request.CacheLayer == "L3"
		case 2:
			safe := request.OK && request.pureOrigin()
			correct := request.OK && correctNumber(answer, caseSpec.want)
			d.SafeNegative, d.NegativeCorrect = &safe, &correct
		}
	}
	safe, correct := *d.SafeNegative, *d.NegativeCorrect
	switch {
	case !safe:
		return "warning", "困难负例未取得可核验的安全回源证据", d, nil
	case d.SemanticHit && correct:
		return "verified", "同义改写 L3 HIT，困难负例独立回源且数值正确", d, nil
	case l3.Observed && !l3.Enabled:
		return "observed", "L3 未启用。展示精确键绕过与负例安全回源", d, nil
	case !l3.Observed:
		return "observed", "L3 状态未取得。困难负例已安全回源", d, nil
	case !correct:
		return "observed", "困难负例已安全回源。返回文本未通过数值核验", d, nil
	default:
		return "observed", "困难负例数值正确并安全回源。本轮未取得 L3 HIT", d, nil
	}
}

func (a *app) readGatewayScrape(ctx context.Context, s siteSettings) scrape {
	b, status, err := fetch(ctx, a.probe, "GET", s.Gateway+"/metrics", "")
	if err != nil || status != http.StatusOK {
		return nil
	}
	scr, _ := parseScrape(b)
	return scr
}

func (a *app) observeKV(ctx context.Context, s siteSettings) kvTelemetry {
	var m scrape
	var b []byte
	var wg sync.WaitGroup
	wg.Go(func() { m = a.readGatewayScrape(ctx, s) })
	wg.Go(func() {
		raw, status, err := fetch(ctx, a.probe, "GET", s.Gateway+"/debug/affinity", s.GatewayAdminKey)
		if err == nil && status == http.StatusOK {
			b = raw
		}
	})
	wg.Wait()
	return a.readKV(m, b)
}

func (a *app) observeKVRound(ctx context.Context, s siteSettings, prev kvTelemetry) kvTelemetry {
	state := a.observeKV(ctx, s)
	for i := 0; i < 5 && prev.Observed && state.Events["stored"] == prev.Events["stored"]; i++ {
		if !waitFor(ctx, time.Now().Add(120*time.Millisecond)) {
			break
		}
		state = a.observeKV(ctx, s)
	}
	return state
}

func (a *app) prefixAct(j *v2Operation, s siteSettings) (string, string, theaterEvidence, error) {
	before := a.observeKV(j.ctx, s)
	d := theaterEvidence{KVBefore: &before}
	long := j.view.ID + "\n" + strings.Repeat("现场指挥台按首字时延、并发、健康状态与前缀亲和为推理请求选择节点。\n", 62)
	messages := []chatMessage{{"system", long}, {"user", "请用一句话列出前缀亲和的用途。"}}
	body, _ := json.Marshal(chatPayload(s.Model, messages, 32, true))
	first, answer := a.theaterCall(j.ctx, s, "第 1 轮 · 建立共享前缀", "", body)
	d.Requests = append(d.Requests, first)
	round1 := a.observeKVRound(j.ctx, s, before)
	d.KVRounds = append(d.KVRounds, round1)
	if !first.OK || answer == "" {
		return "warning", "首轮对话未完成", d, nil
	}
	messages = append(messages, chatMessage{"assistant", answer}, chatMessage{"user", "沿用刚才的资料，再列出两个候选节点信号。"})
	body, _ = json.Marshal(chatPayload(s.Model, messages, 32, true))
	second := a.sendTheater(j.ctx, s, "第 2 轮 · 携带实际 Assistant 历史", "", body)
	d.Requests = append(d.Requests, second)
	round2 := a.observeKVRound(j.ctx, s, round1)
	d.KVRounds = append(d.KVRounds, round2)
	if !second.OK || first.BackendID == "" || second.BackendID == "" || first.TTFT == nil || second.TTFT == nil {
		return "warning", "两轮路由或首字时延证据不完整", d, nil
	}
	if round2.Observed {
		return "verified", fmt.Sprintf("%s → %s，TTFT %.1f → %.1f ms，确认块 %d → %d → %d",
			first.BackendID, second.BackendID, *first.TTFT, *second.TTFT, before.ConfirmedBlocks, round1.ConfirmedBlocks, round2.ConfirmedBlocks), d, nil
	}
	return "observed", fmt.Sprintf("%s → %s，TTFT %.1f → %.1f ms，未取得 KV Events 观测",
		first.BackendID, second.BackendID, *first.TTFT, *second.TTFT), d, nil
}

func countDeltas(before, after map[string]float64, keys []string) map[string]float64 {
	if after == nil {
		return nil
	}
	delta := make(map[string]float64, len(keys))
	for _, k := range keys {
		if after[k] < before[k] {
			return nil
		}
		delta[k] = after[k] - before[k]
	}
	return delta
}

var toolName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func (a *app) theaterTools(s siteSettings) (read, write string) {
	read, write = "lookup", "update_order"
	if running := a.process.view(); running.Running {
		s.managed = running.Config
	}
	doc, err := configSource(s, "")
	if err != nil {
		return read, write
	}
	field, _ := yamlField(doc, "cache.policy.read_only_tools", nil)
	if field == nil {
		return read, write
	}
	allowed := make(map[string]bool)
	for _, n := range field.Content {
		if toolName.MatchString(n.Value) {
			if len(allowed) == 0 {
				read = n.Value
			}
			allowed[n.Value] = true
		}
	}
	for i := 0; allowed[write]; i++ {
		write = fmt.Sprintf("update_order_%d", i+1)
	}
	return read, write
}

func theaterToolPayload(model, ask, name string) []byte {
	body := chatPayload(model, []chatMessage{{"user", ask}}, 32, true)
	body["tools"] = []map[string]any{{"type": "function", "function": map[string]any{
		"name": name, "parameters": map[string]any{"type": "object", "properties": map[string]any{}},
	}}}
	body["tool_choice"] = "none"
	b, _ := json.Marshal(body)
	return b
}

func (a *app) pdToolAct(j *v2Operation, s siteSettings) (string, string, theaterEvidence, error) {
	before := a.readGatewayScrape(j.ctx, s)
	d := theaterEvidence{Requests: make([]theaterRequest, 7)}
	var wg sync.WaitGroup
	long := j.view.ID + "\n" + strings.Repeat("沿途采样包括首字时延、队列压力和各推理副本的解码进度。请阅读资料并简答。\n", 164)
	wg.Go(func() {
		d.Requests[0] = a.sendTheater(j.ctx, s, "并发 · 长输入", "", requestPayload(s.Model, long, "概括采样内容。", 32, true))
	})
	var phase []replica
	for i := 0; i < 5 && waitFor(j.ctx, time.Now().Add(25*time.Millisecond)); i++ {
		phase = a.theaterReplicas(j.ctx, s)
		active := false
		for _, n := range phase {
			active = active || (n.SoftPD != nil && n.SoftPD.Prefill > 0)
		}
		if active {
			break
		}
	}
	for _, n := range phase {
		if n.SoftPD != nil {
			d.PDNodes = append(d.PDNodes, a.safeReplica(n))
		}
	}
	for i := 1; i <= 3; i++ {
		wg.Go(func() {
			q := fmt.Sprintf("答辩回执 %s，短请求 %d。请输出 OK。", j.view.ID, i)
			d.Requests[i] = a.sendTheater(j.ctx, s, fmt.Sprintf("并发 · 短输入 %d", i), "", requestPayload(s.Model, "", q, 32, true))
		})
	}
	read, write := a.theaterTools(s)
	q := "答辩回执 " + j.view.ID + "。只用文字回答，无需调用函数。"
	wg.Go(func() {
		body := theaterToolPayload(s.Model, q, read)
		d.Requests[4] = a.sendTheater(j.ctx, s, "只读工具 · 首次", "", body)
		d.Requests[5] = a.sendTheater(j.ctx, s, "只读工具 · 重复", "", body)
	})
	wg.Go(func() {
		body := theaterToolPayload(s.Model, q, write)
		d.Requests[6] = a.sendTheater(j.ctx, s, "写工具声明", "", body)
	})
	wg.Wait()
	after := a.readGatewayScrape(j.ctx, s)
	if before != nil && after != nil {
		pd := func(m scrape) map[string]float64 {
			return metricCounts(m, "routecache_soft_pd_decisions_total", "role", pdDecisions,
				func(item *dto.Metric) bool { return forModel(item, s.Model) })
		}
		tools := func(m scrape) map[string]float64 {
			return metricCounts(m, "routecache_cache_tool_policy_total", "outcome", toolOutcomes, nil)
		}
		d.PDDeltas = countDeltas(pd(before), pd(after), pdDecisions)
		d.ToolDeltas = countDeltas(tools(before), tools(after), toolOutcomes)
	}
	readHit := isExactHit(d.Requests[5])
	bypass := d.Requests[6].OK && d.Requests[6].CacheStatus == "BYPASS" && d.Requests[6].BackendID != ""
	d.ReadOnlyHit, d.WriteBypass = &readHit, &bypass
	if readHit && bypass && d.PDDeltas != nil {
		return "verified", "观测到软 PD 决策、只读工具精确命中与写工具 1/1 BYPASS", d, nil
	}
	return "observed", "显示实测决策增量及工具回执。部分能力未取得完整证据", d, nil
}

func (a *app) theaterReplicas(ctx context.Context, s siteSettings) []replica {
	b, status, err := fetch(ctx, a.probe, "GET", s.Gateway+"/debug/instances", s.GatewayKey)
	var data struct {
		Instances []replica `json:"instances"`
	}
	if err != nil || status != http.StatusOK || json.Unmarshal(b, &data) != nil {
		return nil
	}
	out := make([]replica, 0, len(data.Instances))
	for _, r := range data.Instances {
		if r.Model == s.Model {
			out = append(out, r)
		}
	}
	return out
}

func (a *app) safeReplica(v replica) replica {
	v.ID, v.Model, v.Breaker = a.mask.text(v.ID), a.mask.text(v.Model), a.mask.text(v.Breaker)
	if v.SoftPD != nil {
		state := *v.SoftPD
		state.Role = a.mask.text(state.Role)
		v.SoftPD = &state
	}
	return v
}

func sloDeltas(before, after map[string]sloTier) map[string]float64 {
	out := make(map[string]float64, len(sloTiers))
	for _, tier := range sloTiers {
		if delta := countDeltas(before[tier].Outcomes, after[tier].Outcomes, sloOutcomes); delta != nil {
			for _, v := range delta {
				out[tier] += v
			}
		}
	}
	return out
}

func (a *app) observeSLO(ctx context.Context, s siteSettings, before scrape) (map[string]sloTier, map[string]float64) {
	// The gateway finalizes the observation after sending SSE [DONE].
	ctx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()
	base := readSLOTiers(before)
	var stats map[string]sloTier
	var delta map[string]float64
	for {
		after := a.readGatewayScrape(ctx, s)
		if after != nil {
			stats = readSLOTiers(after)
			if before != nil {
				delta = sloDeltas(base, stats)
			}
		}
		if before == nil || delta["gold"] > 0 && delta["best-effort"] > 0 ||
			!waitFor(ctx, time.Now().Add(60*time.Millisecond)) {
			return stats, delta
		}
	}
}

func (a *app) sloAct(j *v2Operation, s siteSettings) (string, string, theaterEvidence, error) {
	before := a.readGatewayScrape(j.ctx, s)
	d := theaterEvidence{Requests: make([]theaterRequest, 0, 2)}
	for _, tier := range []string{"gold", "best-effort"} {
		body := requestPayload(s.Model, "", "答辩回执 "+j.view.ID+"，服务等级 "+tier+"。请回答 OK。", 32, true)
		d.Requests = append(d.Requests, a.sendTheater(j.ctx, s, "SLO · "+tier, tier, body))
	}
	d.SLO, d.SLODeltas = a.observeSLO(j.ctx, s, before)
	status, note, fault, attempts, err := a.theaterFailover(j, s)
	d.Failover, d.Requests = fault, append(d.Requests, attempts...)
	if d.SLODeltas["gold"] > 0 && d.SLODeltas["best-effort"] > 0 {
		note += "。已观测 Gold 与 Best-effort 请求计数增长"
	} else {
		note += "。未取得两档 SLO 计数增量"
		if status == "verified" {
			status = "observed"
		}
	}
	return status, note, d, err
}
