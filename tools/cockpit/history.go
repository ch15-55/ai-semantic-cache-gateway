package main

import (
	"archive/zip"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type comparison struct {
	SameInputs          bool     `json:"same_inputs"`
	IsolationConfirmed  bool     `json:"isolation_confirmed"`
	Eligible            bool     `json:"eligible"`
	Samples             int      `json:"matched_requests"`
	PairedOriginSamples int      `json:"paired_origin_samples"`
	DirectPairedTPOT    *float64 `json:"direct_paired_tpot_ms"`
	GatewayPairedTPOT   *float64 `json:"gateway_paired_tpot_ms"`
	TTFTGain            *float64 `json:"ttft_p99_reduction_pct"`
	TPOTGain            *float64 `json:"tpot_reduction_pct"`
	Excellent           bool     `json:"excellent_30_20"`
}

func gain(base, observed *float64) *float64 {
	if base == nil || observed == nil || *base <= 0 {
		return nil
	}
	return finite(100 * (*base - *observed) / *base)
}

func excellent(ttft, tpot *float64) bool {
	return ttft != nil && tpot != nil && *ttft >= 30 && *tpot >= 20
}

func compareArms(direct, gateway []observation, dm, gm armSummary, isolated bool) comparison {
	out := comparison{SameInputs: len(direct) > 0 && len(direct) == len(gateway), IsolationConfirmed: isolated}
	byID := make(map[int]observation, len(direct))
	for _, row := range direct {
		byID[row.Sequence] = row
	}
	var dsum, gsum float64
	for _, g := range gateway {
		d, ok := byID[g.Sequence]
		if !ok || d.ID != g.ID || d.PayloadSHA != g.PayloadSHA {
			out.SameInputs = false
			continue
		}
		delete(byID, g.Sequence)
		out.Samples++
		if d.OK && g.OK && d.TPOT != nil && g.TPOT != nil && g.pureOrigin() &&
			(d.Expectation == nil || *d.Expectation) && (g.Expectation == nil || *g.Expectation) {
			out.PairedOriginSamples++
			dsum, gsum = dsum+*d.TPOT, gsum+*g.TPOT
		}
	}
	if out.PairedOriginSamples > 0 {
		out.DirectPairedTPOT = finite(dsum / float64(out.PairedOriginSamples))
		out.GatewayPairedTPOT = finite(gsum / float64(out.PairedOriginSamples))
	}
	out.SameInputs = out.SameInputs && len(byID) == 0
	if out.SameInputs {
		out.TTFTGain = gain(dm.TTFT.P99, gm.TTFT.P99)
		out.TPOTGain = gain(out.DirectPairedTPOT, out.GatewayPairedTPOT)
	}
	out.Eligible = isolated && out.SameInputs && (dm.Planned == 0 || dm.Offered == dm.Planned) &&
		(gm.Planned == 0 || gm.Offered == gm.Planned) && dm.TTFT.N == dm.Offered && gm.TTFT.N == gm.Offered &&
		dm.WrongAnswers == 0 && gm.WrongAnswers == 0 && gm.BadHits == 0 && !dm.DrainTimedOut && !gm.DrainTimedOut &&
		out.PairedOriginSamples > 0
	out.Excellent = out.Eligible && excellent(out.TTFTGain, out.TPOTGain)
	return out
}

func (a *app) safeTopology(s topology) topology {
	s.Gateway, s.Model = a.mask.text(s.Gateway), a.mask.text(s.Model)
	s.Redis, s.Embedding, s.Reranker = a.mask.text(s.Redis), a.mask.text(s.Embedding), a.mask.text(s.Reranker)
	s.Binary, s.ConfigPath = a.mask.text(s.Binary), a.mask.text(s.ConfigPath)
	s.Origins = append([]origin{}, s.Origins...)
	for i, n := range s.Origins {
		s.Origins[i] = origin{a.mask.text(n.ID), a.mask.text(n.URL)}
	}
	return s
}

func (a *app) snapshotConfig(dir string, s siteSettings) error {
	source := "控制台设置的 YAML；用于连接既有网关时由现场操作员确认与运行版本一致"
	var err error
	if path := a.process.view().Config; path != "" {
		s.managed = path
		source = "控制台启动本地网关使用的 YAML"
	}
	doc, err := configSource(s, "")
	data := []byte("# " + source + "\n")
	if err == nil {
		a.mask.config(doc, false)
		a.mask.config(doc, true)
		content, yerr := yaml.Marshal(doc)
		if yerr == nil {
			data = append(data, content...)
		} else {
			err = yerr
		}
	}
	if err != nil {
		data = append(data, []byte("# 无法读取所选 YAML\n")...)
	}
	if os.WriteFile(filepath.Join(dir, "config.yaml"), data, 0600) != nil {
		return errors.New("无法保存配置快照")
	}
	if err != nil {
		return errors.New("所选网关 YAML 未能生成配置快照")
	}
	return nil
}

var runIDPattern = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}-[a-f0-9]{10}$`)
var evidenceFiles = []string{"summary.json", "comparison.csv", "report.md", "config.yaml", "requests.jsonl", "run-logs.jsonl"}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return atomicWrite(path, append(b, '\n'))
}

func atomicWrite(path string, b []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".cockpit-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, writeErr := tmp.Write(b)
	closeErr := tmp.Close()
	if writeErr != nil {
		return writeErr
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(tmp.Name(), path)
}

func val(p *float64) string {
	if p == nil {
		return "—"
	}
	return strconv.FormatFloat(*p, 'f', 2, 64)
}

func (a *app) saveRun(dir string, s runSummary, since uint64) error {
	var b bytes.Buffer
	w := csv.NewWriter(&b)
	w.Write([]string{"arm", "concurrency", "issue_s", "drain_s", "offered", "success", "client_dropped", "failed", "rps", "ttft_p99_ms", "tpot_mean_ms", "tpot_p99_ms", "tpot_valid", "tpot_excluded", "answer_checked", "wrong_answers", "unexpected_hits"})
	for _, m := range s.Arms {
		i := strconv.Itoa
		w.Write([]string{m.Name, i(m.Concurrency), fmt.Sprintf("%.3f", m.IssueSeconds), fmt.Sprintf("%.3f", m.DrainSeconds), i(m.Offered), i(m.Success), i(m.Dropped), i(m.Failures),
			fmt.Sprintf("%.2f", m.RPS), val(m.TTFT.P99), val(m.TPOT.Mean), val(m.TPOT.P99), i(m.TPOT.N), i(m.Offered - m.TPOT.N), i(m.ExpectedChecked), i(m.WrongAnswers), i(m.BadHits)})
	}
	w.Flush()
	if err := os.WriteFile(filepath.Join(dir, "comparison.csv"), b.Bytes(), 0600); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "report.md"), []byte(markdown(s)), 0600); err != nil {
		return err
	}
	logs, err := os.Create(filepath.Join(dir, "run-logs.jsonl"))
	if err != nil {
		return err
	}
	enc := json.NewEncoder(logs)
	logRows, _ := a.process.log.snapshot()
	writeErr := enc.Encode(map[string]any{"time": s.Started, "run_id": s.ID, "event": "run_started", "command": s.Options.Kind})
	for _, receipt := range s.Isolation {
		if writeErr == nil {
			writeErr = enc.Encode(receipt)
		}
	}
	for _, line := range logRows {
		if writeErr == nil && line.Seq > since {
			line.Text = a.mask.text(line.Text)
			writeErr = enc.Encode(line)
		}
	}
	if writeErr == nil {
		writeErr = enc.Encode(map[string]any{"time": s.Finished, "run_id": s.ID, "event": s.Status, "detail": s.Error})
	}
	closeErr := logs.Close()
	if writeErr != nil {
		return writeErr
	}
	if closeErr != nil {
		return closeErr
	}
	return writeJSON(filepath.Join(dir, "summary.json"), s)
}

func markdown(s runSummary) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# RouteCache 现场压测战报 · %s\n\n", s.ID)
	fmt.Fprintf(&b, "状态 **%s**。模型 `%s`。%d 个 Direct 副本。开始 %s，完成 %s。\n\n", s.Status, strings.ReplaceAll(s.Site.Model, "`", ""), len(s.Site.Origins), siteTime(s.Started), siteTime(s.Finished))
	fmt.Fprintf(&b, "流量模式 **%s**，工作负载 **%s**。发压上限 %d 秒，预热上限 %d 秒，排空上限 %d 秒。\n\n", s.Options.Mode, s.Options.Workload, s.Options.Duration, s.Options.Warmup, s.Options.Drain)
	if s.TraceSHA != "" {
		fmt.Fprintf(&b, "轨迹 SHA-256 `%s`。\n\n", s.TraceSHA)
	}
	if s.Error != "" {
		fmt.Fprintf(&b, "%s。\n\n", s.Error)
	}
	b.WriteString("## 吞吐与时延\n\n| 阶段 | 成功 / 计划 | 客户端欠发 | 失败 | RPS | TTFT P99 (ms) | TPOT 平均 (ms/tok) | TPOT P99 (ms/tok) | 真实答案检查 / 错答 |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, m := range s.Arms {
		fmt.Fprintf(&b, "| %s | %d / %d | %d | %d | %.2f | %s | %s | %s | %d / %d |\n", m.Name, m.Success, m.Offered, m.Dropped, m.Failures, m.RPS, val(m.TTFT.P99), val(m.TPOT.Mean), val(m.TPOT.P99), m.ExpectedChecked, m.WrongAnswers)
	}
	b.WriteString("\n## D12 · TPOT 样本覆盖\n\n")
	b.WriteString("客户端从首段到末段可见内容计时，除以 usage 的 completion_tokens − 1。发压前的排队时间已在解码窗口外。\n\n")
	for _, m := range s.Arms {
		var details []string
		for name, n := range m.Excluded {
			details = append(details, fmt.Sprintf("`%s` %d", name, n))
		}
		sort.Strings(details)
		fmt.Fprintf(&b, "- **%s** 有效 %d，剔除 %d / %d。%s\n", m.Name, m.TPOT.N, m.Offered-m.TPOT.N, m.Offered, strings.Join(details, "、"))
	}
	if c := s.Comparison; c != nil {
		b.WriteString("\n## 30/20 双臂对照\n\n")
		fmt.Fprintf(&b, "- TTFT P99 降幅 **%s%%**，目标 ≥30%%。\n- 同回源平均 TPOT 降幅 **%s%%**，目标 ≥20%%。\n", val(c.TTFTGain), val(c.TPOTGain))
		fmt.Fprintf(&b, "- 请求体哈希匹配 %d 条，纯回源 TPOT 配对 %d 条，配对均值为 Direct %s 与 Gateway %s ms/tok。\n", c.Samples, c.PairedOriginSamples, val(c.DirectPairedTPOT), val(c.GatewayPairedTPOT))
		fmt.Fprintf(&b, "- 同输入 **%t**，独立复位 **%t**，参考门槛有效 **%t**，30/20 卓越达标 **%t**。\n", c.SameInputs, c.IsolationConfirmed, c.Eligible, c.Excellent)
	}
	if s.Options.Kind == "knee" {
		b.WriteString("\n## 单副本并发标定\n\n")
		if s.Knee != nil {
			fmt.Fprintf(&b, "建议 `max_concurrency_per_instance = %d`。", *s.Knee)
		}
		fmt.Fprintf(&b, "%s。\n", s.KneeReason)
	}
	b.WriteString("\n## 复位与排空回执\n\n")
	for _, r := range s.Isolation {
		fmt.Fprintf(&b, "- %s · %s · 确认 %t · %s\n", r.Stage, r.Target, r.Confirmed, r.Detail)
	}
	for _, m := range s.Arms {
		fmt.Fprintf(&b, "- %s 排空 %.3f 秒，超时 %t。\n", m.Name, m.DrainSeconds, m.DrainTimedOut)
	}
	return b.String()
}

func siteTime(t time.Time) string {
	return t.In(time.FixedZone("CST", 8*60*60)).Format(time.RFC3339)
}

func (a *app) openRun(id string) (*os.Root, error) {
	if !runIDPattern.MatchString(id) {
		return nil, os.ErrNotExist
	}
	root, err := os.OpenRoot(a.runs)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return root.OpenRoot(id)
}

func (a *app) readSummary(id string) (runSummary, error) {
	var s runSummary
	root, err := a.openRun(id)
	if err != nil {
		return s, err
	}
	defer root.Close()
	f, err := root.Open("summary.json")
	if err != nil {
		return s, err
	}
	defer f.Close()
	err = json.NewDecoder(io.LimitReader(f, 2<<20)).Decode(&s)
	if err == nil && s.ID != id {
		err = errors.New("archive ID mismatch")
	}
	return s, err
}

func (a *app) listRuns(w http.ResponseWriter, r *http.Request) {
	entries, err := os.ReadDir(a.runs)
	if err != nil {
		problem(w, 500, "无法读取历史目录")
		return
	}
	rows := make([]runSummary, 0)
	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		if entry.IsDir() {
			if v, err := a.readSummary(entry.Name()); err == nil {
				rows = append(rows, v)
			}
		}
	}
	ok(w, map[string]any{"runs": rows, "baseline_id": a.baselineID()})
}

func (a *app) runDetails(w http.ResponseWriter, r *http.Request) {
	s, err := a.readSummary(r.PathValue("id"))
	if err != nil {
		problem(w, 404, "未找到已归档运行")
		return
	}
	ok(w, s)
}

func (a *app) exportRun(w http.ResponseWriter, r *http.Request) {
	id, kind := r.PathValue("id"), r.PathValue("format")
	if _, err := a.readSummary(id); err != nil {
		problem(w, 404, "未找到已归档运行")
		return
	}
	root, err := a.openRun(id)
	if err != nil {
		problem(w, 404, "未找到已归档运行")
		return
	}
	defer root.Close()
	if kind == "report.md" {
		f, err := root.Open("report.md")
		if err != nil {
			problem(w, 404, "战报不可用")
			return
		}
		defer f.Close()
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", id+".md"))
		_, _ = io.Copy(w, f)
		return
	}
	if kind != "evidence.zip" {
		problem(w, 404, "未知导出格式")
		return
	}
	files := make([]*os.File, 0, len(evidenceFiles))
	defer func() {
		for _, f := range files {
			f.Close()
		}
	}()
	for _, name := range evidenceFiles {
		f, err := root.Open(name)
		if err != nil {
			problem(w, 409, "证据归档不完整")
			return
		}
		files = append(files, f)
	}
	w.Header().Set("Content-Type", "application/zip")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", id+".zip"))
	archive := zip.NewWriter(w)
	defer archive.Close()
	for i, f := range files {
		entry, err := archive.Create(evidenceFiles[i])
		if err != nil {
			return
		}
		if _, err := io.Copy(entry, f); err != nil {
			return
		}
	}
}

func (a *app) baselineID() string {
	b, err := readBounded(filepath.Join(a.runs, "baseline.txt"), 100)
	id := strings.TrimSpace(string(b))
	if err != nil || !runIDPattern.MatchString(id) {
		return ""
	}
	return id
}

func (a *app) storeBaseline(id string) error {
	return atomicWrite(filepath.Join(a.runs, "baseline.txt"), []byte(id+"\n"))
}

func (a *app) setBaseline(w http.ResponseWriter, r *http.Request) {
	var input struct {
		ID string `json:"id"`
	}
	if !readInput(w, r, &input) || !a.idle(w) {
		return
	}
	defer a.ops.Unlock()
	if input.ID != "" {
		s, err := a.readSummary(input.ID)
		if err != nil || s.Options.Kind != "pair" || s.Status != "done" || len(s.Arms) != 2 || s.Arms[0].TTFT.N == 0 {
			problem(w, 400, "请选择已完成且具有 Direct 时延样本的双臂报告")
			return
		}
	}
	if a.storeBaseline(input.ID) != nil {
		problem(w, 500, "无法保存基线")
		return
	}
	ok(w, map[string]string{"baseline_id": input.ID})
}

func (a *app) liveComparison(s siteSettings, p chartPoint) map[string]any {
	id := a.baselineID()
	report, err := a.readSummary(id)
	out := map[string]any{"id": id, "ttft_p99_reduction_pct": nil, "tpot_reduction_pct": nil, "excellent_30_20": false}
	if err != nil || len(report.Arms) != 2 {
		return out
	}
	out["matches_site"] = report.Site.Gateway == s.Gateway && report.Site.Model == s.Model && slices.Equal(report.Site.Origins, s.Origins)
	if out["matches_site"] != true {
		return out
	}
	direct := report.Arms[0]
	directTPOT := direct.TPOT.Mean
	if report.Comparison != nil && report.Comparison.DirectPairedTPOT != nil {
		directTPOT = report.Comparison.DirectPairedTPOT
	}
	ttft, tpot := gain(direct.TTFT.P99, p.P99), gain(directTPOT, p.TPOT)
	out["ttft_p99_reduction_pct"], out["tpot_reduction_pct"] = ttft, tpot
	out["excellent_30_20"] = report.Comparison != nil && report.Comparison.Eligible && excellent(ttft, tpot)
	return out
}
