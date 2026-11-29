package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxRequests = 200000

type benchmarkInput struct {
	Kind            string  `json:"kind"`
	Mode            string  `json:"mode"`
	Workload        string  `json:"workload"`
	Path            string  `json:"trace_path,omitempty"`
	UseTraceTiming  bool    `json:"use_trace_timing"`
	Duration        int     `json:"duration_seconds"`
	Warmup          int     `json:"warmup_seconds"`
	Drain           int     `json:"drain_seconds"`
	Concurrency     int     `json:"concurrency"`
	Rate            float64 `json:"rps"`
	Repeat          int     `json:"repeat_percent"`
	RepeatPool      int     `json:"repeat_pool"`
	MaxTokens       int     `json:"max_tokens"`
	Origin          string  `json:"origin,omitempty"`
	Levels          []int   `json:"levels,omitempty"`
	AllowUnverified bool    `json:"allow_unverified_isolation"`
}

func newBenchmarkInput() benchmarkInput {
	return benchmarkInput{
		Kind: "pair", Mode: "open", Workload: "generated", Duration: 20, Warmup: 2, Drain: 10, Concurrency: 32,
		Rate: 10, Repeat: 50, RepeatPool: 4, MaxTokens: 48, Origin: "origin-0", Levels: []int{16, 32, 64, 96, 128},
	}
}

func (p *benchmarkInput) validate(s siteSettings) error {
	if p.Kind != "pair" && p.Kind != "knee" {
		return errors.New("未知压测类型")
	}
	if p.Duration < 1 || p.Duration > 900 || p.Warmup < 0 || p.Warmup > 120 || p.Drain < 1 || p.Drain > 120 {
		return errors.New("发压 1–900 秒，预热 0–120 秒，排空 1–120 秒")
	}
	if p.MaxTokens < 1 || p.MaxTokens > 32768 {
		return errors.New("输出上限须为 1–32768 token")
	}
	if p.Kind == "knee" {
		p.Mode, p.Workload, p.Repeat, p.RepeatPool, p.Path, p.UseTraceTiming = "closed", "generated", 0, 1, "", false
		found := false
		for _, n := range s.Origins {
			found = found || n.ID == p.Origin
		}
		if !found || len(p.Levels) == 0 || len(p.Levels) > 12 || p.Duration > 120 {
			return errors.New("快扫需要一个已配置节点、1–12 个并发档和每档 1–120 秒")
		}
		last := 0
		for _, level := range p.Levels {
			if level <= last || level > 512 {
				return errors.New("并发档须递增且不超过 512")
			}
			last = level
		}
		return nil
	}
	if p.Mode != "open" && p.Mode != "closed" {
		return errors.New("请选择开环或闭环")
	}
	if p.Workload != "generated" && p.Workload != "embedded" && p.Workload != "local" {
		return errors.New("未知工作负载")
	}
	if p.Workload == "local" && strings.TrimSpace(p.Path) == "" {
		return errors.New("请填写本地冻结 JSONL 路径")
	}
	if p.Concurrency < 1 || p.Concurrency > 512 || p.Repeat < 0 || p.Repeat > 100 || p.RepeatPool < 1 || p.RepeatPool > 128 {
		return errors.New("并发须为 1–512，重复占比 0–100%，重复池 1–128")
	}
	if p.UseTraceTiming && (p.Workload == "generated" || p.Mode != "open") {
		return errors.New("保留冻结派发时间需要开环 JSONL")
	}
	if p.Mode == "open" && !p.UseTraceTiming && !(p.Rate >= 0.1 && p.Rate <= 2000 && p.Rate*float64(p.Duration) <= maxRequests) {
		return errors.New("固定速率须为 0.1–2000 RPS，单臂计划最多 200000 条")
	}
	return nil
}

type trialRequest struct {
	ID         string
	AtMS       int64
	Body       []byte
	Stream     bool
	Kind       string
	Expected   string
	ExpectNoL3 bool
}

type workload struct {
	timed, warm []trialRequest
	hash        string
}

func loadWorkload(root, model string, p benchmarkInput) (workload, error) {
	if p.Workload == "generated" {
		return workload{}, nil
	}
	var data []byte
	var err error
	if p.Workload == "embedded" {
		data, err = assets.ReadFile("templates/demo-trace.jsonl")
	} else {
		data, err = readBounded(resolve(root, p.Path), 48<<20)
	}
	if err != nil {
		return workload{}, errors.New("无法读取冻结 JSONL")
	}
	work := workload{hash: digest(data)}
	scan := bufio.NewScanner(bytes.NewReader(data))
	scan.Buffer(make([]byte, 64<<10), 2<<20)
	ids := make(map[string]bool)
	for line := 1; scan.Scan(); line++ {
		if len(bytes.TrimSpace(scan.Bytes())) == 0 {
			continue
		}
		if len(ids) >= maxRequests {
			return workload{}, errors.New("冻结轨迹超过 200000 条")
		}
		var row struct {
			I             *int            `json:"i"`
			ID            json.RawMessage `json:"id"`
			AtMS          int64           `json:"at_ms"`
			ScheduledMS   *int64          `json:"scheduled_ms"`
			Kind          string          `json:"kind"`
			Warmup        bool            `json:"warmup"`
			Prompt        string          `json:"prompt"`
			System        string          `json:"system"`
			MaxTokens     int             `json:"max_tokens"`
			Stream        *bool           `json:"stream"`
			Expected      json.RawMessage `json:"expected"`
			ExpectedL3Hit *bool           `json:"expected_l3_hit"`
			RewriteKind   string          `json:"rewrite_kind"`
			Payload       json.RawMessage `json:"payload"`
		}
		fail := func() (workload, error) {
			return workload{}, fmt.Errorf("冻结 JSONL 第 %d 行的格式、派发时刻或 ID 无效", line)
		}
		if json.Unmarshal(scan.Bytes(), &row) != nil {
			return fail()
		}
		t := trialRequest{ID: strconv.Itoa(line), AtMS: row.AtMS, Stream: row.Stream == nil || *row.Stream, Kind: row.Kind}
		if row.I != nil {
			t.ID = strconv.Itoa(*row.I)
		}
		if len(row.ID) > 0 {
			if json.Unmarshal(row.ID, &t.ID) != nil {
				var n int64
				if json.Unmarshal(row.ID, &n) != nil {
					return fail()
				}
				t.ID = strconv.FormatInt(n, 10)
			}
		}
		if t.ID == "" || len(t.ID) > 120 || ids[t.ID] {
			return fail()
		}
		ids[t.ID] = true
		if row.ScheduledMS != nil {
			t.AtMS = *row.ScheduledMS
		}
		if t.AtMS < 0 || t.AtMS > 86_400_000 {
			return fail()
		}
		if len(row.Expected) > 0 && !bytes.Equal(row.Expected, []byte("null")) {
			if json.Unmarshal(row.Expected, &t.Expected) != nil {
				t.Expected = string(row.Expected)
			}
		}
		t.ExpectNoL3 = (row.ExpectedL3Hit != nil && !*row.ExpectedL3Hit && row.RewriteKind == "negative") || strings.HasPrefix(t.Kind, "hard_")
		if len(row.Payload) > 0 {
			var wire map[string]json.RawMessage
			if json.Unmarshal(row.Payload, &wire) != nil || len(wire["messages"]) == 0 {
				return fail()
			}
			wire["model"], _ = json.Marshal(model)
			t.Stream = false
			if len(wire["stream"]) > 0 && json.Unmarshal(wire["stream"], &t.Stream) != nil {
				return fail()
			}
			t.Body, _ = json.Marshal(wire)
		} else {
			if strings.TrimSpace(row.Prompt) == "" || row.MaxTokens < 0 || row.MaxTokens > 32768 {
				return fail()
			}
			if row.MaxTokens == 0 {
				row.MaxTokens = p.MaxTokens
			}
			t.Body = requestPayload(model, row.System, row.Prompt, row.MaxTokens, t.Stream)
		}
		target := &work.timed
		if row.Warmup {
			target = &work.warm
		}
		if len(*target) > 0 && p.UseTraceTiming && (*target)[len(*target)-1].AtMS > t.AtMS {
			return fail()
		}
		*target = append(*target, t)
	}
	if scan.Err() != nil || len(work.timed) == 0 {
		return workload{}, errors.New("冻结 JSONL 未包含有效测量行或超出单行大小限制")
	}
	return work, nil
}

func generated(p benchmarkInput, model, salt string, idx int, warm bool) trialRequest {
	id := strconv.Itoa(idx)
	kind, label := "new", "N"+id
	if (idx+1)*p.Repeat/100 != idx*p.Repeat/100 {
		kind, label = "repeat", "R"+strconv.Itoa((idx*p.Repeat/100)%p.RepeatPool)
	} else if warm {
		label = "W" + id
	}
	prompt := "现场校准记录 " + salt + " / " + label + "。请用两句中文说明本条记录的编号与回执状态，不调用工具。"
	return trialRequest{ID: id, Kind: kind, Body: requestPayload(model, "", prompt, p.MaxTokens, true), Stream: true}
}

func expectedAnswer(kind, got, want string) bool {
	switch kind {
	case "hot":
		return utf8.RuneCountInString(got) >= 10 && strings.IndexFunc(got, func(c rune) bool {
			return unicode.IsLetter(c) || unicode.IsNumber(c)
		}) >= 0 && strings.ContainsRune(got, '秒')
	case "structured":
		var received, expected any
		return json.Unmarshal([]byte(got), &received) == nil &&
			json.Unmarshal([]byte(want), &expected) == nil && reflect.DeepEqual(received, expected)
	default:
		return strings.TrimSpace(got) == strings.TrimSpace(want)
	}
}
