package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

const configLimit = 2 << 20

var templates = map[string]string{
	"main":   "config.ppu32k.example.yaml",
	"compat": "config.ppu32k.compat.example.yaml",
	"cpu":    "config.ppu32k.cpu-fallback.yaml",
}

type fieldSpec struct {
	path string
	tag  string
}

var editFields = []fieldSpec{
	{"routing.kv_capacity_tokens", "!!int"},
	{"routing.max_concurrency_per_instance", "!!int"},
	{"cache.l3.overlap_upstream", "!!bool"},
	{"cache.l3.mode", "!!str"},
	{"cache.l3.max_prompt_tokens", "!!int"},
	{"routing.affinity_queue_spill.sticky_secondary", "!!bool"},
	{"upstream.unencrypted_http2", "!!bool"},
}

type configUpdate struct {
	Template string                     `json:"template"`
	Fields   map[string]json.RawMessage `json:"fields"`
	Restart  bool                       `json:"restart"`
}

func readBounded(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errors.New("文件类型或大小无效")
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if int64(len(b)) > limit {
		return nil, errors.New("文件超出大小上限")
	}
	return b, err
}

func scalar(tag, value string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: tag, Value: value}
}

func yamlField(root *yaml.Node, path string, value *yaml.Node) (*yaml.Node, error) {
	n := root
	if n.Kind == yaml.DocumentNode && len(n.Content) == 1 {
		n = n.Content[0]
	}
	parts := strings.Split(path, ".")
	for i, k := range parts {
		if n.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("%s 不是 YAML 映射", strings.Join(parts[:i], "."))
		}
		pos := -1
		for j := 0; j < len(n.Content); j += 2 {
			if n.Content[j].Value == k {
				pos = j + 1
				break
			}
		}
		if pos < 0 {
			if value == nil {
				return nil, nil
			}
			n.Content = append(n.Content, scalar("!!str", k), &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"})
			pos = len(n.Content) - 1
		}
		n = n.Content[pos]
		if i == len(parts)-1 && value != nil {
			value.HeadComment, value.LineComment, value.FootComment = n.HeadComment, n.LineComment, n.FootComment
			*n = *value
		}
	}
	return n, nil
}

func parseYAML(data []byte) (*yaml.Node, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if dec.Decode(&doc) != nil || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode || dec.Decode(new(yaml.Node)) != io.EOF {
		return nil, errors.New("网关 YAML 无效或包含多个文档")
	}
	return &doc, nil
}

func configSource(s siteSettings, chosen string) (*yaml.Node, error) {
	var b []byte
	var err error
	switch {
	case chosen == "file":
		b, err = readBounded(s.ConfigPath, configLimit)
	case chosen != "":
		name, exists := templates[chosen]
		if !exists {
			return nil, errors.New("未知的 PPU32K 模板")
		}
		b, err = assets.ReadFile("templates/" + name)
	case s.managed != "":
		b, err = readBounded(s.managed, configLimit)
	case s.template != "":
		b, err = assets.ReadFile("templates/" + templates[s.template])
	default:
		b, err = readBounded(s.ConfigPath, configLimit)
	}
	if err != nil {
		return nil, errors.New("无法读取网关 YAML")
	}
	return parseYAML(b)
}

func expressions(s siteSettings, doc *yaml.Node) error {
	if len(s.Origins) != 4 {
		return errors.New("PPU32K 模板需要配置 4 个 Direct 副本")
	}
	if s.GatewayAdminKey != "" {
		key := scalar("!!str", "${ROUTECACHE_GATEWAY_ADMIN_KEY}")
		key.Style = yaml.DoubleQuotedStyle
		_, err := yamlField(doc, "auth.admin_api_keys", &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq", Content: []*yaml.Node{key}})
		if err != nil {
			return err
		}
	}
	if s.RedisKey != "" {
		key := scalar("!!str", "${COCKPIT_REDIS_KEY}")
		key.Style = yaml.DoubleQuotedStyle
		if _, err := yamlField(doc, "cache.l2.redis_password", key); err != nil {
			return err
		}
	}
	return nil
}

func (a *app) getConfig(w http.ResponseWriter, r *http.Request) {
	s := a.siteView()
	doc, err := configSource(s, r.URL.Query().Get("template"))
	if err != nil {
		problem(w, 400, err.Error())
		return
	}
	vals := make(map[string]any)
	for _, f := range editFields {
		n, _ := yamlField(doc, f.path, nil)
		if n == nil || n.Kind != yaml.ScalarNode {
			continue
		}
		var value any
		if n.Decode(&value) == nil {
			if str, isString := value.(string); isString {
				// Mode can be expressed with an environment variable; the editor
				// only returns the public, supported literal choices.
				if str != "shadow" && str != "enforce" {
					continue
				}
			}
			vals[f.path] = value
		}
	}
	ok(w, map[string]any{"fields": vals, "template": s.template, "managed_config": s.managed, "running_config": a.process.view().Config})
}

func applyFields(doc *yaml.Node, fields map[string]json.RawMessage) error {
	recognized := 0
	for _, f := range editFields {
		raw, exists := fields[f.path]
		if !exists {
			continue
		}
		recognized++
		if string(raw) == "null" {
			return fmt.Errorf("%s 需要有效值", f.path)
		}
		var value string
		switch f.tag {
		case "!!bool":
			var b bool
			if json.Unmarshal(raw, &b) != nil {
				return fmt.Errorf("%s 需要布尔值", f.path)
			}
			value = strconv.FormatBool(b)
		case "!!int":
			var n int64
			if json.Unmarshal(raw, &n) != nil || n < 0 {
				return fmt.Errorf("%s 需要非负整数", f.path)
			}
			value = strconv.FormatInt(n, 10)
		case "!!str":
			if json.Unmarshal(raw, &value) != nil || (value != "shadow" && value != "enforce") {
				return fmt.Errorf("%s 仅支持 shadow 或 enforce", f.path)
			}
		}
		if _, err := yamlField(doc, f.path, scalar(f.tag, value)); err != nil {
			return err
		}
	}
	if recognized != len(fields) {
		return errors.New("包含未开放编辑的配置项")
	}
	return nil
}

func gatewayEnv(root string, s siteSettings) []string {
	overrides := map[string]string{
		"MAAS_GATEWAY_PROJECT_ROOT":    root,
		"ROUTECACHE_PPU_MODEL":         s.Model,
		"ROUTECACHE_GATEWAY_KEY":       s.GatewayKey,
		"ROUTECACHE_GATEWAY_ADMIN_KEY": s.GatewayAdminKey,
		"ROUTECACHE_DIRECT_KEY":        s.DirectKey,
		"ROUTECACHE_PPU_REDIS_ADDR":    s.Redis,
		"ROUTECACHE_PPU_EMBEDDING":     s.Embedding,
		"ROUTECACHE_PPU_RERANKER":      s.Reranker,
		"COCKPIT_REDIS_KEY":            s.RedisKey,
	}
	for i, n := range s.Origins {
		key := "ROUTECACHE_PPU_ORIGIN"
		if i > 0 {
			key += "_" + strconv.Itoa(i)
		}
		overrides[key] = n.URL
	}
	var env []string
	for _, e := range os.Environ() {
		key, _, _ := strings.Cut(e, "=")
		if _, replaced := overrides[strings.ToUpper(key)]; !replaced &&
			!strings.EqualFold(key, "COCKPIT_ADMIN_TOKEN") && !strings.EqualFold(key, v3TokenEnv) {
			env = append(env, e)
		}
	}
	for k, v := range overrides {
		env = append(env, k+"="+v)
	}
	return env
}

func (a *app) checkConfig(ctx context.Context, s siteSettings, path string, doc *yaml.Node) error {
	a.mask.config(doc, false)
	info, err := os.Stat(s.Binary)
	if err != nil || !info.Mode().IsRegular() {
		return errors.New("网关可执行文件不可读")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, s.Binary, "-config", path, "-check-config")
	cmd.Dir, cmd.Env = a.root, gatewayEnv(a.root, s)
	hideCommand(cmd)
	out := &logWriter{stream: "check-config", log: &a.process.log}
	cmd.Stdout, cmd.Stderr = out, out
	err = cmd.Run()
	out.flush()
	if err != nil {
		if ctx.Err() != nil {
			return errors.New("网关配置校验超时或已取消")
		}
		return errors.New("网关 -check-config 未通过，请查看脱敏日志")
	}
	return nil
}

func (a *app) saveConfig(ctx context.Context, s siteSettings, doc *yaml.Node) (string, error) {
	b, err := yaml.Marshal(doc)
	if err != nil {
		return "", errors.New("无法序列化网关 YAML")
	}
	tmp, err := os.CreateTemp(a.runs, ".validate-*.yaml")
	if err != nil {
		return "", errors.New("无法创建待校验配置")
	}
	defer os.Remove(tmp.Name())
	_, writeErr := tmp.Write(b)
	closeErr := tmp.Close()
	if writeErr != nil || closeErr != nil {
		return "", errors.New("无法写入待校验配置")
	}
	if err := a.checkConfig(ctx, s, tmp.Name(), doc); err != nil {
		return "", err
	}
	path := filepath.Join(a.runs, "gateway-config-"+strconv.FormatInt(time.Now().UnixNano(), 10)+".yaml")
	if os.Rename(tmp.Name(), path) != nil {
		return "", errors.New("无法应用已校验配置")
	}
	return path, nil
}

func (a *app) putConfig(w http.ResponseWriter, r *http.Request) {
	var in configUpdate
	if !readInput(w, r, &in) || !a.idle(w) {
		return
	}
	defer a.ops.Unlock()
	s := a.siteView()
	doc, err := configSource(s, in.Template)
	if err == nil {
		err = applyFields(doc, in.Fields)
	}
	if err == nil && ((in.Template != "" && in.Template != "file") || (in.Template == "" && s.template != "" && s.managed == "")) {
		err = expressions(s, doc)
	}
	if err != nil {
		problem(w, 400, err.Error())
		return
	}
	path, err := a.saveConfig(r.Context(), s, doc)
	if err != nil {
		problem(w, 422, err.Error())
		return
	}
	s.managed = path
	if in.Template == "file" {
		s.template = ""
	} else if in.Template != "" {
		s.template = in.Template
	}
	a.setSite(s)
	if in.Restart {
		if err := a.restartGateway(r.Context(), s); err != nil {
			httpJSON(w, 409, map[string]any{"error": err.Error(), "managed_config": path})
			return
		}
	}
	a.getConfig(w, r)
}

type processView struct {
	Running bool   `json:"running"`
	PID     int    `json:"pid,omitempty"`
	Config  string `json:"config,omitempty"`
}

type gatewayProcess struct {
	mu     sync.Mutex
	child  *os.Process
	done   chan struct{}
	config string
	log    lineRing
}

func (p *gatewayProcess) view() processView {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.child == nil {
		return processView{}
	}
	return processView{Running: true, PID: p.child.Pid, Config: p.config}
}

func (p *gatewayProcess) start(root, path, listen string, s siteSettings) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.child != nil {
		return errors.New("受管网关已经运行")
	}
	cmd := exec.Command(s.Binary, "-config", path, "-listen", listen)
	cmd.Dir, cmd.Env = root, gatewayEnv(root, s)
	prepareGateway(cmd)
	stdout := &logWriter{stream: "stdout", log: &p.log}
	stderr := &logWriter{stream: "stderr", log: &p.log}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if err := cmd.Start(); err != nil {
		return errors.New("无法启动网关进程")
	}
	p.child, p.done, p.config = cmd.Process, make(chan struct{}), path
	go func() {
		err := cmd.Wait()
		stdout.flush()
		stderr.flush()
		p.mu.Lock()
		defer p.mu.Unlock()
		if err != nil {
			p.log.add("cockpit", "受管网关异常退出")
		} else {
			p.log.add("cockpit", "受管网关已退出")
		}
		p.child = nil
		close(p.done)
	}()
	return nil
}

func (p *gatewayProcess) stop() error {
	p.mu.Lock()
	child, done := p.child, p.done
	p.mu.Unlock()
	if child == nil {
		return nil
	}
	err := interruptGateway(child)
	if err == nil {
		timer := time.NewTimer(12 * time.Second)
		defer timer.Stop()
		select {
		case <-done:
			return nil
		case <-timer.C:
		}
	}
	select {
	case <-done:
		return nil
	default:
	}
	_ = child.Kill()
	select {
	case <-done:
		return errors.New("网关优雅退出未完成，受管进程已强制终止")
	case <-time.After(2 * time.Second):
		return errors.New("无法确认受管进程退出")
	}
}

func (a *app) startGateway(ctx context.Context, s siteSettings) error {
	if a.process.view().Running {
		return errors.New("受管网关已经运行")
	}
	u, err := parseAddress(s.Gateway)
	if err != nil || u.Scheme != "http" || u.Path != "" || !loopback(u.Hostname()) || u.Port() == "" || u.Port() == "0" {
		return errors.New("进程托管需要带端口的本机 HTTP Gateway 地址")
	}
	if conn, err := net.DialTimeout("tcp", u.Host, 350*time.Millisecond); err == nil {
		conn.Close()
		return errors.New("Gateway 端口已被占用")
	}
	path := s.managed
	if path == "" {
		path = s.ConfigPath
	}
	doc, err := configSource(s, "")
	if err != nil {
		return err
	}
	if s.template != "" && s.managed == "" {
		if err := expressions(s, doc); err != nil {
			return err
		}
		path, err = a.saveConfig(ctx, s, doc)
		if err != nil {
			return err
		}
		s.managed = path
		a.setSite(s)
	} else if err := a.checkConfig(ctx, s, path, doc); err != nil {
		return err
	}
	if err := a.process.start(a.root, path, u.Host, s); err != nil {
		return err
	}
	check, stop := context.WithTimeout(ctx, 12*time.Second)
	defer stop()
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for a.process.view().Running {
		b, status, _ := fetch(check, a.probe, "GET", s.Gateway+"/healthz", "")
		if status == 200 && jsonString(b, "status") == "ok" {
			return nil
		}
		select {
		case <-check.Done():
			_ = a.process.stop()
			return errors.New("网关启动后未在时限内通过 /healthz")
		case <-ticker.C:
		}
	}
	return errors.New("网关进程提前退出，请查看脱敏日志")
}

func (a *app) restartGateway(ctx context.Context, s siteSettings) error {
	if err := a.process.stop(); err != nil {
		return err
	}
	return a.startGateway(ctx, s)
}

func (a *app) gatewayIdle(ctx context.Context, s siteSettings) error {
	b, status, err := fetch(ctx, a.probe, "GET", s.Gateway+"/debug/pressure", s.GatewayKey)
	if err != nil || status != 200 {
		return errors.New("无法确认网关在途状态")
	}
	var pressure struct {
		InFlight *int64 `json:"in_flight"`
	}
	if json.Unmarshal(b, &pressure) != nil || pressure.InFlight == nil || *pressure.InFlight != 0 {
		return errors.New("网关仍有在途请求或在途状态不可用")
	}
	return nil
}

func (a *app) gatewayReset(ctx context.Context, s siteSettings, component string) error {
	if component == "instances" {
		if err := a.gatewayIdle(ctx, s); err != nil {
			return err
		}
	}
	b, status, err := fetch(ctx, a.probe, "POST", s.Gateway+"/debug/"+component+"?action=reset", s.GatewayAdminKey)
	if err != nil || status != 200 || !jsonTrue(b, "ok") {
		return fmt.Errorf("网关 %s 复位未确认（HTTP %d），请核对管理密钥及组件状态", component, status)
	}
	return nil
}

func (a *app) gatewayAction(w http.ResponseWriter, r *http.Request) {
	if !a.idle(w) {
		return
	}
	defer a.ops.Unlock()
	s := a.siteView()
	var err error
	switch r.PathValue("action") {
	case "start":
		err = a.startGateway(r.Context(), s)
	case "stop":
		err = a.process.stop()
	case "restart":
		err = a.restartGateway(r.Context(), s)
	case "reset-cache":
		err = a.gatewayReset(r.Context(), s, "cache")
	case "reset-instances":
		err = a.gatewayReset(r.Context(), s, "instances")
	default:
		problem(w, 404, "未知网关操作")
		return
	}
	if err != nil {
		problem(w, 409, err.Error())
		return
	}
	ok(w, map[string]any{"ok": true, "process": a.process.view()})
}

type logLine struct {
	Seq    uint64    `json:"seq"`
	Time   time.Time `json:"time"`
	Stream string    `json:"stream"`
	Text   string    `json:"text"`
}

type lineRing struct {
	mu    sync.Mutex
	seq   uint64
	lines [200]logLine
	mask  *redactor
}

func (l *lineRing) add(stream, text string) {
	text = strings.TrimSpace(text)
	if text == "" {
		return
	}
	if l.mask != nil {
		var record map[string]any
		if json.Unmarshal([]byte(text), &record) == nil && record != nil {
			b, _ := json.Marshal(l.mask.value(record))
			text = string(b)
		} else {
			text = l.mask.text(text)
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seq++
	l.lines[(l.seq-1)%uint64(len(l.lines))] = logLine{l.seq, time.Now(), stream, text}
}

func (l *lineRing) snapshot() ([]logLine, uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	total := min(l.seq, uint64(len(l.lines)))
	result := make([]logLine, 0, total)
	for i := l.seq - total; i < l.seq; i++ {
		result = append(result, l.lines[i%uint64(len(l.lines))])
	}
	return result, l.seq
}

type logWriter struct {
	stream  string
	log     *lineRing
	line    []byte
	tooLong bool
}

func (w *logWriter) Write(p []byte) (int, error) {
	length := len(p)
	for len(p) > 0 {
		part, rest, end := bytes.Cut(p, []byte{'\n'})
		if !w.tooLong && len(w.line)+len(part) <= 32<<10 {
			w.line = append(w.line, part...)
		} else {
			w.tooLong = true
		}
		if end {
			w.flush()
		}
		p = rest
	}
	return length, nil
}

func (w *logWriter) flush() {
	if w.tooLong {
		w.log.add(w.stream, "日志超过单行大小上限")
	} else {
		w.log.add(w.stream, string(w.line))
	}
	w.line = w.line[:0]
	w.tooLong = false
}
