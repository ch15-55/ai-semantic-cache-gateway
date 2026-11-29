package main

import (
	"context"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"
)

//go:embed static/* templates/*
var assets embed.FS

type app struct {
	ctx                    context.Context
	root, runs, adminToken string
	probe                  *http.Client
	mask                   *redactor
	ops                    sync.Mutex
	settingsMu             sync.RWMutex
	site                   siteSettings
	process                gatewayProcess
	monitor                monitorState
	jobs                   jobState
	v2                     v2Operations
	v3                     v3Control
}

func main() {
	if len(os.Args) == 3 && os.Args[1] == "--internal-console-break" {
		if err := sendConsoleBreak(os.Args[2]); err != nil {
			os.Exit(1)
		}
		return
	}
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run() error {
	listen := flag.String("listen", "127.0.0.1:18099", "控制台监听地址")
	root := flag.String("project-root", ".", "网关项目根目录")
	runs := flag.String("runs-dir", "cockpit-runs", "历史和受管配置目录")
	binary := flag.String("gateway", "", "网关可执行文件路径")
	config := flag.String("config", "", "网关 YAML 路径")
	token := flag.String("admin-token", os.Getenv("COCKPIT_ADMIN_TOKEN"), "可选写操作令牌")
	flag.Parse()
	host, _, err := net.SplitHostPort(*listen)
	if err != nil || (!loopback(host) && *token == "") {
		return errors.New("请指定有效的监听地址。非回环地址需要配置控制台管理令牌")
	}
	project, err := filepath.Abs(*root)
	if err != nil {
		return errors.New("无法解析项目根目录")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	a, err := newApp(ctx, project, resolve(project, *runs), *token, *binary, *config)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return errors.New("控制台端口无法监听")
	}
	srv := &http.Server{
		Handler: a.handler(loopback(host)), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second,
	}
	listening := make(chan error, 1)
	go func() { listening <- srv.Serve(listener) }()
	log.Printf("RouteCache Cockpit v3.0 http://%s", listener.Addr())
	select {
	case <-ctx.Done():
	case err := <-listening:
		cancel()
		if !errors.Is(err, http.ErrServerClosed) {
			log.Print("控制台 HTTP 服务已退出")
		}
	}
	shutdown, stop := context.WithTimeout(context.Background(), 4*time.Second)
	defer stop()
	if srv.Shutdown(shutdown) != nil {
		_ = srv.Close()
	}
	if job := a.jobs.active(); job != nil {
		job.cancel()
		<-job.done
	}
	a.stopV2()
	a.ops.Lock()
	defer a.ops.Unlock()
	if err := a.process.stop(); err != nil {
		log.Print(err)
	}
	a.probe.CloseIdleConnections()
	return nil
}

func newApp(ctx context.Context, root, runs, token, binary, config string) (*app, error) {
	if err := os.MkdirAll(runs, 0700); err != nil {
		return nil, errors.New("无法创建压测归档目录")
	}
	s := siteDefaults(root, binary, config)
	if err := validateTopology(&s.topology, root); err != nil {
		return nil, err
	}
	a := &app{ctx: ctx, root: root, runs: runs, adminToken: token, probe: newClient(24), mask: &redactor{}, site: s}
	a.v3 = v3Control{
		gateway: s.Gateway, token: os.Getenv(v3TokenEnv),
		defaultTenant: strings.TrimSpace(os.Getenv("COCKPIT_GATEWAY_TENANT")),
	}
	if token != "" && a.v3.token == token {
		return nil, errors.New("网关管理密钥须与控制台登录令牌分开配置")
	}
	a.mask.add(token)
	a.mask.add(a.v3.token)
	a.mask.add(s.secrets()...)
	a.mask.addEnvironment()
	a.process.log.mask = a.mask
	return a, nil
}

func loopback(host string) bool {
	host = strings.Trim(host, "[]")
	ip := net.ParseIP(host)
	return strings.EqualFold(host, "localhost") || (ip != nil && ip.IsLoopback())
}

func resolve(root, path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(root, path)
}

func httpJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
func ok(w http.ResponseWriter, v any) { httpJSON(w, http.StatusOK, v) }
func problem(w http.ResponseWriter, code int, msg string) {
	httpJSON(w, code, map[string]string{"error": msg})
}

func readInput(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 512<<10)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if dec.Decode(v) != nil || dec.Decode(new(any)) != io.EOF {
		problem(w, 400, "请求 JSON 格式无效")
		return false
	}
	return true
}

func (a *app) idle(w http.ResponseWriter) bool {
	if !a.ops.TryLock() {
		problem(w, 409, "控制台正在执行其它操作")
		return false
	}
	if a.jobs.active() != nil {
		a.ops.Unlock()
		problem(w, 409, "压测仍在运行或排空")
		return false
	}
	return true
}

func (a *app) handler(local bool) http.Handler {
	mux := http.NewServeMux()
	static, _ := fs.Sub(assets, "static")
	mux.Handle("GET /{$}", http.FileServerFS(static))
	for _, name := range []string{"app.css", "app.js", "favicon.svg", "v2.css", "v2.js", "v3.css", "v3.js"} {
		mux.HandleFunc("GET /"+name, func(w http.ResponseWriter, r *http.Request) { http.ServeFileFS(w, r, static, name) })
	}
	a.v2Routes(mux)
	a.v3Routes(mux, local)
	mux.HandleFunc("GET /api/settings", a.getSettings)
	mux.HandleFunc("PUT /api/settings", a.putSettings)
	mux.HandleFunc("GET /api/preflight", a.preflight)
	mux.HandleFunc("GET /api/config", a.getConfig)
	mux.HandleFunc("PUT /api/config", a.putConfig)
	mux.HandleFunc("POST /api/gateway/{action}", a.gatewayAction)
	mux.HandleFunc("GET /api/gateway/details/{name}", a.gatewayDetails)
	mux.HandleFunc("POST /api/origins/{id}/{action}", a.originAction)
	mux.HandleFunc("GET /api/monitor", a.getMonitor)
	mux.HandleFunc("GET /api/events", a.events)
	mux.HandleFunc("POST /api/chat", a.chat)
	mux.HandleFunc("GET /api/benchmark", func(w http.ResponseWriter, r *http.Request) { ok(w, a.jobs.view()) })
	mux.HandleFunc("POST /api/benchmark", a.startBenchmark)
	mux.HandleFunc("POST /api/benchmark/stop", a.stopBenchmark)
	mux.HandleFunc("GET /api/runs", a.listRuns)
	mux.HandleFunc("GET /api/runs/{id}", a.runDetails)
	mux.HandleFunc("GET /api/runs/{id}/{format}", a.exportRun)
	mux.HandleFunc("PUT /api/baseline", a.setBaseline)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'")
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = r.Host
		}
		if local && !loopback(host) {
			problem(w, 403, "回环监听仅接受本机地址")
			return
		}
		if strings.HasPrefix(r.URL.Path, "/api/") && r.Method != "GET" && r.Method != "HEAD" {
			origin := r.Header.Get("Origin")
			if (origin != "" && origin != "http://"+r.Host && origin != "https://"+r.Host) || r.Header.Get("Sec-Fetch-Site") == "cross-site" {
				problem(w, 403, "请求来源无效")
				return
			}
			if a.adminToken != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Cockpit-Admin-Token")), []byte(a.adminToken)) != 1 {
				problem(w, 401, "需要控制台管理令牌")
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
}

func newClient(concurrency int) *http.Client {
	t := &http.Transport{
		DialContext:  (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns: concurrency * 2, MaxIdleConnsPerHost: concurrency,
		MaxConnsPerHost: concurrency, IdleConnTimeout: 25 * time.Second,
		TLSHandshakeTimeout: 4 * time.Second, ForceAttemptHTTP2: true,
	}
	return &http.Client{Transport: t, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func beginEvents(w http.ResponseWriter) func(string, any) bool {
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("X-Accel-Buffering", "no")
	ctrl := http.NewResponseController(w)
	_ = ctrl.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, _ = io.WriteString(w, ": cockpit\n\n")
	_ = ctrl.Flush()
	return func(event string, value any) bool {
		b, err := json.Marshal(value)
		if err != nil {
			return false
		}
		_ = ctrl.SetWriteDeadline(time.Now().Add(5 * time.Second))
		_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
		return err == nil && ctrl.Flush() == nil
	}
}

func (a *app) events(w http.ResponseWriter, r *http.Request) {
	send := beginEvents(w)
	ticker := time.NewTicker(600 * time.Millisecond)
	defer ticker.Stop()
	var last uint64
	telemetry := r.URL.Query().Get("monitor") == "1"
	var sampled time.Time
	for {
		if !send("state", map[string]any{"process": a.process.view(), "benchmark": a.jobs.view(), "v2": a.v2.snapshot()}) {
			return
		}
		if telemetry && time.Since(sampled) >= time.Second {
			sampled = time.Now()
			if !send("monitor", a.monitorSnapshot(r.Context())) {
				return
			}
		}
		if lines, seq := a.process.log.snapshot(); seq != last {
			if !send("logs", lines) {
				return
			}
			last = seq
		}
		select {
		case <-a.ctx.Done():
			return
		case <-r.Context().Done():
			return
		case <-ticker.C:
		}
	}
}

func executableName() string {
	if runtime.GOOS == "windows" {
		return "gateway.exe"
	}
	return "gateway-linux-amd64"
}
