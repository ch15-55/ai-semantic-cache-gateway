package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	tuneKind    = "autotune"
	theaterKind = "theater"
)

var v2ReceiptFiles = map[string]string{tuneKind: "autotune-receipt.json", theaterKind: "theater-run.json"}

type v2Step struct {
	Number   int       `json:"number"`
	Title    string    `json:"title"`
	State    string    `json:"state"`
	Start    time.Time `json:"started_at"`
	Elapsed  float64   `json:"elapsed_ms"`
	Note     string    `json:"note,omitempty"`
	Evidence any       `json:"evidence,omitempty"`
}

type v2Receipt struct {
	ID       string    `json:"id"`
	Kind     string    `json:"kind"`
	State    string    `json:"state"`
	Start    time.Time `json:"started_at"`
	Elapsed  float64   `json:"elapsed_ms"`
	Steps    []v2Step  `json:"steps"`
	Error    string    `json:"error,omitempty"`
	Tune     *tunePlan `json:"recommendation,omitempty"`
	Applied  bool      `json:"applied,omitempty"`
	Guidance string    `json:"guidance,omitempty"`
}

type v2Operation struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	dir    string
	view   v2Receipt // Owned by the worker until done is closed.
}

type v2Operations struct {
	mu         sync.Mutex
	current    *v2Operation
	snapshots  map[string]json.RawMessage
	applicable *v2Operation
	revision   uint64
}

func (s *v2Operations) snapshot() map[string]json.RawMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]json.RawMessage, len(v2ReceiptFiles))
	for kind := range v2ReceiptFiles {
		out[kind] = s.snapshots[kind]
		if out[kind] == nil {
			out[kind] = json.RawMessage(`{"state":"idle"}`)
		}
	}
	return out
}

func (s *v2Operations) publish(job *v2Operation) {
	b, err := json.Marshal(job.view)
	if err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snapshots == nil {
		s.snapshots = make(map[string]json.RawMessage)
	}
	s.snapshots[job.view.Kind] = b
}

func (a *app) startV2(w http.ResponseWriter, kind string, limit time.Duration, run func(*v2Operation, siteSettings) error) {
	if !a.idle(w) {
		return
	}
	s := a.siteView()
	id := kind + "-" + time.Now().UTC().Format("20060102T150405") + "-" + strings.ToLower(rand.Text())
	dir := filepath.Join(a.runs, id)
	if err := os.Mkdir(dir, 0700); err != nil {
		a.ops.Unlock()
		problem(w, 500, "无法创建运行目录")
		return
	}
	ctx, cancel := context.WithTimeout(a.ctx, limit)
	j := &v2Operation{ctx: ctx, cancel: cancel, done: make(chan struct{}), dir: dir,
		view: v2Receipt{ID: id, Kind: kind, State: "running", Start: time.Now().UTC(), Steps: []v2Step{}}}
	a.v2.mu.Lock()
	a.v2.current = j
	if kind == tuneKind {
		j.view.Guidance = tuneGuidance
		a.v2.applicable = nil
	}
	a.v2.mu.Unlock()
	a.v2.publish(j)
	go func() {
		defer close(j.done)
		defer a.ops.Unlock()
		defer cancel()
		err := run(j, s)
		switch {
		case errors.Is(ctx.Err(), context.Canceled):
			j.view.State, j.view.Error = "canceled", "操作已取消"
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
			j.view.State, j.view.Error = "failed", "已达到运行时限"
		case err != nil:
			j.view.State, j.view.Error = "failed", a.mask.text(err.Error())
		default:
			j.view.State = "done"
		}
		j.view.Elapsed = elapsed(j.view.Start)
		if err := j.save(); err != nil {
			j.view.State, j.view.Error = "failed", "无法写入运行回执"
		}
		if kind == tuneKind && j.view.State == "done" {
			a.v2.mu.Lock()
			a.v2.applicable, a.v2.revision = j, s.revision
			a.v2.mu.Unlock()
		}
		a.v2.publish(j)
		a.v2.mu.Lock()
		a.v2.current = nil
		a.v2.mu.Unlock()
	}()
	httpJSON(w, http.StatusAccepted, map[string]string{"id": id})
}

func (j *v2Operation) save() error {
	return writeJSON(filepath.Join(j.dir, v2ReceiptFiles[j.view.Kind]), j.view)
}

func (a *app) v2Step(j *v2Operation, number int, title string, work func() (string, string, any, error)) error {
	if err := j.ctx.Err(); err != nil {
		return err
	}
	step := v2Step{Number: number, Title: title, State: "running", Start: time.Now().UTC()}
	j.view.Steps = append(j.view.Steps, step)
	a.v2.publish(j)
	state, note, data, err := work()
	if err == nil {
		err = j.ctx.Err()
	}
	step.Evidence, step.State, step.Note, step.Elapsed = data, state, a.mask.text(note), elapsed(step.Start)
	if err != nil {
		step.State, step.Note = "failed", a.mask.text(err.Error())
		if errors.Is(err, context.Canceled) {
			step.State, step.Note = "canceled", "操作已取消"
		}
	}
	j.view.Steps[len(j.view.Steps)-1] = step
	a.v2.publish(j)
	if saveErr := j.save(); saveErr != nil {
		return errors.New("无法写入步骤回执")
	}
	return err
}

func (a *app) cancelV2(w http.ResponseWriter, kind string) {
	a.v2.mu.Lock()
	defer a.v2.mu.Unlock()
	if j := a.v2.current; j != nil && strings.HasPrefix(filepath.Base(j.dir), kind+"-") {
		j.cancel()
	}
	ok(w, map[string]bool{"ok": true})
}

func (a *app) stopV2() {
	a.v2.mu.Lock()
	j := a.v2.current
	a.v2.mu.Unlock()
	if j != nil {
		j.cancel()
		<-j.done
	}
}

func validV2ID(kind, id string) bool {
	suffix, ok := strings.CutPrefix(id, kind+"-")
	if !ok || len(suffix) != len("20060102T150405-")+26 || suffix[15] != '-' {
		return false
	}
	if _, err := time.Parse("20060102T150405", suffix[:15]); err != nil {
		return false
	}
	for _, c := range suffix[16:] {
		if (c < 'a' || c > 'z') && (c < '2' || c > '7') {
			return false
		}
	}
	return true
}

func (a *app) v2History(w http.ResponseWriter, kind string) {
	entries, err := os.ReadDir(a.runs)
	if err != nil {
		problem(w, 500, "无法读取运行历史")
		return
	}
	active := a.v2.snapshot()[kind]
	var live struct{ ID, State string }
	_ = json.Unmarshal(active, &live)
	ids := make([]string, 0)
	for _, entry := range slices.Backward(entries) {
		id := entry.Name()
		if entry.IsDir() && validV2ID(kind, id) && (id != live.ID || live.State != "running") {
			ids = append(ids, id)
			if len(ids) == 40 {
				break
			}
		}
	}
	ok(w, ids)
}

func (a *app) v2HistoryRun(w http.ResponseWriter, kind, id string) {
	if !validV2ID(kind, id) {
		problem(w, 404, "运行回执不存在")
		return
	}
	root, err := os.OpenRoot(a.runs)
	if err != nil {
		problem(w, 500, "无法读取运行历史")
		return
	}
	defer root.Close()
	f, err := root.Open(filepath.Join(id, v2ReceiptFiles[kind]))
	if err != nil {
		problem(w, 404, "运行回执不存在")
		return
	}
	defer f.Close()
	var receipt json.RawMessage
	if json.NewDecoder(io.LimitReader(f, 1<<20)).Decode(&receipt) != nil {
		problem(w, 422, "运行回执不可读")
		return
	}
	ok(w, receipt)
}

func (a *app) v2Routes(mux *http.ServeMux) {
	for _, kind := range []string{tuneKind, theaterKind} {
		base := "/api/" + kind
		mux.HandleFunc("GET "+base, func(w http.ResponseWriter, r *http.Request) { ok(w, a.v2.snapshot()[kind]) })
		mux.HandleFunc("POST "+base+"/cancel", func(w http.ResponseWriter, r *http.Request) { a.cancelV2(w, kind) })
		mux.HandleFunc("GET "+base+"/history", func(w http.ResponseWriter, r *http.Request) { a.v2History(w, kind) })
		mux.HandleFunc("GET "+base+"/history/{id}", func(w http.ResponseWriter, r *http.Request) {
			a.v2HistoryRun(w, kind, r.PathValue("id"))
		})
	}
	mux.HandleFunc("POST /api/autotune", a.startTune)
	mux.HandleFunc("POST /api/autotune/{id}/apply", a.applyTune)
	mux.HandleFunc("POST /api/theater", a.startTheater)
}
