//go:build windows

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Use actual separate consoles: successful GenerateConsoleCtrlEvent alone does
// not prove the child received the event (the old helper still exited 0).
func TestWindowsOwnedConsoleBreak(t *testing.T) {
	state := os.Getenv("ROUTECACHE_TEST_CONSOLE_STATE")
	type identity struct {
		PID     int
		Started string
		Image   string
	}
	switch os.Getenv("ROUTECACHE_TEST_CONSOLE_ROLE") {
	case "target":
		events := make(chan os.Signal, 1)
		signal.Notify(events, os.Interrupt)
		defer signal.Stop(events)
		if err := os.WriteFile(filepath.Join(state, "ready"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		select {
		case <-events:
			if err := os.WriteFile(filepath.Join(state, "break-observed"), nil, 0600); err != nil {
				t.Fatal(err)
			}
		case <-time.After(15 * time.Second):
			t.Fatal("owned child did not observe console break")
		}
		return
	case "signal":
		var target identity
		b, err := os.ReadFile(filepath.Join(state, "target.json"))
		if err != nil || json.Unmarshal(b, &target) != nil {
			t.Fatal("test target identity unavailable")
		}
		if err := runDesktopSignal(target.PID, target.Started, target.Image); err != nil {
			t.Fatal(err)
		}
		return
	}

	state = t.TempDir()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	command := func(role string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, self, "-test.run=^TestWindowsOwnedConsoleBreak$")
		cmd.Env = append(os.Environ(), "ROUTECACHE_TEST_CONSOLE_ROLE="+role, "ROUTECACHE_TEST_CONSOLE_STATE="+state)
		return cmd
	}
	target := command("target")
	configureOwnedProcess(target)
	var targetOutput bytes.Buffer
	target.Stdout, target.Stderr = &targetOutput, &targetOutput
	if err := target.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- target.Wait() }()
	waited := false
	defer func() {
		cancel()
		if !waited {
			<-done
		}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(state, "ready")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("owned console child did not become ready")
		}
		time.Sleep(20 * time.Millisecond)
	}
	started, err := processStartedAt(target.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	writeIdentity := func(at time.Time) {
		b, err := json.Marshal(identity{target.Process.Pid, at.Format(time.RFC3339Nano), self})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(state, "target.json"), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	helper := func() ([]byte, error) {
		cmd := command("signal")
		configureOwnedProcess(cmd) // helper must detach its own initial console before attaching target
		return cmd.CombinedOutput()
	}
	writeIdentity(started.Add(-time.Second))
	if output, err := helper(); err == nil || !strings.Contains(string(output), "creation time changed") {
		t.Fatalf("wrong target identity was not explicitly refused: %v %s", err, output)
	}
	if _, err := os.Stat(filepath.Join(state, "break-observed")); !os.IsNotExist(err) {
		t.Fatal("refused identity delivered a break")
	}
	writeIdentity(started)
	if output, err := helper(); err != nil {
		t.Fatalf("owned console signal failed: %v %s", err, output)
	}
	select {
	case err := <-done:
		waited = true
		if err != nil {
			t.Fatalf("owned child did not exit cleanly: %v %s", err, targetOutput.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("owned child remained after signal acknowledgement")
	}
	if _, err := os.Stat(filepath.Join(state, "break-observed")); err != nil {
		t.Fatal("owned child exited without observing console break")
	}
}
