//go:build linux

package main

import (
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func configureOwnedProcess(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} }
func processStartedAt(pid int) (time.Time, error) {
	b, e := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if e != nil {
		return time.Time{}, e
	}
	i := strings.LastIndexByte(string(b), ')')
	if i < 0 {
		return time.Time{}, errors.New("invalid process stat")
	}
	f := strings.Fields(string(b[i+1:]))
	if len(f) < 20 {
		return time.Time{}, errors.New("invalid process stat")
	}
	ticks, e := strconv.ParseInt(f[19], 10, 64)
	if e != nil {
		return time.Time{}, e
	}
	boot, e := os.ReadFile("/proc/stat")
	if e != nil {
		return time.Time{}, e
	}
	for _, line := range strings.Split(string(boot), "\n") {
		if strings.HasPrefix(line, "btime ") {
			s, e := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, "btime ")), 10, 64)
			if e != nil {
				return time.Time{}, e
			}
			return time.Unix(s, ticks*int64(time.Second)/100).UTC(), nil
		}
	}
	return time.Time{}, errors.New("OS boot time unavailable")
}
func signalOwnedProcess(cmd *exec.Cmd) error { return cmd.Process.Signal(os.Interrupt) }
func runDesktopSignal(pid int, started, image string) error {
	return errors.New("desktop console helper is Windows only")
}

func configureLoadgenProcess(cmd *exec.Cmd) {}
