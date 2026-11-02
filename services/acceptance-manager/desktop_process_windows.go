//go:build windows

package main

import (
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"
)

func configureOwnedProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true, CreationFlags: 0x00000010}
}
func processStartedAt(pid int) (time.Time, error) {
	h, e := syscall.OpenProcess(0x0400, false, uint32(pid))
	if e != nil {
		return time.Time{}, e
	}
	defer syscall.CloseHandle(h)
	var creation, exit, kernel, user syscall.Filetime
	if e = syscall.GetProcessTimes(h, &creation, &exit, &kernel, &user); e != nil {
		return time.Time{}, e
	}
	return time.Unix(0, creation.Nanoseconds()).UTC(), nil
}

// A tiny owned helper attaches only to the child's console and sends a break to
// that child's process group. No process enumeration or unowned PID signalling.
func signalOwnedProcess(cmd *exec.Cmd) error {
	start, e := processStartedAt(cmd.Process.Pid)
	if e != nil {
		return e
	}
	self, e := os.Executable()
	if e != nil {
		return e
	}
	helper := exec.Command(self, "-desktop-signal", strconv.Itoa(cmd.Process.Pid), "-desktop-signal-start", start.Format(time.RFC3339Nano), "-desktop-signal-image", cmd.Path)
	helper.SysProcAttr = &syscall.SysProcAttr{HideWindow: true, CreationFlags: 0x08000000}
	return helper.Run()
}
func runDesktopSignal(pid int, started, image string) error {
	expected, e := time.Parse(time.RFC3339Nano, started)
	if e != nil {
		return e
	}
	actual, e := processStartedAt(pid)
	if e != nil || !actual.Equal(expected) {
		return errors.New("owned child OS creation time changed")
	}
	kernel := syscall.NewLazyDLL("kernel32.dll")
	h, e := syscall.OpenProcess(0x1000, false, uint32(pid))
	if e != nil {
		return e
	}
	defer syscall.CloseHandle(h)
	var buffer [32768]uint16
	size := uint32(len(buffer))
	ret, _, callError := kernel.NewProc("QueryFullProcessImageNameW").Call(uintptr(h), 0, uintptr(unsafe.Pointer(&buffer[0])), uintptr(unsafe.Pointer(&size)))
	if ret == 0 {
		return callError
	}
	if !strings.EqualFold(syscall.UTF16ToString(buffer[:size]), image) {
		return errors.New("owned child executable changed")
	}
	ret, _, callError = kernel.NewProc("AttachConsole").Call(uintptr(uint32(pid)))
	if ret == 0 {
		return callError
	}
	defer kernel.NewProc("FreeConsole").Call()
	ret, _, callError = kernel.NewProc("GenerateConsoleCtrlEvent").Call(1, uintptr(uint32(pid)))
	if ret == 0 {
		return callError
	}
	return nil
}

func configureLoadgenProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true, CreationFlags: 0x08000000}
}
