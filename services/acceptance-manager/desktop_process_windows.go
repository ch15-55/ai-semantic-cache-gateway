//go:build windows

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
		return time.Time{}, fmt.Errorf("OpenProcess(query creation time): %w", e)
	}
	defer syscall.CloseHandle(h)
	var creation, exit, kernel, user syscall.Filetime
	if e = syscall.GetProcessTimes(h, &creation, &exit, &kernel, &user); e != nil {
		return time.Time{}, fmt.Errorf("GetProcessTimes: %w", e)
	}
	return time.Unix(0, creation.Nanoseconds()).UTC(), nil
}

// CREATE_NEW_CONSOLE does not establish a targetable CREATE_NEW_PROCESS_GROUP.
// A helper may broadcast only after proving this console contains the owned
// child and itself, and no other processes.
func signalOwnedProcess(cmd *exec.Cmd) error {
	start, e := processStartedAt(cmd.Process.Pid)
	if e != nil {
		return e
	}
	self, e := os.Executable()
	if e != nil {
		return e
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	helper := exec.CommandContext(ctx, self, "-desktop-signal", strconv.Itoa(cmd.Process.Pid), "-desktop-signal-start", start.Format(time.RFC3339Nano), "-desktop-signal-image", cmd.Path)
	helper.SysProcAttr = &syscall.SysProcAttr{HideWindow: true, CreationFlags: 0x08000000}
	var diagnostic bytes.Buffer
	helper.Stderr = &diagnostic
	err := helper.Run()
	if ctx.Err() != nil {
		return errors.New("owned console signal helper timed out")
	}
	if err != nil {
		return fmt.Errorf("owned console signal helper: %w: %.512s", err, strings.TrimSpace(diagnostic.String()))
	}
	return nil
}
func runDesktopSignal(pid int, started, image string) error {
	expected, e := time.Parse(time.RFC3339Nano, started)
	if e != nil {
		return fmt.Errorf("parse owned child creation time: %w", e)
	}
	actual, e := processStartedAt(pid)
	if e != nil {
		return e
	}
	if !actual.Equal(expected) {
		return errors.New("owned child OS creation time changed")
	}
	kernel := syscall.NewLazyDLL("kernel32.dll")
	h, e := syscall.OpenProcess(0x1000, false, uint32(pid))
	if e != nil {
		return fmt.Errorf("OpenProcess(query image): %w", e)
	}
	defer syscall.CloseHandle(h)
	var buffer [32768]uint16
	size := uint32(len(buffer))
	ret, _, callError := kernel.NewProc("QueryFullProcessImageNameW").Call(uintptr(h), 0, uintptr(unsafe.Pointer(&buffer[0])), uintptr(unsafe.Pointer(&size)))
	if ret == 0 {
		return fmt.Errorf("QueryFullProcessImageNameW: %w", callError)
	}
	if !strings.EqualFold(syscall.UTF16ToString(buffer[:size]), image) {
		return errors.New("owned child executable changed")
	}
	ret, _, callError = kernel.NewProc("AttachConsole").Call(uintptr(uint32(pid)))
	if ret == 0 && errors.Is(callError, syscall.ERROR_ACCESS_DENIED) {
		// Detach only this helper, without signalling or altering its previous
		// console's other members. AttachConsole refuses an already attached caller.
		if freed, _, freeError := kernel.NewProc("FreeConsole").Call(); freed == 0 {
			return fmt.Errorf("FreeConsole(helper before retry): %w", freeError)
		}
		ret, _, callError = kernel.NewProc("AttachConsole").Call(uintptr(uint32(pid)))
	}
	if ret == 0 {
		return fmt.Errorf("AttachConsole(target): %w", callError)
	}
	defer kernel.NewProc("FreeConsole").Call()
	// AttachConsole resets handlers. A NULL handler ignores CTRL_C only, so use
	// a real CTRL_BREAK handler to keep this broadcast helper alive.
	observed := make(chan struct{}, 1)
	handler := syscall.NewCallback(func(event uint32) uintptr {
		if event == 1 {
			select {
			case observed <- struct{}{}:
			default:
			}
			return 1
		}
		return 0
	})
	ret, _, callError = kernel.NewProc("SetConsoleCtrlHandler").Call(handler, 1)
	if ret == 0 {
		return fmt.Errorf("SetConsoleCtrlHandler(CTRL_BREAK): %w", callError)
	}
	var members [2]uint32
	ret, _, callError = kernel.NewProc("GetConsoleProcessList").Call(uintptr(unsafe.Pointer(&members[0])), uintptr(len(members)))
	if ret == 0 {
		return fmt.Errorf("GetConsoleProcessList(target): %w", callError)
	}
	self := uint32(os.Getpid())
	if ret != 2 || !((members[0] == uint32(pid) && members[1] == self) || (members[1] == uint32(pid) && members[0] == self)) {
		return errors.New("owned console contains unknown or missing process members; signal refused")
	}
	ret, _, callError = kernel.NewProc("GenerateConsoleCtrlEvent").Call(1, 0)
	if ret == 0 {
		return fmt.Errorf("GenerateConsoleCtrlEvent(CTRL_BREAK,0): %w", callError)
	}
	select {
	case <-observed:
		return nil
	case <-time.After(2 * time.Second):
		return errors.New("owned console break delivery was not observed by helper")
	}
}

func configureLoadgenProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true, CreationFlags: 0x08000000}
}
