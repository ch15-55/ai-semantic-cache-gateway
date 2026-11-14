//go:build windows

package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"
)

const (
	winCreateNewProcessGroup = 0x00000200
	winCreateNewConsole      = 0x00000010
	winCreateNoWindow        = 0x08000000
	winCtrlBreakEvent        = 1
)

func gatewayProcessAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{CreationFlags: winCreateNewConsole | winCreateNewProcessGroup, HideWindow: true}
}

func sendGatewayShutdownSignal(parent context.Context, pid int) error {
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve test executable: %w", err)
	}
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestHelperSendCtrlBreak$")
	cmd.Env = append(drainSignalChildEnv(), "MAAS_TEST_INTERRUPT_HELPER=1", "MAAS_TEST_INTERRUPT_PID="+strconv.Itoa(pid))
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: winCreateNoWindow, HideWindow: true}
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("bounded CTRL_BREAK helper pid%d: %w (context=%v)\n%s", pid, err, ctx.Err(), output)
	}
	return nil
}

func TestHelperSendCtrlBreak(t *testing.T) {
	if os.Getenv("MAAS_TEST_INTERRUPT_HELPER") != "1" {
		return
	}
	pid, err := strconv.Atoi(os.Getenv("MAAS_TEST_INTERRUPT_PID"))
	if err != nil || pid <= 0 {
		t.Fatal("invalid private interrupt PID")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	freeConsole := kernel32.NewProc("FreeConsole")
	attachConsole := kernel32.NewProc("AttachConsole")
	setHandler := kernel32.NewProc("SetConsoleCtrlHandler")
	generate := kernel32.NewProc("GenerateConsoleCtrlEvent")
	_, _, _ = freeConsole.Call()
	if result, _, callErr := attachConsole.Call(uintptr(pid)); result == 0 {
		t.Fatalf("AttachConsole(%d): %v", pid, callErr)
	}
	defer freeConsole.Call()
	ignore := syscall.NewCallback(func(uint32) uintptr { return 1 })
	if result, _, callErr := setHandler.Call(ignore, 1); result == 0 {
		t.Fatalf("SetConsoleCtrlHandler: %v", callErr)
	}
	// This console belongs only to our child; never target the caller's console.
	if result, _, callErr := generate.Call(winCtrlBreakEvent, 0); result == 0 {
		t.Fatalf("GenerateConsoleCtrlEvent: %v", callErr)
	}
	time.Sleep(150 * time.Millisecond)
}
