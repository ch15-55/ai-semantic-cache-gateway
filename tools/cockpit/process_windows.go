package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"syscall"
	"time"
)

const (
	winNewConsole      = 0x10
	winNewProcessGroup = 0x200
	winNoWindow        = 0x08000000
)

func hideCommand(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: winNoWindow, HideWindow: true}
}

func prepareGateway(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: winNewConsole | winNewProcessGroup, HideWindow: true}
}

func interruptGateway(p *os.Process) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "--internal-console-break", strconv.Itoa(p.Pid))
	hideCommand(cmd)
	return cmd.Run()
}

func sendConsoleBreak(value string) error {
	pid, err := strconv.Atoi(value)
	if err != nil || pid <= 0 || pid == os.Getpid() {
		return errors.New("invalid console PID")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	dll := syscall.NewLazyDLL("kernel32.dll")
	free := dll.NewProc("FreeConsole")
	attach := dll.NewProc("AttachConsole")
	handler := dll.NewProc("SetConsoleCtrlHandler")
	generate := dll.NewProc("GenerateConsoleCtrlEvent")
	free.Call()
	if ok, _, err := attach.Call(uintptr(pid)); ok == 0 {
		return err
	}
	defer free.Call()
	if ok, _, err := handler.Call(syscall.NewCallback(func(uint32) uintptr { return 1 }), 1); ok == 0 {
		return err
	}
	// The child owns a private console created by prepareGateway.
	if ok, _, err := generate.Call(1, 0); ok == 0 {
		return err
	}
	time.Sleep(150 * time.Millisecond)
	return nil
}
