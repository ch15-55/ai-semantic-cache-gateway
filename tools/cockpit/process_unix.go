//go:build !windows

package main

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

func hideCommand(*exec.Cmd)                {}
func prepareGateway(*exec.Cmd)             {}
func interruptGateway(p *os.Process) error { return p.Signal(syscall.SIGTERM) }
func sendConsoleBreak(string) error        { return errors.New("Windows console helper") }
