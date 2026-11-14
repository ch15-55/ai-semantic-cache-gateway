//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package main

import (
	"context"
	"fmt"
	"syscall"
)

func gatewayProcessAttr() *syscall.SysProcAttr { return nil }

func sendGatewayShutdownSignal(ctx context.Context, pid int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		return fmt.Errorf("SIGTERM own pid%d: %w", pid, err)
	}
	return nil
}
