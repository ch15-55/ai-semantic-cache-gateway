// Command shared-gpu is a separate, opt-in simulator. It never loads model
// weights or changes the historical mock-backend command/defaults.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func run() error {
	profilePath := flag.String("profile", "", "JSON profile path")
	mode := flag.String("mode", "check", "check, plan, or serve; check is the safe default")
	allowEstimated := flag.Bool("allow-estimated", false, "explicitly allow hardware-estimated simulation; does not make it measured")
	flag.Parse()
	if *profilePath == "" {
		return fmt.Errorf("-profile is required")
	}
	p, err := loadProfile(*profilePath)
	if err != nil {
		return err
	}
	plan, err := p.plan(*allowEstimated, false)
	if err != nil {
		return err
	}
	if *mode == "check" || *mode == "plan" {
		encoder := json.NewEncoder(os.Stdout)
		encoder.SetIndent("", "  ")
		return encoder.Encode(plan)
	}
	if *mode != "serve" {
		return fmt.Errorf("mode must be check, plan, or serve")
	}
	if !plan.ServeReady {
		return fmt.Errorf("profile is not ready to serve; use -mode plan to inspect missing calibration/metadata")
	}
	c, err := newCluster(p, nil, *allowEstimated, false)
	if err != nil {
		return err
	}
	defer c.Close()
	var servers []*http.Server
	var listeners []net.Listener
	defer func() {
		for _, listener := range listeners {
			_ = listener.Close()
		}
		for _, server := range servers {
			_ = server.Close()
		}
	}()
	for _, replica := range p.Replicas {
		listener, err := net.Listen("tcp", replica.Listen)
		if err != nil {
			return fmt.Errorf("listen %s: %w", replica.ID, err)
		}
		listeners = append(listeners, listener)
		servers = append(servers, &http.Server{Handler: handler(c, replica.ID), ReadHeaderTimeout: 5 * time.Second})
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	c.Start(ctx)
	errors := make(chan error, len(servers))
	for i, server := range servers {
		go func(server *http.Server, listener net.Listener) {
			if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
				errors <- err
			}
		}(server, listeners[i])
	}
	log.Printf("shared GPU simulator started calibration_status=%s gpus=%d replicas=%d; no real model execution", p.CalibrationStatus, len(p.GPUs), len(p.Replicas))
	select {
	case <-ctx.Done():
	case err := <-errors:
		return err
	}
	c.Close()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, server := range servers {
		_ = server.Shutdown(shutdown)
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}
