package main

import (
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const (
	defaultMaxRequestBodyBytes int64 = 16 << 20
	defaultRequestReadTimeout        = 30 * time.Second
)

// runtimeConfig is copied under a short lock; generation never holds the lock.
type runtimeConfig struct {
	errorRate      float64
	errorStatus    int
	baseLatency    time.Duration
	tpot           time.Duration
	queueThreshold int
}

func (e *Engine) runtimeConfig() runtimeConfig {
	e.configMu.RLock()
	defer e.configMu.RUnlock()
	return e.runtimeConfigLocked()
}

func (e *Engine) runtimeConfigLocked() runtimeConfig {
	return runtimeConfig{e.errorRate, e.errorStatus, e.baseLatency, e.tpot, e.queueThreshold}
}

func validProbability(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 && v <= 1
}

func (e *Engine) validateRuntimeConfig(cfg runtimeConfig) error {
	if !validProbability(cfg.errorRate) || !validProbability(e.overloadErr) || !validProbability(e.unavailableRate) ||
		cfg.errorRate+e.overloadErr+e.unavailableRate > 1 {
		return fmt.Errorf("failure rates must be finite, in [0,1], and sum to at most 1")
	}
	if cfg.errorStatus < 400 || cfg.errorStatus > 599 {
		return fmt.Errorf("errorStatus must be in [400,599]")
	}
	if cfg.baseLatency < 0 || cfg.tpot < 0 || cfg.queueThreshold < 0 {
		return fmt.Errorf("latencies and queueThreshold must be nonnegative")
	}
	return nil
}

func durationMilliseconds(v string) (time.Duration, error) {
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64/int64(time.Millisecond) {
		return 0, fmt.Errorf("milliseconds must be a nonnegative duration")
	}
	return time.Duration(n) * time.Millisecond, nil
}

// updateRuntimeConfig validates every supplied field before committing any.
func (e *Engine) updateRuntimeConfig(values url.Values) (runtimeConfig, error) {
	e.configMu.Lock()
	defer e.configMu.Unlock()
	cfg := e.runtimeConfigLocked()
	for name, dst := range map[string]*int{"errorStatus": &cfg.errorStatus, "queueThreshold": &cfg.queueThreshold} {
		if raw := values.Get(name); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil {
				return cfg, fmt.Errorf("invalid %s", name)
			}
			*dst = n
		}
	}
	for name, dst := range map[string]*time.Duration{"baseLatencyMs": &cfg.baseLatency, "tpotMs": &cfg.tpot} {
		if raw := values.Get(name); raw != "" {
			v, err := durationMilliseconds(raw)
			if err != nil {
				return cfg, fmt.Errorf("invalid %s: %w", name, err)
			}
			*dst = v
		}
	}
	if raw := values.Get("errorRate"); raw != "" {
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return cfg, fmt.Errorf("invalid errorRate")
		}
		cfg.errorRate = v
	}
	if err := e.validateRuntimeConfig(cfg); err != nil {
		return cfg, err
	}
	e.errorRate, e.errorStatus = cfg.errorRate, cfg.errorStatus
	e.baseLatency, e.tpot, e.queueThreshold = cfg.baseLatency, cfg.tpot, cfg.queueThreshold
	return cfg, nil
}

func writeRequestDecodeError(w http.ResponseWriter, err error) {
	// HTTP/1 must not drain an incomplete slow body before flushing the error.
	// HTTP/2 ignores this header and terminates the request stream independently.
	w.Header().Set("Connection", "close")
	var tooLarge *http.MaxBytesError
	var timeout net.Error
	switch {
	case errors.As(err, &tooLarge):
		writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds configured limit")
	case errors.As(err, &timeout) && timeout.Timeout():
		writeJSONError(w, http.StatusRequestTimeout, "request body read timed out")
	default:
		writeJSONError(w, http.StatusBadRequest, "request must contain exactly one JSON object")
	}
}
