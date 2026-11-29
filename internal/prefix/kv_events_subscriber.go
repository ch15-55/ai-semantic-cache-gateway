package prefix

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"strings"
	"time"
)

type kvEventSubscriber struct {
	client *http.Client
}

func newKVEventSubscriber() *kvEventSubscriber {
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout: 5 * time.Second,
		IdleConnTimeout:     30 * time.Second,
	}
	return &kvEventSubscriber{client: &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}}
}

func (k *KVEvents) runStream(ctx context.Context, in *kvEventInstance) {
	delay := k.opts.Reconnect
	for ctx.Err() == nil {
		received := k.consumeStream(ctx, in)
		k.mu.Lock()
		in.resetInventory()
		in.lastTimestamp = 0
		k.mu.Unlock()
		if received {
			delay = k.opts.Reconnect
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(delay*2, 30*time.Second)
	}
}

func (k *KVEvents) consumeStream(ctx context.Context, in *kvEventInstance) bool {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	watchdog := time.AfterFunc(k.opts.Stale, cancel)
	defer watchdog.Stop()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, in.StreamURL, nil)
	if err != nil {
		return false
	}
	req.Header.Set("Accept", "text/event-stream, application/x-ndjson")
	if in.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+in.APIKey)
	}
	resp, err := k.streams.client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil {
		return false
	}
	received := false
	onFrame := func(eventType, payload string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		now := time.Now()
		if payload == "" {
			k.touchStream(in, now)
		} else {
			var event KVEvent
			if err := json.Unmarshal([]byte(payload), &event); err != nil {
				return err
			}
			if event.Type == "" {
				event.Type = KVEventType(eventType)
			}
			if eventType != "" && event.Type != KVEventType(eventType) {
				return errors.New("SSE event name disagrees with KV event type")
			}
			if err := event.validate(); err != nil {
				return err
			}
			if event.InstanceID != in.InstanceID {
				return ErrKVEventTarget
			}
			// One engine stream can contain events for multiple models.
			if event.Model != in.EngineModel {
				return nil
			}
			err := k.apply(in, event, now)
			if err != nil && !(event.Type == NativeBlocksMapped &&
				(errors.Is(err, ErrKVEventMapping) || errors.Is(err, ErrKVEventLimit))) {
				return err
			}
		}
		received = true
		watchdog.Reset(k.opts.Stale)
		return nil
	}
	switch mediaType {
	case "text/event-stream":
		_ = scanKVFrames(resp.Body, true, onFrame)
	case "application/x-ndjson", "application/ndjson", "application/json":
		_ = scanKVFrames(resp.Body, false, onFrame)
	}
	return received
}

func (k *KVEvents) touchStream(in *kvEventInstance, now time.Time) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.instances[in.InstanceID] == in {
		if !k.fresh(in, now) {
			in.resetInventory()
		}
		in.lastSeen = now
	}
}

func scanKVFrames(reader io.Reader, sse bool, onFrame func(eventType, payload string) error) error {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 4096), MaxKVEventBytes+64)
	var payload strings.Builder
	var eventType string
	for scanner.Scan() {
		line := scanner.Text()
		if !sse {
			line = strings.TrimSpace(line)
			if len(line) > MaxKVEventBytes {
				return ErrKVEventLimit
			}
			if err := onFrame("", line); err != nil {
				return err
			}
			continue
		}
		if line == "" {
			if payload.Len() > 0 {
				event := strings.TrimSuffix(payload.String(), "\n")
				if strings.TrimSpace(event) == "" {
					return errors.New("empty SSE data")
				}
				if err := onFrame(eventType, event); err != nil {
					return err
				}
				payload.Reset()
			}
			eventType = ""
			continue
		}
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "data":
			if payload.Len()+len(value) > MaxKVEventBytes {
				return ErrKVEventLimit
			}
			payload.WriteString(value)
			payload.WriteByte('\n')
		case "event":
			eventType = value
		case "":
			if payload.Len() == 0 {
				if err := onFrame("", ""); err != nil {
					return err
				}
			}
		}
	}
	return scanner.Err()
}
