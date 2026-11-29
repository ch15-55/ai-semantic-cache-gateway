package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
)

const maxCascadePreludeBytes = 1 << 20

// screenCascadeStream keeps the attempt context alive on success and owns the
// entire pre-commit deadline, including the wait for headers and visible text.
func screenCascadeStream(parent context.Context, budget time.Duration, rule *config.CascadeRule, expected int,
	do func(context.Context) (*backend.Response, error), check *cascadeCheck,
) (*backend.Response, error) {
	ctx, cancel := context.WithCancel(parent)
	expired := make(chan struct{})
	timer := time.AfterFunc(budget, func() {
		cancel()
		close(expired)
	})
	retained := false
	var resp *backend.Response
	defer func() {
		if !retained {
			cancel()
			if resp != nil && resp.Stream != nil {
				resp.Abort()
				resp.Close()
			}
		}
	}()
	stop := func() bool {
		if timer.Stop() {
			return true
		}
		<-expired
		return false
	}
	defer timer.Stop()
	var err error
	resp, err = do(ctx)
	if err != nil || resp == nil || resp.Stream == nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if !stop() && parent.Err() == nil {
			return resp, errFirstChunkTimeout
		}
		return resp, err
	}
	abortDone := make(chan struct{})
	stopAbort := context.AfterFunc(ctx, func() {
		defer close(abortDone)
		resp.Abort()
	})
	reader := bufio.NewReader(resp.Stream)
	var prefix []byte
	if rule.StreamPrebufferChars == 0 {
		if _, err = reader.Peek(1); err != nil {
			check.reason = cascadeUpstreamError
		}
	} else {
		prefix, *check = inspectCascadePrelude(reader, rule, expected)
	}
	onTime := stop()
	if !stopAbort() {
		<-abortDone
	}
	if !onTime || parent.Err() != nil || check.reason != "" {
		if parent.Err() != nil {
			return resp, parent.Err()
		}
		if !onTime {
			check.reason = cascadeUpstreamError
			return resp, errFirstChunkAfterHeadersTimeout
		}
		return resp, nil
	}
	retained = true
	resp.Stream = &cascadeReplayStream{ReadCloser: resp.Stream, reader: io.MultiReader(bytes.NewReader(prefix), reader), cancel: cancel}
	return resp, nil
}

type cascadeReplayStream struct {
	io.ReadCloser
	reader io.Reader
	cancel context.CancelFunc
}

func (s *cascadeReplayStream) Read(p []byte) (int, error) { return s.reader.Read(p) }

func (s *cascadeReplayStream) Close() error {
	defer s.cancel()
	return s.ReadCloser.Close()
}

func (s *cascadeReplayStream) StreamCleanupDone() <-chan struct{} {
	if notifier, ok := s.ReadCloser.(backend.StreamCleanupNotifier); ok {
		return notifier.StreamCleanupDone()
	}
	return cascadeStreamClosed
}

var cascadeStreamClosed = func() <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}()

func inspectCascadePrelude(reader *bufio.Reader, rule *config.CascadeRule, expected int) ([]byte, cascadeCheck) {
	var prefix, data []byte
	choices := map[int]*cascadeChoice{}
	var check cascadeCheck
	finish := func(reason string) ([]byte, cascadeCheck) {
		check.reason = reason
		for _, choice := range choices {
			check.generated += choice.tokens()
		}
		return prefix, check
	}
	for len(prefix) < maxCascadePreludeBytes {
		var payload []byte
		var err error
		prefix, payload, err = readCascadeFrame(reader, prefix, data[:0])
		if err != nil {
			return finish(cascadeUpstreamError)
		}
		if len(payload) == 0 {
			continue
		}
		data = payload
		if bytes.Equal(payload, []byte("[DONE]")) {
			if len(choices) < expected {
				return finish(cascadeEmpty)
			}
			for _, choice := range choices {
				if !choice.hasOutput() {
					return finish(cascadeEmpty)
				}
			}
			return finish("")
		}
		var event cascadeAnswer
		if json.Unmarshal(payload, &event) != nil || cascadeHasError(event.Error) {
			return finish(cascadeUpstreamError)
		}
		if event.Usage != nil {
			check.usage = event.Usage
		}
		for _, delta := range event.Choices {
			choice := choices[delta.Index]
			if choice == nil {
				choice = new(cascadeChoice)
				choices[delta.Index] = choice
			}
			if reason := choice.add(delta.Delta, delta.Finish, rule); reason != "" {
				return finish(reason)
			}
		}
		if len(choices) >= expected && cascadePreludeReady(choices, rule.StreamPrebufferChars) {
			return finish("")
		}
	}
	return finish(cascadeUpstreamError)
}

func cascadePreludeReady(choices map[int]*cascadeChoice, limit int) bool {
	crossed := false
	for _, c := range choices {
		if c.visible > limit {
			crossed = true
		} else if !c.finished {
			return false
		}
	}
	return crossed
}

// readCascadeFrame keeps original bytes for replay and joins SSE data lines for
// parsing. The limit covers comments and role-only frames as well as content.
func readCascadeFrame(reader *bufio.Reader, prefix, data []byte) ([]byte, []byte, error) {
	for {
		lineStart := len(prefix)
		for {
			part, err := reader.ReadSlice('\n')
			if len(part) > maxCascadePreludeBytes-len(prefix) {
				return prefix, nil, io.ErrShortBuffer
			}
			prefix = append(prefix, part...)
			if !errors.Is(err, bufio.ErrBufferFull) {
				if err != nil {
					return prefix, nil, err
				}
				break
			}
		}
		line := bytes.TrimSuffix(prefix[lineStart:], []byte("\n"))
		line = bytes.TrimSuffix(line, []byte("\r"))
		if len(line) == 0 {
			return prefix, bytes.TrimSpace(data), nil
		}
		if bytes.Equal(line, []byte("data")) || bytes.HasPrefix(line, []byte("data:")) {
			if len(line) > 4 {
				value := bytes.TrimPrefix(line[5:], []byte(" "))
				data = append(data, value...)
			}
			data = append(data, '\n')
		}
	}
}
