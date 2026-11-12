package cache

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
)

// DefaultSemanticResponseMaxBytes bounds dependency responses when old callers
// leave the new per-service option at zero.
const DefaultSemanticResponseMaxBytes int64 = 64 << 20

var errSemanticResponseTooLarge = errors.New("semantic dependency response exceeds max_response_bytes")

func semanticResponseLimit(configured int64) (int64, error) {
	if configured < 0 || configured == math.MaxInt64 {
		return 0, errors.New("semantic max_response_bytes must be nonnegative and below MaxInt64")
	}
	if configured == 0 {
		return DefaultSemanticResponseMaxBytes, nil
	}
	return configured, nil
}

func semanticResponseReader(response *http.Response, configured int64) (*io.LimitedReader, error) {
	limit, err := semanticResponseLimit(configured)
	if err != nil {
		return nil, err
	}
	if response.ContentLength > limit {
		return nil, errSemanticResponseTooLarge
	}
	return &io.LimitedReader{R: response.Body, N: limit + 1}, nil
}

func readSemanticResponse(response *http.Response, configured int64) ([]byte, error) {
	reader, err := semanticResponseReader(response, configured)
	if err != nil {
		return nil, err
	}
	body, err := io.ReadAll(reader)
	if reader.N == 0 {
		return nil, errSemanticResponseTooLarge
	}
	return body, err
}

func decodeSemanticResponse(response *http.Response, configured int64, target any) error {
	reader, err := semanticResponseReader(response, configured)
	if err != nil {
		return err
	}
	if target != nil {
		decoder := json.NewDecoder(reader)
		if err := decoder.Decode(target); err != nil {
			if reader.N == 0 {
				return errSemanticResponseTooLarge
			}
			return err
		}
		// Consume trailing whitespace within the same byte budget. A second JSON
		// value or arbitrary trailing data is not a complete dependency response.
		var extra any
		if err := decoder.Decode(&extra); err != io.EOF {
			if reader.N == 0 {
				return errSemanticResponseTooLarge
			}
			if err != nil {
				return err
			}
			return fmt.Errorf("semantic dependency returned multiple JSON values")
		}
	} else if _, err := io.Copy(io.Discard, reader); err != nil {
		return err
	}
	if reader.N == 0 {
		return errSemanticResponseTooLarge
	}
	return nil
}
