package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

const defaultAnswerFixtureMaxBytes int64 = 64 << 20

// Immutable, explicit test data. Fixture answers never participate in routing,
// cache keys or scoring and are not inferred from evaluation labels.
type answerFixture struct {
	answers       map[string]string
	finishReasons map[string]string
	sha256        string
}

type answerFixtureDocument struct {
	Schema  string `json:"schema"`
	Entries []struct {
		Request       json.RawMessage `json:"request"`
		RequestSHA256 string          `json:"request_sha256"`
		Answer        string          `json:"answer"`
		FinishReason  string          `json:"finish_reason"`
	} `json:"entries"`
}

func loadAnswerFixture(name string, limit int64) (*answerFixture, error) {
	if limit <= 0 || limit == int64(^uint64(0)>>1) {
		return nil, fmt.Errorf("answer fixture byte limit must be positive and bounded")
	}
	if !filepath.IsAbs(name) {
		root := os.Getenv("MAAS_GATEWAY_PROJECT_ROOT")
		if !filepath.IsAbs(root) {
			return nil, fmt.Errorf("relative answer fixture requires an absolute MAAS_GATEWAY_PROJECT_ROOT")
		}
		name = filepath.Join(root, name)
	}
	file, err := os.Open(name)
	if err != nil {
		return nil, fmt.Errorf("cannot open answer fixture")
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || int64(len(raw)) > limit {
		return nil, fmt.Errorf("answer fixture read failed or exceeded byte limit")
	}
	if _, err := fixtureJSON(raw); err != nil {
		return nil, fmt.Errorf("invalid answer fixture JSON: %w", err)
	}
	var doc answerFixtureDocument
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&doc) != nil || len(doc.Entries) == 0 {
		return nil, fmt.Errorf("invalid answer fixture schema")
	}
	prehashed := doc.Schema == "routecache-mock-answers-v2"
	if doc.Schema != "routecache-mock-answers-v1" && !prehashed {
		return nil, fmt.Errorf("invalid answer fixture schema")
	}
	digest := sha256.Sum256(raw)
	fixture := &answerFixture{
		answers: make(map[string]string, len(doc.Entries)), finishReasons: make(map[string]string),
		sha256: hex.EncodeToString(digest[:]),
	}
	for i, row := range doc.Entries {
		if strings.TrimSpace(row.Answer) == "" {
			return nil, fmt.Errorf("empty answer in fixture entry %d", i)
		}
		key := row.RequestSHA256
		if prehashed {
			sum, err := hex.DecodeString(key)
			if len(row.Request) != 0 || err != nil || len(sum) != sha256.Size || key != strings.ToLower(key) {
				return nil, fmt.Errorf("invalid prehashed identity in fixture entry %d", i)
			}
		} else {
			var request chatRequest
			if key != "" || json.Unmarshal(row.Request, &request) != nil || request.Model == "" || len(request.Messages) == 0 {
				return nil, fmt.Errorf("invalid request in fixture entry %d", i)
			}
			var err error
			key, err = fixtureRequestKey(row.Request)
			if err != nil {
				return nil, fmt.Errorf("invalid identity in fixture entry %d", i)
			}
		}
		if _, exists := fixture.answers[key]; exists {
			return nil, fmt.Errorf("duplicate request identity in fixture entry %d", i)
		}
		switch row.FinishReason {
		case "", "stop":
		case "length":
			fixture.finishReasons[key] = row.FinishReason
		default:
			return nil, fmt.Errorf("invalid finish_reason in fixture entry %d", i)
		}
		fixture.answers[key] = row.Answer
	}
	return fixture, nil
}

// Preserve every request field except the two transport-only streaming fields.
// json.Number retains numerical tokens without a float64 round trip; unknown
// fields, parameter absence, nested content, order within arrays and model are
// all part of the identity. No topic/intent labels or fuzzy matching are used.
func fixtureRequestKey(raw []byte) (string, error) {
	value, err := fixtureJSON(raw)
	if err != nil {
		return "", err
	}
	object, ok := value.(map[string]any)
	if !ok {
		return "", fmt.Errorf("request must be an object")
	}
	delete(object, "stream")
	delete(object, "stream_options")
	normalized, err := json.Marshal(object)
	if err != nil {
		return "", fmt.Errorf("cannot encode fixture request")
	}
	digest := sha256.Sum256(normalized)
	return hex.EncodeToString(digest[:]), nil
}

// Controlled fixtures reject duplicate members and lossy Unicode decoding.
// U+FFFD is deliberately unsupported here, including its literal spelling.
// The legacy Mock parser is unchanged when the fixture feature is disabled.
func fixtureJSON(raw []byte) (any, error) {
	if !utf8.Valid(raw) {
		return nil, fmt.Errorf("invalid UTF-8")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var read func() (any, error)
	read = func() (any, error) {
		token, err := decoder.Token()
		if err != nil {
			return nil, fmt.Errorf("invalid JSON token")
		}
		if text, ok := token.(string); ok && strings.ContainsRune(text, utf8.RuneError) {
			return nil, fmt.Errorf("unsupported Unicode replacement character")
		}
		switch token {
		case json.Delim('{'):
			object := map[string]any{}
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return nil, fmt.Errorf("invalid object key")
				}
				key, ok := keyToken.(string)
				if !ok || strings.ContainsRune(key, utf8.RuneError) {
					return nil, fmt.Errorf("invalid object key")
				}
				if _, exists := object[key]; exists {
					return nil, fmt.Errorf("duplicate object key")
				}
				value, err := read()
				if err != nil {
					return nil, err
				}
				object[key] = value
			}
			end, err := decoder.Token()
			if err != nil || end != json.Delim('}') {
				return nil, fmt.Errorf("invalid object end")
			}
			return object, nil
		case json.Delim('['):
			array := []any{}
			for decoder.More() {
				value, err := read()
				if err != nil {
					return nil, err
				}
				array = append(array, value)
			}
			end, err := decoder.Token()
			if err != nil || end != json.Delim(']') {
				return nil, fmt.Errorf("invalid array end")
			}
			return array, nil
		default:
			if _, bad := token.(json.Delim); bad {
				return nil, fmt.Errorf("unexpected delimiter")
			}
			return token, nil
		}
	}
	value, err := read()
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, fmt.Errorf("expected one JSON value")
	}
	return value, nil
}

// Keep exactly the configured number of simulated decode units and nonempty
// content events. Short answers are right-padded with spaces; longer UTF-8 text
// is split on rune boundaries. These units are explicitly NOT real tokens.
func answerFixtureTokens(answer string, units int) []string {
	if units <= 0 {
		return nil
	}
	runes := []rune(answer)
	tokens := make([]string, units)
	if len(runes) < units {
		for i := range tokens {
			if i < len(runes) {
				tokens[i] = string(runes[i])
			} else {
				tokens[i] = " "
			}
		}
	} else {
		for i := range tokens {
			tokens[i] = string(runes[i*len(runes)/units : (i+1)*len(runes)/units])
		}
	}
	return tokens
}
