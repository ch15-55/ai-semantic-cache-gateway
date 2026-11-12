package routing

import "testing"

func TestOutputTokenScannerCannotWrapOverflowIntoSmallPositive(t *testing.T) {
	for _, literal := range []string{"18446744073709551617", "36893488147419103233"} {
		body := []byte(`{"max_tokens":` + literal + `,"messages":[]}`)
		if _, got, ok := scanOutputTokenFields(body); ok {
			t.Fatalf("overflowed %s accepted by fast path as %v", literal, got)
		}
	}
}
