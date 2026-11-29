package tagutil

import (
	"reflect"
	"testing"
)

func TestNormalize(t *testing.T) {
	for _, tc := range []struct {
		name               string
		in, want           []string
		maxTags, maxLength int
		reason             string
	}{
		{"empty", nil, []string{}, 0, 0, ""},
		{"trim and deduplicate", []string{" b ", "A", "b", "a", "1.x/y:z-_"}, []string{"1.x/y:z-_", "A", "a", "b"}, 5, 9, ""},
		{"inclusive length", []string{" ab "}, []string{"ab"}, 1, 2, ""},
		{"raw count before deduplication", []string{"a", "a"}, nil, 1, 4, "too_many_tags"},
		{"long", []string{"abc"}, nil, 1, 2, "tag_too_long"},
		{"space", []string{"a b"}, nil, 1, 8, "invalid_tag"},
		{"blank", []string{" "}, nil, 1, 8, "invalid_tag"},
		{"first character", []string{"-a"}, nil, 1, 8, "invalid_tag"},
		{"non ASCII", []string{"主题"}, nil, 1, 8, "invalid_tag"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := append([]string(nil), tc.in...)
			got, err := Normalize(tc.in, tc.maxTags, tc.maxLength)
			if reason := errorReason(err); reason != tc.reason || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Normalize() = %v, %q; want %v, %q", got, reason, tc.want, tc.reason)
			}
			if !reflect.DeepEqual(in, tc.in) {
				t.Fatalf("input changed: %v", tc.in)
			}
		})
	}
}

func errorReason(err error) string {
	if err != nil {
		return err.Error()
	}
	return ""
}
