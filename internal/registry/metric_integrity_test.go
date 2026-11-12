package registry

import "testing"

func TestPrometheusMetricRejectsNonFiniteSamples(t *testing.T) {
	for _, value := range []string{"NaN", "+Inf", "-Inf"} {
		t.Run(value, func(t *testing.T) {
			if got, ok := ParsePrometheusMetric("load "+value+"\n", "load", nil); ok {
				t.Fatalf("non-finite sample marked usable: %v", got)
			}
		})
	}
}
