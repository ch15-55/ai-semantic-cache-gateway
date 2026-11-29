package main

import (
	"encoding/json"
	"testing"
	"time"
)

func TestTuneScanWindows(t *testing.T) {
	base := tuneDefaults()
	if base.Seconds != 12 || base.drainSeconds() != 15 || base.timeLimit() != 198*time.Second {
		t.Fatalf("unexpected defaults: %+v, %d, %s", base, base.drainSeconds(), base.timeLimit())
	}
	for _, tc := range []struct {
		body  string
		valid bool
	}{
		{`{}`, true},
		{`{"levels":[1,8],"seconds_per_level":1}`, true},
		{`{"levels":[1,8],"seconds_per_level":30}`, true},
		{`{"levels":[1,8],"seconds_per_level":31}`, false},
		{`{"levels":[1,8],"seconds_per_level":0}`, false},
		{`{"levels":[8,8],"seconds_per_level":30}`, false},
	} {
		in := tuneDefaults()
		if err := json.Unmarshal([]byte(tc.body), &in); err != nil {
			t.Fatal(err)
		}
		if valid := in.validate() == nil; valid != tc.valid {
			t.Fatalf("validate(%s) = %v", tc.body, valid)
		}
		if tc.valid && in.timeLimit() < time.Duration(len(in.Levels)*(in.Seconds+in.drainSeconds())+smokeSeconds)*time.Second {
			t.Fatalf("deadline does not accommodate scan, drain and smoke for %s", tc.body)
		}
	}
}
