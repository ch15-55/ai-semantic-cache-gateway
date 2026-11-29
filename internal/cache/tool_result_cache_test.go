package cache

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"
)

func TestV34ToolResultCacheLifecycle(t *testing.T) {
	for _, driver := range []string{"memory", "redis"} {
		t.Run(driver, func(t *testing.T) {
			opts := DefaultOptions()
			opts.Tags.Enabled = true
			opts.ToolResult = ToolResultOptions{Enabled: true, TTL: time.Minute, MaxEntries: 2}
			opts.Policy = DefaultPolicy()
			opts.Policy.AutoDetectReadonlyAnnotations = true
			opts.Policy.ReadOnlyTools = []string{"listed"}
			if driver == "redis" {
				opts.L2Addr = os.Getenv("ROUTECACHE_TEST_REDIS")
				if opts.L2Addr == "" {
					t.Skip("isolated Redis address is unavailable")
				}
				opts.L2Driver, opts.Epoch = driver, uint64(time.Now().UnixNano())
			}
			o, err := New(opts)
			if err != nil {
				t.Fatal(err)
			}
			if r, ok := o.l2.(*redisStore); ok {
				t.Cleanup(func() { _ = r.Close() })
			}
			ctx := context.Background()
			const tenant = "test-a"
			request := ToolResultRequest{Name: "listed", Arguments: json.RawMessage(`{"z":{"b":2,"a":1},"id":1}`), Tags: []string{"old"}, Result: json.RawMessage(`{"ok":true}`)}
			if err := o.StoreToolResult(ctx, tenant, request); err != nil {
				t.Fatal(err)
			}
			request.Tags = []string{"new"}
			if err := o.StoreToolResult(ctx, tenant, request); err != nil {
				t.Fatal(err)
			}
			request.Arguments = json.RawMessage(`{"id":1,"z":{"a":1,"b":2}}`)
			request.Tags = nil
			if receipt, err := o.InvalidateTags(ctx, tenant, []string{"old"}); err != nil || receipt.ToolResultDeleted != 0 {
				t.Fatalf("superseded tag: %+v, %v", receipt, err)
			}
			assertLookup := func(who string, hit bool) {
				t.Helper()
				got, err := o.LookupToolResult(ctx, who, request)
				if err != nil || (got != nil) != hit || hit && string(got) != string(request.Result) {
					t.Fatalf("tenant=%s result=%s err=%v, hit=%v", who, got, err, hit)
				}
			}
			assertLookup(tenant, true)
			assertLookup("test-b", false)
			if receipt, err := o.InvalidateTags(ctx, tenant, []string{"new"}); err != nil || receipt.ToolResultDeleted != 1 {
				t.Fatalf("active tag: %+v, %v", receipt, err)
			}
			assertLookup(tenant, false)
			for _, args := range []string{`{"id":2}`, `{"id":3}`, `{"id":4}`} {
				entry := request
				entry.Arguments = json.RawMessage(args)
				if err := o.StoreToolResult(ctx, tenant, entry); err != nil {
					t.Fatal(err)
				}
				got, err := o.LookupToolResult(ctx, tenant, entry)
				if err != nil || got == nil {
					t.Fatalf("fresh store was evicted: %s %v", got, err)
				}
			}
			request.Arguments = json.RawMessage(`{"id":2}`)
			assertLookup(tenant, false)
			request.Annotations = json.RawMessage(`{"readOnlyHint":true,"destructiveHint":true}`)
			if err := o.StoreToolResult(ctx, tenant, request); !errors.Is(err, ErrToolResultDenied) {
				t.Fatalf("destructive allowlisted tool: %v", err)
			}
		})
	}
}

func TestV34ReadOnlyAnnotationsFailClosed(t *testing.T) {
	p := DefaultPolicy()
	p.AutoDetectReadonlyAnnotations = true
	p.ReadOnlyTools = []string{"listed"}
	temp := 0.0
	for _, tc := range []struct {
		declaration string
		want        ToolPolicyOutcome
	}{
		{`{"type":"function","function":{"name":"lookup","annotations":{"readOnlyHint":true}}}`, ToolAllowedReadOnly},
		{`{"type":"function","function":{"name":"lookup"},"x-read-only":true}`, ToolAllowedReadOnly},
		{`{"type":"function","function":{"name":"listed","annotations":{"readOnlyHint":true,"destructiveHint":true}}}`, ToolDeniedWrite},
		{`{"type":"function","function":{"name":"lookup"},"annotations":{"readOnlyHint":"true"}}`, ToolDeniedWrite},
		{`{"type":"function","function":{"name":"lookup"},"x-read-only":true},{"type":"function","function":{"name":"unknown"}}`, ToolDeniedWrite},
	} {
		got := p.Check(CheckInput{Tools: []byte("[" + tc.declaration + "]"), Temperature: &temp})
		if got.ToolOutcome != tc.want || got.Allowed != (tc.want == ToolAllowedReadOnly) {
			t.Errorf("%s => %+v, want %s", tc.declaration, got, tc.want)
		}
	}
}
