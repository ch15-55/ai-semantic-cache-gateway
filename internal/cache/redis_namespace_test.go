package cache

import (
	"context"
	"reflect"
	"testing"
	"time"
)

func TestRedisNamespaceTreatsGlobCharactersLiterally(t *testing.T) {
	s := &redisStore{prefix: `cache:*?[x]\:`}
	if got, want := s.namespacePattern(), `cache:\*\?\[x\]\\:*`; got != want {
		t.Fatalf("namespace was interpreted as a Redis glob: got %q want %q", got, want)
	}
	keys := []string{`cache:neighbor:x:secret`, s.prefix + "owned", `other:cache:*?[x]\:secret`}
	if got := s.namespaceKeys(keys); !reflect.DeepEqual(got, []string{s.prefix + "owned"}) {
		t.Fatalf("namespace filtering included a neighboring key: %q", got)
	}
}

func TestRedisPurgeLiteralPrefixKeepsNeighbors(t *testing.T) {
	addr := testRedisAddr(t)
	store, err := NewRedisStore(RedisStoreOptions{Addr: addr, KeyPrefix: "routecache:test:literal:*:", TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	s := store.(*redisStore)
	defer s.Close()
	ctx := context.Background()
	neighbor := "routecache:test:literal:neighbor:outside"
	defer s.client.Del(ctx, neighbor)
	if err := s.client.Set(ctx, neighbor, "neighbor", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("owned", &Entry{Value: []byte("owned"), StoredAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if entries := s.Stats().Entries; entries != 1 {
		t.Fatalf("literal namespace counted %d entries, expected 1", entries)
	}
	if deleted := s.PurgeAll(); deleted != 1 {
		t.Fatalf("literal purge deleted %d entries, expected 1", deleted)
	}
	if exists, err := s.client.Exists(ctx, neighbor).Result(); err != nil || exists != 1 {
		t.Fatalf("purge crossed into the neighboring namespace: exists=%d err=%v", exists, err)
	}
}
