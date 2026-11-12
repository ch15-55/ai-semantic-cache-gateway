package prefix

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestDirectoryCapacityBoundsUniquePrefixesAndKeepsExistingUpdates(t *testing.T) {
	d := NewDirectory(Options{MaxEntries: 3, MaxInstancesPerPrefix: 2})
	for i := 0; i < 3; i++ {
		d.Observe(fmt.Sprintf("kept-%d", i), "node")
	}
	for i := 0; i < 10000; i++ {
		d.Observe(fmt.Sprintf("overflow-%d", i), "node")
	}
	if got := d.Stats(); got.Prefixes != 3 || got.Records != 3 || got.CapacityDrops != 10000 {
		t.Fatalf("unique-prefix pressure escaped the capacity bound: %+v", got)
	}
	d.mu.Lock()
	d.entries["kept-0"]["node"] = time.Now().Add(-time.Hour)
	d.mu.Unlock()
	d.Observe("kept-0", "node")
	if d.Weight("kept-0", "node") <= 0 {
		t.Fatal("full directory stopped refreshing an existing prefix")
	}
	d.Observe("kept-0", "peer")
	if got := d.Stats(); got.Prefixes != 3 || got.Records != 4 || got.CapacityDrops != 10000 {
		t.Fatalf("existing-prefix instance update changed key admission: %+v", got)
	}
	d.Forget("node")
	d.Observe("replacement", "new-node")
	if d.Weight("replacement", "new-node") <= 0 || d.Stats().Prefixes > 3 {
		t.Fatal("released prefix capacity could not be reused")
	}
}

type capacitySharedSnapshot struct {
	data map[string]map[string]time.Time
}

func (*capacitySharedSnapshot) Publish(context.Context, string, string, time.Time) error { return nil }
func (*capacitySharedSnapshot) Forget(context.Context, string) error                     { return nil }
func (s *capacitySharedSnapshot) Snapshot(context.Context) (map[string]map[string]time.Time, error) {
	return s.data, nil
}

func TestSharedImportRespectsPrefixAndInstanceBounds(t *testing.T) {
	fresh := time.Now()
	s := &capacitySharedSnapshot{data: map[string]map[string]time.Time{"existing": {"node": fresh}}}
	d := NewDirectory(Options{Shared: s, MaxEntries: 4, MaxInstancesPerPrefix: 2})
	d.mu.Lock()
	d.entries["existing"] = map[string]time.Time{"node": fresh.Add(-time.Hour)}
	d.byInstance["node"] = map[string]struct{}{"existing": {}}
	d.records.Store(1)
	d.mu.Unlock()
	for i := 0; i < 1000; i++ {
		instances := map[string]time.Time{}
		for j := 0; j < 10; j++ {
			instances[fmt.Sprintf("node-%d", j)] = fresh.Add(time.Duration(j) * time.Millisecond)
		}
		s.data[fmt.Sprintf("remote-%d", i)] = instances
	}
	if _, err := d.SyncFromShared(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := d.Stats(); got.Prefixes != 4 || got.Records != 7 || got.CapacityDrops != 997 {
		t.Fatalf("shared import exceeded the configured bounds: %+v", got)
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if !d.entries["existing"]["node"].Equal(fresh) {
		t.Fatal("new-key pressure prevented an existing remote entry refresh")
	}
	for key, instances := range d.entries {
		if len(instances) > 2 {
			t.Fatalf("prefix %s retained %d instances", key, len(instances))
		}
	}
}

func TestDirectoryResourceDefaultsRemainCompatible(t *testing.T) {
	stats := NewDirectory(Options{}).Stats()
	if stats.MaxEntries != DefaultMaxEntries || stats.MaxSharedPublishes != DefaultMaxSharedPublishes {
		t.Fatalf("unexpected resource defaults: %+v", stats)
	}
}
