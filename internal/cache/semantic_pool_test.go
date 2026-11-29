package cache

import (
	"errors"
	"testing"
	"time"
)

func TestSemanticPoolIndependentHalfOpenAndStaleCompletion(t *testing.T) {
	opts := DefaultSemanticBreakerOptions()
	opts.FailureThreshold = 1
	service := SemanticServiceOptions{Endpoints: []string{"http://primary.local", "http://backup.local"}}
	p, err := newSemanticPool("embedding", service, opts, newSemanticPoolMetrics())
	if err != nil {
		t.Fatal(err)
	}
	one, two, older := p.acquire(nil), p.acquire(nil), p.acquire(nil)
	if one.node.address != service.Endpoints[0] || two.node.address != service.Endpoints[1] || older.node != one.node {
		t.Fatal("least-inflight ties did not rotate")
	}
	p.finish(one, errors.New("sidecar stopped"))
	p.finish(older, nil)
	if one.node.state != semanticPoolOpen || two.node.state != semanticPoolClosed {
		t.Fatal("stale completion changed the breaker, or a peer was ejected")
	}
	p.finish(two, nil)
	one.node.openUntil = time.Now().Add(-time.Second)
	probe, peer := p.acquire(nil), p.acquire(nil)
	if !probe.probe || probe.node != one.node || probe.node.state != semanticPoolHalfOpen || peer.node != two.node {
		t.Fatal("half-open probe did not exclude concurrent requests to the endpoint")
	}
	p.finish(probe, nil)
	p.finish(peer, nil)
	if probe.node.state != semanticPoolClosed || probe.node.inflight != 0 || peer.node.inflight != 0 {
		t.Fatal("pool did not return to idle")
	}
}
