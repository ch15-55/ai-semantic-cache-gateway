package routing

import "testing"

func TestColdDispatchBalancesComparableReplicasAndRefunds(t *testing.T) {
	var s Scheduler
	peers := []ScoreBreakdown{
		{InstanceID: "a", endpointWeight: 2},
		{InstanceID: "b", endpointWeight: 1, Cost: .01},
	}
	counts := map[string]int{}
	for range 60 {
		pick, finish := s.claimColdReplica("model", peers, coldReplicaEligibility(peers[0], Weights{}, .02))
		counts[pick.InstanceID]++
		finish(pick.InstanceID)
	}
	if counts["a"] != 40 || counts["b"] != 20 {
		t.Fatalf("comparable weighted distribution: %v", counts)
	}
	pick, finish := s.claimColdReplica("other", peers, coldReplicaEligibility(peers[0], Weights{}, .02))
	if pick.InstanceID != "a" {
		t.Fatal("another model inherited dispatch claims")
	}
	finish("b")
	for range 2 {
		pick, finish := s.claimColdReplica("other", peers, coldReplicaEligibility(peers[0], Weights{}, .02))
		if pick.InstanceID != "a" {
			t.Fatal("tentative claim was not refunded or fallback was not accounted")
		}
		finish(pick.InstanceID)
	}
	// The candidate set has already excluded busy/failed replicas.
	pick, finish = s.claimColdReplica("other", peers[:1], func(*ScoreBreakdown) bool { return true })
	finish(pick.InstanceID)
	pick, finish = s.claimColdReplica("other", peers, coldReplicaEligibility(peers[0], Weights{}, .005))
	defer finish("")
	if pick.InstanceID != "a" {
		t.Fatal("cold balance bypassed the cost band")
	}
}

func TestColdDispatchPrefersLiveLoadAndCountsPendingClaims(t *testing.T) {
	var s Scheduler
	peers := []ScoreBreakdown{
		{InstanceID: "a", EffectiveInflight: 6, endpointWeight: 1},
		{InstanceID: "b", EffectiveInflight: 7, endpointWeight: 1},
	}
	eligible := coldReplicaEligibility(peers[0], Weights{}, .02)
	for range 8 {
		pick, finish := s.claimColdReplica("m", peers[:1], eligible)
		finish(pick.InstanceID)
	}
	pick, finish := s.claimColdReplica("m", peers, eligible)
	if pick.InstanceID != "a" {
		t.Fatal("dispatch history overrode live load")
	}
	next, closeNext := s.claimColdReplica("m", peers, eligible)
	if next.InstanceID != "b" {
		t.Fatal("the pending claim did not break the live-load tie")
	}
	finish("")
	closeNext(next.InstanceID)
}
