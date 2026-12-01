package forward

import (
	"errors"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"groupferry/filters"
	"groupferry/listeners"
)

func testPlan(generation uint64) filters.Plan {
	group := netip.MustParseAddr("239.1.1.1")
	source := netip.MustParseAddr("192.0.2.1")
	return filters.Plan{Generation: generation, BuiltAt: time.Unix(100, 0), Key: filters.PlanKey{Interface: "lab0", Group: group, Source: source}, Recipients: []filters.Recipient{{Key: listeners.Key{Interface: "lab0", Group: group, Receiver: "a"}, Verdict: filters.Verdict{Eligible: true, Reason: "included-source"}}, {Key: listeners.Key{Interface: "lab0", Group: group, Receiver: "b"}, Verdict: filters.Verdict{Eligible: true, Reason: "any-source-member"}}}}
}

func TestPublishFailureNeverExposesStaging(t *testing.T) {
	store := NewPlanStore()
	if err := store.Publish(testPlan(1)); err != nil {
		t.Fatal(err)
	}
	store.Fault = PublishFaultAfterStaging
	if err := store.Publish(testPlan(2)); err == nil {
		t.Fatal("fault did not fire")
	}
	current, _ := store.Current(testPlan(1).Key)
	if current.Generation != 1 {
		t.Fatalf("generation=%d", current.Generation)
	}
}

// A failed publish must leave the complete previous generation observable: same
// generation and the full recipient slice, never a new-generation empty shell.
func TestFailedPublishKeepsCompleteOldGenerationAndReason(t *testing.T) {
	store := NewPlanStore()
	old := testPlan(1)
	if err := store.Publish(old); err != nil {
		t.Fatal(err)
	}
	for _, fault := range []PublishFault{PublishFaultBeforeSwap, PublishFaultAfterStaging} {
		store.Fault = fault
		next := testPlan(2)
		err := store.Publish(next)
		if err == nil {
			t.Fatalf("%s: fault did not fire", fault)
		}
		current, ok := store.Current(old.Key)
		if !ok {
			t.Fatalf("%s: old plan vanished after failed publish", fault)
		}
		if current.Generation != 1 {
			t.Fatalf("%s: observed generation %d, want 1", fault, current.Generation)
		}
		if len(current.Recipients) != len(old.Recipients) {
			t.Fatalf("%s: observed %d recipients, want complete old plan with %d", fault, len(current.Recipients), len(old.Recipients))
		}
		failure, ok := store.LastFailure(old.Key)
		if !ok {
			t.Fatalf("%s: failure reason not retained", fault)
		}
		if failure.AttemptedGeneration != 2 || failure.Reason == "" || failure.At.IsZero() {
			t.Fatalf("%s: bad failure record %#v", fault, failure)
		}
	}
	// A successful retry publishes the complete new generation and clears the
	// recorded failure.
	store.Fault = PublishFaultNone
	if err := store.Publish(testPlan(2)); err != nil {
		t.Fatal(err)
	}
	current, _ := store.Current(old.Key)
	if current.Generation != 2 || len(current.Recipients) != 2 {
		t.Fatalf("retry did not publish complete new plan: %#v", current)
	}
	if _, ok := store.LastFailure(old.Key); ok {
		t.Fatal("failure reason not cleared after successful publish")
	}
}

// Retrying the already-live generation is an idempotent no-op: it must not
// error, roll back, or take effect a second time.
func TestSameGenerationRetryIsIdempotent(t *testing.T) {
	store := NewPlanStore()
	if err := store.Publish(testPlan(1)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := store.Publish(testPlan(1)); err != nil {
			t.Fatalf("retry %d returned error: %v", i, err)
		}
	}
	current, _ := store.Current(testPlan(1).Key)
	if current.Generation != 1 || len(current.Recipients) != 2 {
		t.Fatalf("idempotent retry altered live plan: %#v", current)
	}
	if _, ok := store.LastFailure(testPlan(1).Key); ok {
		t.Fatal("idempotent retry must not record a failure")
	}
}

// A generation older than the live one can never move the store backwards, even
// after a failed attempt at a newer generation.
func TestOlderGenerationCannotMoveBackwards(t *testing.T) {
	store := NewPlanStore()
	if err := store.Publish(testPlan(1)); err != nil {
		t.Fatal(err)
	}
	if err := store.Publish(testPlan(3)); err != nil {
		t.Fatal(err)
	}
	// A failed attempt at an even newer generation must not change the fence.
	store.Fault = PublishFaultAfterStaging
	if err := store.Publish(testPlan(4)); err == nil {
		t.Fatal("fault did not fire")
	}
	store.Fault = PublishFaultNone
	if err := store.Publish(testPlan(2)); err == nil {
		t.Fatal("stale generation accepted")
	}
	current, _ := store.Current(testPlan(1).Key)
	if current.Generation != 3 {
		t.Fatalf("store moved backwards: generation=%d", current.Generation)
	}
	failure, ok := store.LastFailure(testPlan(1).Key)
	if !ok || failure.AttemptedGeneration != 2 {
		t.Fatalf("backward attempt not recorded: %#v", failure)
	}
}

// A brand-new store is the state after a restart: there is no staging map and
// nothing uncommitted can ever be restored.
func TestFreshStoreHasNoStagedPlan(t *testing.T) {
	store := NewPlanStore()
	key := testPlan(1).Key
	if _, ok := store.Current(key); ok {
		t.Fatal("fresh store exposed a plan")
	}
	if all := store.All(); len(all) != 0 {
		t.Fatalf("fresh store has plans: %#v", all)
	}
	if _, ok := store.LastFailure(key); ok {
		t.Fatal("fresh store has a failure record")
	}
}

// The reported incident: a datagram arriving while a publish has failed must be
// served by the complete old generation, not recorded as a success against an
// empty recipient shell.
func TestDatagramDuringFailedPublishUsesOldPlan(t *testing.T) {
	store := NewPlanStore()
	sink := NewMemorySink()
	engine, err := NewEngine(store, sink, func() time.Time { return time.Unix(101, 0) })
	if err != nil {
		t.Fatal(err)
	}
	plan := testPlan(1)
	if err := store.Publish(plan); err != nil {
		t.Fatal(err)
	}
	store.Fault = PublishFaultAfterStaging
	if err := store.Publish(testPlan(2)); err == nil {
		t.Fatal("fault did not fire")
	}
	result, err := engine.Forward(Datagram{ID: "d-window", Interface: "lab0", Group: plan.Key.Group, Source: plan.Key.Source, Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	if result.PlanGeneration != 1 {
		t.Fatalf("datagram bound to generation %d, want old generation 1", result.PlanGeneration)
	}
	if len(result.Receipts) != 2 {
		t.Fatalf("datagram recorded %d receipts, want both old-plan recipients", len(result.Receipts))
	}
	for _, receiver := range []string{"a", "b"} {
		if len(sink.Messages(receiver)) != 1 {
			t.Fatalf("receiver %s did not receive via old plan", receiver)
		}
	}
}

// Under concurrent publishes and reads, every observed plan must be complete:
// a reader can never catch a generation with a missing recipient slice.
func TestConcurrentPublishNeverExposesPartialPlan(t *testing.T) {
	store := NewPlanStore()
	key := testPlan(1).Key
	if err := store.Publish(testPlan(1)); err != nil {
		t.Fatal(err)
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { // readers
		defer wg.Done()
		for !stop.Load() {
			plan, ok := store.Current(key)
			if ok && plan.Generation > 1 && len(plan.Recipients) == 0 {
				t.Errorf("observed empty-shell generation %d", plan.Generation)
				return
			}
		}
	}()
	go func() { // alternating failing and succeeding publishes
		defer wg.Done()
		gen := uint64(2)
		for i := 0; i < 200; i++ {
			if i%2 == 0 {
				store.Fault = PublishFaultAfterStaging
				_ = store.Publish(testPlan(gen))
				store.Fault = PublishFaultNone
			} else {
				if err := store.Publish(testPlan(gen)); err != nil {
					t.Errorf("retry gen %d failed: %v", gen, err)
					stop.Store(true)
					return
				}
				gen++
			}
		}
		stop.Store(true)
	}()
	wg.Wait()
	final, _ := store.Current(key)
	if final.Generation < 2 || len(final.Recipients) != 2 {
		t.Fatalf("final plan not complete: %#v", final)
	}
}

// A first-ever publish that fails leaves no plan at all rather than a shell.
func TestFailedFirstPublishLeavesNoPlan(t *testing.T) {
	store := NewPlanStore()
	store.Fault = PublishFaultAfterStaging
	if err := store.Publish(testPlan(1)); err == nil {
		t.Fatal("fault did not fire")
	}
	if _, ok := store.Current(testPlan(1).Key); ok {
		t.Fatal("failed first publish exposed a plan shell")
	}
	if all := store.All(); len(all) != 0 {
		t.Fatalf("failed first publish left plans: %#v", all)
	}
	failure, ok := store.LastFailure(testPlan(1).Key)
	if !ok || failure.AttemptedGeneration != 1 {
		t.Fatalf("failure reason missing: %#v", failure)
	}
	engine, _ := NewEngine(store, NewMemorySink(), func() time.Time { return time.Unix(101, 0) })
	plan := testPlan(1)
	if _, err := engine.Forward(Datagram{ID: "d-none", Interface: "lab0", Group: plan.Key.Group, Source: plan.Key.Source, Payload: []byte("x")}); err == nil {
		t.Fatal("datagram accepted with no observable plan")
	}
}

func TestFanoutRecordsPartialFailure(t *testing.T) {
	store := NewPlanStore()
	_ = store.Publish(testPlan(1))
	sink := NewMemorySink()
	sink.Fail("b", errors.New("closed"))
	engine, _ := NewEngine(store, sink, func() time.Time { return time.Unix(101, 0) })
	plan := testPlan(1)
	result, err := engine.Forward(Datagram{ID: "d1", Interface: "lab0", Group: plan.Key.Group, Source: plan.Key.Source, Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Receipts) != 2 || result.Receipts[0].Status != ReceiptDelivered || result.Receipts[1].Status != ReceiptFailed {
		t.Fatalf("receipts=%#v", result.Receipts)
	}
}

func TestDatagramWireRoundTrip(t *testing.T) {
	d := Datagram{ID: "d-9", Interface: "lab0", Group: netip.MustParseAddr("239.1.1.1"), Source: netip.MustParseAddr("192.0.2.1"), Payload: []byte("payload")}
	encoded, err := EncodeDatagram(d)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeDatagram(encoded, time.Unix(100, 0))
	if err != nil {
		t.Fatal(err)
	}
	if decoded.ID != d.ID || decoded.Interface != d.Interface || string(decoded.Payload) != "payload" {
		t.Fatalf("decoded=%#v", decoded)
	}
}
