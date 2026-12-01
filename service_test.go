package groupferry

import (
	"net/netip"
	"testing"
	"time"

	"groupferry/control"
	"groupferry/forward"
	"groupferry/queries"
)

func TestSourceSpecificEndToEnd(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	clock := queries.NewManualClock(now)
	sink := forward.NewMemorySink()
	service, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	group := netip.MustParseAddr("239.35.0.1")
	a := netip.MustParseAddr("192.0.2.1")
	b := netip.MustParseAddr("192.0.2.2")
	for _, item := range []struct {
		name   string
		source netip.Addr
	}{{"one", a}, {"two", b}} {
		_, err = service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: item.name, Sequence: 1, Generation: 1, SentAt: now}, Records: []control.Record{{Type: control.RecordInclude, Group: group, Sources: []netip.Addr{item.source}, Lease: time.Minute}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	plan, err := service.PublishPlan("lab0", group, a)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Recipients) != 1 || plan.Recipients[0].Key.Receiver != "one" {
		t.Fatalf("plan=%#v", plan)
	}
	_, report, err := service.Send(forward.Datagram{ID: "d1", Interface: "lab0", Group: group, Source: a, Payload: []byte("hello")})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Gaps) != 0 || len(sink.Messages("one")) != 1 || len(sink.Messages("two")) != 0 {
		t.Fatalf("report=%#v", report)
	}
}

func TestMultiRecordValidationIsAtomic(t *testing.T) {
	service, _ := New(ServiceConfig{})
	group := netip.MustParseAddr("239.1.1.1")
	_, err := service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 1, Generation: 1}, Records: []control.Record{{Type: control.RecordJoin, Group: group}, {Type: control.RecordJoin, Group: netip.MustParseAddr("192.0.2.1")}}})
	if err == nil {
		t.Fatal("invalid transaction accepted")
	}
	if len(service.Listeners.Active("", time.Now())) != 0 {
		t.Fatal("partial record applied")
	}
}

// A failed source-filter switch must keep serving the complete old generation:
// a datagram arriving in the failed-publish window reaches the old recipients
// instead of being reported successful against an empty new-generation shell.
// Retrying the switch then publishes the new generation exactly once.
func TestFailedFilterSwitchKeepsOldPlanAndRetriesOnce(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	clock := queries.NewManualClock(now)
	sink := forward.NewMemorySink()
	service, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	group := netip.MustParseAddr("239.35.0.2")
	source := netip.MustParseAddr("192.0.2.9")
	// First generation: both receivers include the source.
	for _, receiver := range []string{"alpha", "beta"} {
		if _, err = service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: receiver, Sequence: 1, Generation: 1, SentAt: now}, Records: []control.Record{{Type: control.RecordInclude, Group: group, Sources: []netip.Addr{source}, Lease: time.Minute}}}); err != nil {
			t.Fatal(err)
		}
	}
	oldPlan, err := service.PublishPlan("lab0", group, source)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldPlan.Recipients) != 2 {
		t.Fatalf("old plan recipients=%d", len(oldPlan.Recipients))
	}
	// Switch the filter so only alpha remains, then make the publish fail.
	if _, err = service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "beta", Sequence: 2, Generation: 1, SentAt: now}, Records: []control.Record{{Type: control.RecordExclude, Group: group, Sources: []netip.Addr{source}, Lease: time.Minute}}}); err != nil {
		t.Fatal(err)
	}
	service.Plans.Fault = forward.PublishFaultAfterStaging
	if _, err = service.PublishPlan("lab0", group, source); err == nil {
		t.Fatal("injected publish fault did not fire")
	}
	service.Plans.Fault = forward.PublishFaultNone
	// Failure reason is retained and the old complete plan stays observable.
	if failure, ok := service.Plans.LastFailure(oldPlan.Key); !ok || failure.AttemptedGeneration == 0 || failure.Reason == "" {
		t.Fatalf("missing publish failure reason: %#v", failure)
	}
	current, ok := service.Plans.Current(oldPlan.Key)
	if !ok || current.Generation != oldPlan.Generation || len(current.Recipients) != 2 {
		t.Fatalf("failed switch did not keep complete old plan: %#v", current)
	}
	// A datagram arriving right now is bound to the old generation and both old
	// recipients receive it; it is not a silent zero-recipient success.
	result, _, err := service.Send(forward.Datagram{ID: "d-window", Interface: "lab0", Group: group, Source: source, Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	if result.PlanGeneration != oldPlan.Generation || len(result.Receipts) != 2 {
		t.Fatalf("window datagram not served by complete old plan: %#v", result)
	}
	if len(sink.Messages("alpha")) != 1 || len(sink.Messages("beta")) != 1 {
		t.Fatal("old recipients did not both receive the window datagram")
	}
	// Retry the switch: it publishes the new generation once and clears the
	// recorded failure. A same-generation retry afterwards is a no-op.
	newPlan, err := service.PublishPlan("lab0", group, source)
	if err != nil {
		t.Fatal(err)
	}
	if newPlan.Generation <= oldPlan.Generation || len(newPlan.Recipients) != 1 || newPlan.Recipients[0].Key.Receiver != "alpha" {
		t.Fatalf("retry did not publish complete new plan: %#v", newPlan)
	}
	if _, ok = service.Plans.LastFailure(oldPlan.Key); ok {
		t.Fatal("failure reason not cleared after successful retry")
	}
	// Republishing the very same new generation is an idempotent no-op: it must
	// not roll back or take effect a second time.
	if err = service.Plans.Publish(newPlan); err != nil {
		t.Fatalf("same-generation retry returned error: %v", err)
	}
	live, _ := service.Plans.Current(oldPlan.Key)
	if live.Generation != newPlan.Generation || len(live.Recipients) != 1 {
		t.Fatalf("idempotent retry altered the live plan: %#v", live)
	}
	// The next datagram follows the new plan: beta no longer receives.
	result, _, err = service.Send(forward.Datagram{ID: "d-after", Interface: "lab0", Group: group, Source: source, Payload: []byte("y")})
	if err != nil {
		t.Fatal(err)
	}
	if result.PlanGeneration != newPlan.Generation || len(result.Receipts) != 1 {
		t.Fatalf("post-retry datagram not bound to new plan: %#v", result)
	}
	if len(sink.Messages("beta")) != 1 {
		t.Fatal("new plan delivered to a filtered-out receiver")
	}
}
