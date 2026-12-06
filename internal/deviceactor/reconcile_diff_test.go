package deviceactor

import (
	"errors"
	"strings"
	"testing"
	"time"

	"example.com/usp-controller/internal/device"
	"example.com/usp-controller/internal/protocol"
	"google.golang.org/protobuf/proto"
)

func TestQueuedReconcileRechecksUnchangedPathFreshness(t *testing.T) {
	for _, stage := range []string{"maintenance", "after-export", "during-rate-admission"} {
		t.Run(stage, func(t *testing.T) {
			a, _, f, now := managedActor(t)
			a.opts.Policy.CommandTimeoutSeconds = 180
			a.opts.Policy.Paths["Device.Test.Stable"] = device.ManagedPath{Type: "string", Writable: true}
			if _, err := a.Report(ctx, ReportRequest{ID: "stable", Identity: identity, ReceivedAt: *now, Values: map[string]device.ParameterValue{"Device.Test.Stable": value}}); err != nil {
				t.Fatal(err)
			}
			*now = now.Add(4 * time.Minute)
			observe(t, a, "changing", *now, "old")
			if _, err := a.SetDesired(ctx, device.SetDesiredRequest{ID: "desired", Values: map[string]device.ParameterValue{"Device.Test.Value": value, "Device.Test.Stable": value}}); err != nil {
				t.Fatal(err)
			}
			s, err := a.load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			request, _ := a.planReconciliation(s, a.opts.Now())
			if request == nil || len(request.GetSet().UpdateObjs[0].ParamSettings) != 1 {
				t.Fatal("fixture must omit already-converged path", request)
			}
			if err = a.scheduleReconciliation(ctx, s); err != nil {
				t.Fatal(err)
			}
			switch stage {
			case "maintenance":
				*now = now.Add(2 * time.Minute)
			case "after-export":
				if _, err = a.HandleNotify(ctx, valueNotification("export", *now)); err != nil {
					t.Fatal(err)
				}
				a.publisher = &eventSink{after: func() { *now = now.Add(2 * time.Minute) }}
			case "during-rate-admission":
				armed := false
				budget, err := device.NewAttemptRateBudget(1, 1, func() time.Time {
					if armed {
						*now = now.Add(2 * time.Minute)
					}
					return *now
				})
				if err != nil {
					t.Fatal(err)
				}
				a.opts.AttemptRateBudget = budget
				armed = true
			}
			if err = a.Tick(ctx); err != nil || len(f.calls) != 0 {
				t.Fatal("sent with stale unchanged desired path", err)
			}
			c, err := a.GetCommand(ctx, "reconcile-1")
			if err != nil || c.State != device.CommandCancelled || c.MessageID != "" || c.AttemptSequence != 0 {
				t.Fatal("stale diff crossed begin", c, err)
			}
		})
	}
}

func TestQueuedReconcileRequiresCompleteCurrentDiff(t *testing.T) {
	for _, mode := range []string{"new-drift", "converged-path", "same-diff"} {
		t.Run(mode, func(t *testing.T) {
			a, _, f, now := managedActor(t)
			a.opts.Policy.Paths["Device.Test.Stable"] = device.ManagedPath{Type: "string", Writable: true}
			initial := map[string]device.ParameterValue{"Device.Test.Value": {Type: "string", Value: "old"}, "Device.Test.Stable": value}
			if _, err := a.Report(ctx, ReportRequest{ID: "initial", Identity: identity, ReceivedAt: *now, Values: initial}); err != nil {
				t.Fatal(err)
			}
			if _, err := a.SetDesired(ctx, device.SetDesiredRequest{ID: "desired", Values: map[string]device.ParameterValue{"Device.Test.Value": value, "Device.Test.Stable": value}}); err != nil {
				t.Fatal(err)
			}
			s, err := a.load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err = a.scheduleReconciliation(ctx, s); err != nil {
				t.Fatal(err)
			}
			*now = now.Add(time.Second)
			updated := map[string]device.ParameterValue{}
			switch mode {
			case "new-drift":
				updated["Device.Test.Stable"] = device.ParameterValue{Type: "string", Value: "drifted"}
			case "converged-path":
				updated["Device.Test.Value"] = value
			case "same-diff":
				updated["Device.Test.Value"] = device.ParameterValue{Type: "string", Value: "another-old-value"}
			}
			if _, err = a.Report(ctx, ReportRequest{ID: "update", Identity: identity, ReceivedAt: *now, Values: updated}); err != nil {
				t.Fatal(err)
			}
			if err = a.Tick(ctx); err != nil {
				t.Fatal(err)
			}
			c, err := a.GetCommand(ctx, "reconcile-1")
			if err != nil {
				t.Fatal(err)
			}
			if mode == "same-diff" {
				if len(f.calls) != 1 || c.State != device.CommandAwaitingResponse {
					t.Fatal("valid unchanged diff rejected", c)
				}
			} else {
				if len(f.calls) != 0 || c.State != device.CommandCancelled || c.AttemptSequence != 0 {
					t.Fatal("obsolete diff sent", c)
				}
				if err = a.Tick(ctx); err != nil || len(f.calls) != 0 {
					t.Fatal("cancelled revision replanned", err)
				}
			}
		})
	}
}

func TestOversizedGeneratedReadDoesNotConsumeQueueOrReceipt(t *testing.T) {
	a, b, sender, now := managedActor(t)
	a.opts.MaxBytes = 4 * protocol.MaxRecord
	a.opts.Policy.ObserveGetResponses = true
	a.opts.Policy.ReadBeforeReconcile = true
	path := "Device." + strings.Repeat("X", protocol.MaxRecord)
	a.opts.Policy.Paths[path] = device.ManagedPath{Type: value.Type, Writable: true}
	if _, err := a.SetDesired(ctx, device.SetDesiredRequest{ID: "desired", Values: map[string]device.ParameterValue{path: value}}); err != nil {
		t.Fatal(err)
	}
	saves := b.saves
	if err := a.Tick(ctx); err == nil || b.saves != saves || len(sender.calls) != 0 {
		t.Fatal("oversized generated read crossed admission", err)
	}
	if _, err := a.GetCommand(ctx, "reconcile-observe-1"); !errors.Is(err, ErrNotFound) {
		t.Fatal("oversized generated read left a command", err)
	}
	if _, err := a.EnqueueCommand(ctx, command("explicit", now.Add(time.Minute))); err != nil {
		t.Fatal(err)
	}
	if err := a.Tick(ctx); err != nil || len(sender.calls) != 1 {
		t.Fatal("explicit command could not dispatch after rejected plan", err)
	}
}

func TestPreviouslyQueuedOversizedGeneratedReadUnblocksFIFO(t *testing.T) {
	a, _, sender, now := managedActor(t)
	a.opts.MaxBytes = 4 * protocol.MaxRecord
	a.opts.Policy.ObserveGetResponses = true
	a.opts.Policy.ReadBeforeReconcile = true
	path := "Device." + strings.Repeat("X", protocol.MaxRecord)
	a.opts.Policy.Paths[path] = device.ManagedPath{Type: value.Type, Writable: true}
	if _, err := a.SetDesired(ctx, device.SetDesiredRequest{ID: "desired", Values: map[string]device.ParameterValue{path: value}}); err != nil {
		t.Fatal(err)
	}
	s, err := a.load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	req, _ := a.planObservation(s, a.opts.Now())
	payload, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	// Restore the shape an older writer persisted before wire validation.
	id := device.RequestID("reconcile-observe-1")
	deadline := now.Add(time.Minute).UTC()
	fp, err := fingerprint(struct {
		Payload  []byte
		Deadline time.Time
	}{payload, deadline})
	if err != nil {
		t.Fatal(err)
	}
	s.Commands[id] = storedCommand{ObservationRevision: 1, Receipt: device.CommandReceipt{ID: id, Revision: 1, State: device.CommandQueued}, Payload: payload, Deadline: deadline}
	s.Receipts[id] = receipt{Kind: "command", Fingerprint: fp, Revision: 1}
	s.Queue = append(s.Queue, id)
	if err := a.saveOrdinary(ctx, s); err != nil {
		t.Fatal(err)
	}
	if _, err := a.EnqueueCommand(ctx, command("explicit", deadline)); err != nil {
		t.Fatal(err)
	}
	if err := a.Tick(ctx); err != nil || len(sender.calls) != 0 {
		t.Fatal("oversized generated command was not retired before dispatch", err)
	}
	c, err := a.GetCommand(ctx, id)
	if err != nil || c.State != device.CommandCancelled || c.AttemptSequence != 0 || c.MessageID != "" {
		t.Fatal("invalid retirement", c, err)
	}
	if err := a.Tick(ctx); err != nil || len(sender.calls) != 1 {
		t.Fatal("explicit command did not progress on the next turn", err)
	}
}

func TestStatusSamplesEligibilityAndCoverageAtSameTime(t *testing.T) {
	a, _, _, now := managedActor(t)
	observe(t, a, "observed", *now, "old")
	if _, err := a.SetDesired(ctx, desired("desired", 0)); err != nil {
		t.Fatal(err)
	}
	expiry := now.Add(a.opts.Freshness)
	calls := 0
	a.opts.Now = func() time.Time {
		calls++
		if calls == 1 {
			return expiry.Add(-time.Nanosecond)
		}
		return expiry
	}
	status, err := a.GetStatus(ctx)
	if err != nil || status.Reconciliation != "eligible" || status.Convergence != "pending" ||
		status.ObservationCoverage == nil || status.ObservationCoverage.Fresh != 1 {
		t.Fatal("status mixed observation samples across expiry", status, err)
	}
}
