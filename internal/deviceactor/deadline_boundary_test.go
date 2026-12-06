package deviceactor

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"example.com/usp-controller/internal/device"
)

type delayedBeginBackend struct {
	*memoryBackend
	afterBegin func()
	commandID  device.RequestID
}

func (b delayedBeginBackend) Save(ctx context.Context, data []byte) error {
	if err := b.memoryBackend.Save(ctx, data); err != nil {
		return err
	}
	var s snapshot
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	if s.Commands[b.commandID].Receipt.State == device.CommandAttempting {
		b.afterBegin()
	}
	return nil
}

func TestDeadlineDuringConfirmedBeginSkipsHandoffAndNeverReplays(t *testing.T) {
	for _, offset := range []time.Duration{0, time.Second} {
		t.Run(offset.String(), func(t *testing.T) {
			a, b, f, now := executable(t)
			deadline := now.Add(time.Minute)
			if _, err := a.EnqueueCommand(ctx, command("command", deadline)); err != nil {
				t.Fatal(err)
			}
			a.backend = delayedBeginBackend{memoryBackend: b, commandID: "command", afterBegin: func() { *now = deadline.Add(offset) }}
			if err := a.Tick(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("elapsed deadline did not stop handoff", err)
			}
			begun, err := a.GetCommand(ctx, "command")
			if err != nil || begun.State != device.CommandAttempting || begun.AttemptSequence != 1 || begun.MessageID == "" || len(f.calls) != 0 {
				t.Fatal("durable begin was lost or handed off", begun, err)
			}
			restarted, err := NewExecuting(identity, b, a.opts, f)
			if err != nil {
				t.Fatal(err)
			}
			// Clock recovery must not make a previously begun attempt eligible again.
			*now = deadline.Add(-time.Second)
			for i := 0; i < 2; i++ {
				if err := restarted.Tick(ctx); err != nil {
					t.Fatal(err)
				}
			}
			recovered, err := restarted.GetCommand(ctx, "command")
			if err != nil || recovered.State != device.CommandUnknown || recovered.MessageID != begun.MessageID || recovered.AttemptSequence != 1 || len(f.calls) != 0 {
				t.Fatal("elapsed durable attempt replayed", recovered, err)
			}
		})
	}
}

func TestObservationExpiryDuringBeginSkipsGeneratedWriteHandoff(t *testing.T) {
	a, b, sender, now := managedActor(t)
	observe(t, a, "observed", *now, "old")
	if _, err := a.SetDesired(ctx, desired("desired", 0)); err != nil {
		t.Fatal(err)
	}
	expiry := now.Add(a.opts.Freshness)
	*now = expiry.Add(-time.Second)
	a.backend = delayedBeginBackend{
		memoryBackend: b, commandID: "reconcile-1",
		afterBegin: func() { *now = expiry },
	}
	if err := a.Tick(ctx); !errors.Is(err, ErrConflict) || len(sender.calls) != 0 {
		t.Fatal("generated write crossed handoff with expired evidence", err)
	}
	begun, err := a.GetCommand(ctx, "reconcile-1")
	if err != nil || begun.State != device.CommandAttempting || !now.Before(begun.Deadline) {
		t.Fatal("expected a committed attempt with time remaining", begun.State, err)
	}
	restarted, err := NewExecuting(identity, b, a.opts, sender)
	if err != nil {
		t.Fatal(err)
	}
	*now = expiry.Add(-time.Second)
	if err := restarted.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	recovered, err := restarted.GetCommand(ctx, begun.ID)
	if err != nil || recovered.State != device.CommandUnknown || recovered.MessageID != begun.MessageID || len(sender.calls) != 0 {
		t.Fatal("committed attempt was lost or replayed", recovered.State, err)
	}
}

type deadlineRecordingSender struct {
	*fakeSender
	deadline time.Time
}

func (f *deadlineRecordingSender) Publish(ctx context.Context, id device.DeviceIdentity, attempt device.PublishAttempt) (device.PublishResult, error) {
	f.deadline, _ = ctx.Deadline()
	return f.fakeSender.Publish(ctx, id, attempt)
}

func TestGeneratedWriteTransportDeadlineIncludesUnchangedObservations(t *testing.T) {
	a, _, f, now := managedActor(t)
	sender := &deadlineRecordingSender{fakeSender: f}
	a.transport = sender
	a.opts.Policy.Paths["Device.Test.Stable"] = device.ManagedPath{Type: "string", Writable: true}
	if _, err := a.Report(ctx, ReportRequest{ID: "stable", Identity: identity, ReceivedAt: *now, Values: map[string]device.ParameterValue{"Device.Test.Stable": value}}); err != nil {
		t.Fatal(err)
	}
	expiry := now.Add(a.opts.Freshness)
	*now = expiry.Add(-time.Second)
	observe(t, a, "changing", *now, "old")
	if _, err := a.SetDesired(ctx, device.SetDesiredRequest{ID: "desired", Values: map[string]device.ParameterValue{"Device.Test.Value": value, "Device.Test.Stable": value}}); err != nil {
		t.Fatal(err)
	}
	if err := a.Tick(ctx); err != nil || len(f.calls) != 1 {
		t.Fatal("eligible generated write did not dispatch", err)
	}
	if !sender.deadline.Equal(expiry) || !f.calls[0].Deadline.After(expiry) {
		t.Fatal("transport was not bounded by the omitted observation", sender.deadline, f.calls[0].Deadline)
	}
}
