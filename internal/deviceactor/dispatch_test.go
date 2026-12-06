package deviceactor

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"example.com/usp-controller/internal/device"
	"example.com/usp-controller/internal/pb/usp"
	"example.com/usp-controller/internal/protocol"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type fakeSender struct {
	calls     []device.PublishAttempt
	ready     bool
	err       error
	afterSend func()
}

func (f *fakeSender) Ready() bool { return f.ready }
func (f *fakeSender) Publish(_ context.Context, _ device.DeviceIdentity, p device.PublishAttempt) (device.PublishResult, error) {
	f.calls = append(f.calls, p)
	if f.afterSend != nil {
		f.afterSend()
	}
	return device.PublishResult{BrokerAccepted: f.err == nil}, f.err
}
func executable(t *testing.T) (*Actor, *memoryBackend, *fakeSender, *time.Time) {
	t.Helper()
	a, b, now := fixture(t)
	f := &fakeSender{ready: true}
	a, err := NewExecuting(identity, b, a.opts, f)
	if err != nil {
		t.Fatal(err)
	}
	return a, b, f, now
}
func response(mid string) *usp.Msg {
	return &usp.Msg{Header: &usp.Header{MsgId: mid, MsgType: usp.Header_GET_RESP}, Body: &usp.Body{MsgBody: &usp.Body_Response{Response: &usp.Response{RespType: &usp.Response_GetResp{GetResp: &usp.GetResp{}}}}}}
}
func TestDispatchOneFlightAndCorrelate(t *testing.T) {
	a, _, f, now := executable(t)
	for _, id := range []device.RequestID{"one", "two"} {
		if _, err := a.EnqueueCommand(ctx, command(id, now.Add(time.Minute))); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if len(f.calls) != 1 {
		t.Fatal("multiple in flight")
	}
	c, _ := a.GetCommand(ctx, "one")
	if c.State != device.CommandAwaitingResponse || c.MessageID == "" {
		t.Fatal(c)
	}
	msg := response(c.MessageID)
	bad := identity
	bad.AgentID = "other"
	if err := a.HandleResponse(ctx, device.DeviceResponse{Identity: bad, Message: msg}); !errors.Is(err, ErrInvalid) {
		t.Fatal("wrong identity accepted", err)
	}
	if err := a.HandleResponse(ctx, device.DeviceResponse{Identity: identity, Message: response("wrong")}); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if err := a.HandleResponse(ctx, device.DeviceResponse{Identity: identity, Message: msg}); err != nil {
		t.Fatal(err)
	}
	if err := a.HandleResponse(ctx, device.DeviceResponse{Identity: identity, Message: msg}); err != nil {
		t.Fatal("duplicate", err)
	}
	c, _ = a.GetCommand(ctx, "one")
	if c.State != device.CommandSucceeded || !proto.Equal(c.Result, msg) {
		t.Fatal(c)
	}
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if len(f.calls) != 2 {
		t.Fatal("next did not dispatch")
	}
}
func TestUncertaintyBoundariesNeverReplay(t *testing.T) {
	for _, scenario := range []string{"begin-failure", "begin-ambiguous", "send-error", "finish-failure", "finish-ambiguous"} {
		t.Run(scenario, func(t *testing.T) {
			a, b, f, now := executable(t)
			a.EnqueueCommand(ctx, command("one", now.Add(time.Minute)))
			switch scenario {
			case "begin-failure":
				b.failSave = true
			case "begin-ambiguous":
				b.ambiguous = true
			case "send-error":
				f.err = errors.New("lost acknowledgment")
			case "finish-failure":
				f.afterSend = func() { b.failSave = true }
			case "finish-ambiguous":
				f.afterSend = func() { b.ambiguous = true }
			}
			_ = a.Tick(ctx)
			count := len(f.calls)
			if (scenario == "begin-failure" || scenario == "begin-ambiguous") && count != 0 {
				t.Fatal("sent after failed begin")
			}
			b.failSave = false
			f.afterSend = nil
			restarted, err := NewExecuting(identity, b, a.opts, f)
			if err != nil {
				t.Fatal(err)
			}
			if err = restarted.Tick(ctx); err != nil {
				t.Fatal(err)
			}
			c, err := restarted.GetCommand(ctx, "one")
			if err != nil {
				t.Fatal(err)
			}
			if scenario == "begin-failure" {
				if len(f.calls) != 1 {
					t.Fatal("unsent queued command not resumed")
				}
				return
			}
			if len(f.calls) != count {
				t.Fatal("replayed ambiguous attempt")
			}
			if scenario != "finish-ambiguous" && c.State != device.CommandUnknown {
				t.Fatal(c.State)
			}
		})
	}
}
func TestOfflineExpiryAndLateEvidence(t *testing.T) {
	a, _, f, now := executable(t)
	f.ready = false
	a.EnqueueCommand(ctx, command("one", now.Add(time.Minute)))
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	c, _ := a.GetCommand(ctx, "one")
	if c.State != device.CommandQueued || len(f.calls) != 0 {
		t.Fatal("offline attempt")
	}
	f.ready = true
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	c, _ = a.GetCommand(ctx, "one")
	*now = now.Add(2 * time.Minute)
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	expired, _ := a.GetCommand(ctx, "one")
	if expired.State != device.CommandUnknown {
		t.Fatal(expired.State)
	}
	if err := a.HandleResponse(ctx, device.DeviceResponse{Identity: identity, Message: response(c.MessageID)}); err != nil {
		t.Fatal(err)
	}
	resolved, _ := a.GetCommand(ctx, "one")
	if resolved.State != device.CommandSucceeded {
		t.Fatal(resolved.State)
	}
}
func TestOperateAdmittedInCanary(t *testing.T) {
	a, _, _, now := executable(t)
	r := command("op", now.Add(time.Hour))
	r.Request = &usp.Request{ReqType: &usp.Request_Operate{Operate: &usp.Operate{Command: "Device.Reboot()", CommandKey: "key"}}}
	if _, err := a.EnqueueCommand(ctx, r); err != nil {
		t.Fatal(err)
	}
}
func TestUSPFailureResult(t *testing.T) {
	a, _, _, now := executable(t)
	a.EnqueueCommand(ctx, command("one", now.Add(time.Minute)))
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	c, _ := a.GetCommand(ctx, "one")
	msg := &usp.Msg{Header: &usp.Header{MsgId: c.MessageID, MsgType: usp.Header_ERROR}, Body: &usp.Body{MsgBody: &usp.Body_Error{Error: &usp.Error{ErrCode: 7000, ErrMsg: "failed"}}}}
	if err := a.HandleResponse(ctx, device.DeviceResponse{Identity: identity, Message: msg}); err != nil {
		t.Fatal(err)
	}
	c, _ = a.GetCommand(ctx, "one")
	if c.State != device.CommandFailed {
		t.Fatal(c.State)
	}
}

func TestPartialSetFailureAndWrongOperation(t *testing.T) {
	a, _, _, now := executable(t)
	r := command("set", now.Add(time.Minute))
	r.Request = &usp.Request{ReqType: &usp.Request_Set{Set: &usp.Set{AllowPartial: true}}}
	if _, err := a.EnqueueCommand(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	c, _ := a.GetCommand(ctx, "set")
	if err := a.HandleResponse(ctx, device.DeviceResponse{Identity: identity, Message: response(c.MessageID)}); !errors.Is(err, ErrConflict) {
		t.Fatal("wrong operation accepted", err)
	}
	// Use protobuf JSON to describe the nested partial-error shape independently
	// of the reflection-based classifier.
	msg := new(usp.Msg)
	body := `{"header":{"msgId":"` + c.MessageID + `","msgType":"SET_RESP"},"body":{"response":{"setResp":{"updatedObjResults":[{"requestedPath":"Device.Test.","operStatus":{"operSuccess":{"updatedInstResults":[{"affectedPath":"Device.Test.","paramErrs":[{"param":"Value","errCode":7007,"errMsg":"invalid"}]}]}}}]}}}}`
	if err := protojson.Unmarshal([]byte(body), msg); err != nil {
		t.Fatal(err)
	}
	if err := a.HandleResponse(ctx, device.DeviceResponse{Identity: identity, Message: msg}); err != nil {
		t.Fatal(err)
	}
	c, _ = a.GetCommand(ctx, "set")
	if c.State != device.CommandFailed {
		t.Fatal("partial failure marked successful", c.State)
	}
}

func TestCancelledAndExpiredCommandsCannotPublish(t *testing.T) {
	a, _, f, now := executable(t)
	a.EnqueueCommand(ctx, command("cancel", now.Add(time.Minute)))
	if _, err := a.CancelCommand(ctx, device.CancelCommandRequest{ID: "cancel", ExpectedRevision: 1}); err != nil {
		t.Fatal(err)
	}
	a.EnqueueCommand(ctx, command("expire", now.Add(time.Second)))
	*now = now.Add(2 * time.Second)
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if len(f.calls) != 0 {
		t.Fatal("cancelled/expired publication")
	}
}

func TestOperateAdmissionChecksFinalWireSize(t *testing.T) {
	a, b, _, now := executable(t)
	a.opts.MaxBytes = 4 * protocol.MaxRecord
	op := &usp.Operate{Command: "Device.Reboot()", InputArgs: map[string]string{"Argument": strings.Repeat("x", protocol.MaxRecord-512)}}
	req := &usp.Request{ReqType: &usp.Request_Operate{Operate: op}}
	msg := &usp.Msg{
		Header: &usp.Header{MsgId: strings.Repeat("0", 32), MsgType: usp.Header_OPERATE},
		Body:   &usp.Body{MsgBody: &usp.Body_Request{Request: req}},
	}
	wire, err := protocol.Encode(identity.ControllerID, identity.AgentID, msg)
	if err != nil {
		t.Fatal(err)
	}
	op.InputArgs["Argument"] += strings.Repeat("x", protocol.MaxRecord-len(wire))
	if _, err := protocol.Encode(identity.ControllerID, identity.AgentID, msg); err != nil {
		t.Fatal("fixture must fit before correlation fields are added", err)
	}
	r := device.CommandRequest{ID: "operation", Deadline: now.Add(time.Minute), Request: req}
	if _, err := a.EnqueueCommand(ctx, r); !errors.Is(err, ErrInvalid) || b.saves != 0 {
		t.Fatal("admission accepted an oversized dispatch record", err)
	}
	if op.CommandKey != "" || op.SendResp {
		t.Fatal("admission changed the caller's request")
	}

	// An older snapshot-only actor could already have admitted this intent.
	shadow, err := New(identity, b, a.opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shadow.EnqueueCommand(ctx, r); err != nil {
		t.Fatal(err)
	}
	if _, err := a.EnqueueCommand(ctx, r); err != nil {
		t.Fatal("existing receipt could not be recovered", err)
	}
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	c, err := a.GetCommand(ctx, r.ID)
	if err != nil || c.State != device.CommandCancelled || c.MessageID != "" || c.AttemptSequence != 0 {
		t.Fatal("unencodable prior command crossed begin", c.State, err)
	}
}

func TestShadowOperateWithNonConcreteTargetDoesNotBlockQueue(t *testing.T) {
	a, b, sender, now := executable(t)
	shadow, err := New(identity, b, a.opts)
	if err != nil {
		t.Fatal(err)
	}
	r := command("old-operation", now.Add(time.Minute))
	r.Request = &usp.Request{ReqType: &usp.Request_Operate{Operate: &usp.Operate{Command: "Device.Test.*.Reset()"}}}
	if _, err := shadow.EnqueueCommand(ctx, r); err != nil {
		t.Fatal(err)
	}
	if _, err := a.EnqueueCommand(ctx, command("next", r.Deadline)); err != nil {
		t.Fatal(err)
	}
	if err := a.Tick(ctx); err != nil || len(sender.calls) != 0 {
		t.Fatal("invalid queued Operate reached transport or blocked the turn", err)
	}
	got, err := a.EnqueueCommand(ctx, r)
	if err != nil || got.State != device.CommandCancelled {
		t.Fatal("cancelled receipt could not be recovered", got, err)
	}
	c, err := a.GetCommand(ctx, r.ID)
	if err != nil || c.AttemptSequence != 0 || c.MessageID != "" {
		t.Fatal("invalid Operate recorded an attempt", err)
	}
	if err := a.Tick(ctx); err != nil || len(sender.calls) != 1 {
		t.Fatal("valid queued command did not progress", err)
	}
}

func TestInvalidRestoredExplicitCommandUnblocksQueue(t *testing.T) {
	for name, payload := range map[string][]byte{"malformed protobuf": {0xff}, "missing operation": {}} {
		t.Run(name, func(t *testing.T) {
			a, _, sender, now := executable(t)
			first := command("first", now.Add(time.Minute))
			accepted, err := a.EnqueueCommand(ctx, first)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.EnqueueCommand(ctx, command("next", first.Deadline)); err != nil {
				t.Fatal(err)
			}
			s, err := a.load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			stored := s.Commands[first.ID]
			stored.Payload = payload
			s.Commands[first.ID] = stored
			if err := a.save(ctx, s); err != nil {
				t.Fatal(err)
			}
			if err := a.Tick(ctx); err != nil || len(sender.calls) != 0 {
				t.Fatal("invalid command was not retired before dispatch", err)
			}
			recovered, err := a.EnqueueCommand(ctx, first)
			if err != nil || recovered.State != device.CommandCancelled || recovered.Revision != accepted.Revision+1 {
				t.Fatal("original receipt was not recoverable", recovered, err)
			}
			details, err := a.GetCommand(ctx, first.ID)
			if err != nil || details.State != device.CommandCancelled || details.Reason == "" {
				t.Fatal("cancelled command details unavailable", err)
			}
			if name == "malformed protobuf" {
				output, err := commandOutput(details)
				if err != nil || len(output.Request) != 0 || output.Reason != details.Reason {
					t.Fatal("wire response did not preserve cancellation metadata", output, err)
				}
			}

			s, err = a.load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if s.AttemptSequence != 0 || s.Commands[first.ID].MessageID != "" {
				t.Fatal("invalid command recorded an attempt")
			}
			if err := a.Tick(ctx); err != nil || len(sender.calls) != 1 {
				t.Fatal("valid queued command did not progress", err)
			}
		})
	}
}

func TestRestoredCommandCorrelationRejectsAmbiguousIdentity(t *testing.T) {
	a, b, _, now := executable(t)
	for _, id := range []device.RequestID{"first", "second"} {
		r := command(id, now.Add(time.Minute))
		r.Request = &usp.Request{ReqType: &usp.Request_Operate{Operate: &usp.Operate{Command: "Device.Reboot()"}}}
		if _, err := a.EnqueueCommand(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	s, err := a.load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range []device.RequestID{"first", "second"} {
		c := s.Commands[id]
		c.Receipt.State = device.CommandSucceeded
		c.MessageID = string(id)
		c.OperationKey = string(id)
		c.AttemptSequence = uint64(i + 1)
		c.AttemptedAt = *now
		s.Commands[id] = c
	}
	s.AttemptSequence = 2
	s.Queue = nil

	first := s.Commands["first"]
	second := s.Commands["second"]
	for _, field := range []string{"message ID", "operation key"} {
		t.Run(field, func(t *testing.T) {
			conflicting := second
			if field == "message ID" {
				conflicting.MessageID = first.MessageID
			} else {
				conflicting.OperationKey = first.OperationKey
			}
			s.Commands["second"] = conflicting
			if err := a.save(ctx, s); err != nil {
				t.Fatal(err)
			}
			saves := b.saves
			if _, err := a.GetCommand(ctx, "first"); err == nil || b.saves != saves {
				t.Fatal("ambiguous correlation snapshot was accepted", err)
			}
		})
	}
}

func TestLateOperateAcceptancePreservesAcknowledgedQueueRelease(t *testing.T) {
	a, b, sender, now := executable(t)
	r := command("operate", now.Add(time.Minute))
	r.Request = &usp.Request{ReqType: &usp.Request_Operate{Operate: &usp.Operate{Command: "Device.Reboot()"}}}
	if _, err := a.EnqueueCommand(ctx, r); err != nil {
		t.Fatal(err)
	}
	sender.err = errors.New("publication uncertain")
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	c, err := a.GetCommand(ctx, r.ID)
	if err != nil || c.State != device.CommandUnknown {
		t.Fatal(c.State, err)
	}
	if _, err := a.AcknowledgeUnknown(ctx, device.AcknowledgeUnknownRequest{ID: r.ID, RequestID: "review", ExpectedRevision: c.Revision, Reason: "reviewed"}); err != nil {
		t.Fatal(err)
	}
	if err := a.HandleResponse(ctx, device.DeviceResponse{Identity: identity, Message: operateResponse(c.MessageID, true)}); err != nil {
		t.Fatal(err)
	}
	sender.err = nil
	a, err = NewExecuting(identity, b, a.opts, sender)
	if err != nil {
		t.Fatal(err)
	}
	c, err = a.GetCommand(ctx, r.ID)
	if err != nil || c.State != device.CommandAwaitingCompletion || c.UnknownAcknowledgement == nil || c.Result == nil {
		t.Fatal("late acceptance or acknowledgement lost after restart", c.State, err)
	}
	if _, err := a.EnqueueCommand(ctx, command("next", r.Deadline)); err != nil {
		t.Fatal(err)
	}
	if err := a.Tick(ctx); err != nil || len(sender.calls) != 2 || sender.calls[1].Message.GetBody().GetRequest().GetGet() == nil {
		t.Fatal("late acceptance blocked the queue or replayed the operation", err)
	}
}

func TestRestoredCommandsCannotBothHoldDispatchSlot(t *testing.T) {
	a, b, sender, now := executable(t)
	for _, id := range []device.RequestID{"first", "second"} {
		if _, err := a.EnqueueCommand(ctx, command(id, now.Add(time.Minute))); err != nil {
			t.Fatal(err)
		}
	}
	s, err := a.load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range s.Queue {
		c := s.Commands[id]
		c.Receipt.State = device.CommandAwaitingResponse
		c.MessageID = string(id)
		c.AttemptSequence = uint64(i + 1)
		c.AttemptedAt = *now
		s.Commands[id] = c
	}
	s.AttemptSequence = 2
	s.Queue = nil
	if err := a.save(ctx, s); err != nil {
		t.Fatal(err)
	}
	saves := b.saves
	if err := a.Tick(ctx); err == nil || !strings.Contains(err.Error(), "multiple commands hold the dispatch slot") || b.saves != saves || len(sender.calls) != 0 {
		t.Fatal("snapshot with conflicting dispatch ownership was accepted", err)
	}
}

func TestMatchedResponseUpdatesContactOnlyOnFirstValidCommit(t *testing.T) {
	a, b, _, now := executable(t)
	if _, err := a.EnqueueCommand(ctx, command("read", now.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	c, err := a.GetCommand(ctx, "read")
	if err != nil {
		t.Fatal(err)
	}
	*now = now.Add(time.Second)
	received := *now
	r := device.DeviceResponse{Identity: identity, ReceivedAt: received, Message: response(c.MessageID)}
	b.failSave = true
	if err := a.HandleResponse(ctx, r); err == nil {
		t.Fatal("expected response save failure")
	}
	b.failSave = false
	twin, err := a.GetTwin(ctx)
	if err != nil || !twin.LastContact.IsZero() {
		t.Fatal("contact escaped failed response save", twin.LastContact, err)
	}
	if err := a.HandleResponse(ctx, r); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(time.Second)
	r.ReceivedAt = *now
	if err := a.HandleResponse(ctx, r); err != nil {
		t.Fatal(err)
	}
	twin, err = a.GetTwin(ctx)
	if err != nil || !twin.LastContact.Equal(received) || twin.ReportedRevision != 0 {
		t.Fatal("contact was lost, refreshed by retry, or treated as an observation", twin, err)
	}
}
