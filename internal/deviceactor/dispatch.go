package deviceactor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"time"

	"example.com/usp-controller/internal/device"
	"example.com/usp-controller/internal/pb/usp"
	"example.com/usp-controller/internal/protocol"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// NewExecuting is the explicit canary opt-in. New continues to disable dispatch.
// Transport must be local, bounded, and must not retry application publication.
func NewExecuting(id device.DeviceIdentity, b Backend, o Options, t device.DeviceTransport) (*Actor, error) {
	if t == nil {
		return nil, ErrInvalid
	}
	a, err := New(id, b, o)
	if err != nil {
		return nil, err
	}
	a.transport = t
	return a, nil
}
func commandView(c storedCommand) (device.DeviceCommand, error) {
	req := new(usp.Request)
	if err := proto.Unmarshal(c.Payload, req); err != nil {
		if c.Receipt.State != device.CommandCancelled {
			return device.DeviceCommand{}, err
		}
		// A cancelled command can retain undecodable bytes as historical evidence.
		req = nil
	}
	out := device.DeviceCommand{ObservationFreshUntil: c.ObservationFreshUntil, MutationOutcomeAt: c.MutationOutcomeAt, AttemptedAt: c.AttemptedAt, AttemptSequence: c.AttemptSequence, UnknownAcknowledgement: c.UnknownAcknowledgement, VerificationRevision: c.VerificationRevision, ObservationRevision: c.ObservationRevision, DesiredRevision: c.DesiredRevision, CommandReceipt: c.Receipt, Request: req, Deadline: c.Deadline, Reason: c.Reason, MessageID: c.MessageID, AttemptID: c.MessageID, OperationKey: c.OperationKey}
	if len(c.Result) > 0 {
		out.Result = new(usp.Msg)
		if err := proto.Unmarshal(c.Result, out.Result); err != nil {
			return device.DeviceCommand{}, err
		}
	}
	if len(c.Completion) > 0 {
		out.Completion = new(usp.Msg)
		if err := proto.Unmarshal(c.Completion, out.Completion); err != nil {
			return device.DeviceCommand{}, err
		}
	}
	return out, nil
}

// commandMessage prepares an owned request for publication.
func commandMessage(request *usp.Request, kind usp.Header_MsgType, messageID string) *usp.Msg {
	if op := request.GetOperate(); op != nil {
		op.CommandKey = messageID
		op.SendResp = true
	}
	return &usp.Msg{Header: &usp.Header{MsgId: messageID, MsgType: kind}, Body: &usp.Body{MsgBody: &usp.Body_Request{Request: request}}}
}

func (a *Actor) cancelUndispatchable(ctx context.Context, s *snapshot, c storedCommand, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := transition(&c, device.CommandCancelled, reason); err != nil {
		return err
	}
	s.Commands[c.Receipt.ID] = c
	a.compactQueue(s)
	return a.save(ctx, s)
}

// Acknowledged Operate history may await completion alongside a newer attempt.
func holdsDispatchSlot(c storedCommand) bool {
	switch c.Receipt.State {
	case device.CommandAttempting, device.CommandAwaitingResponse:
		return true
	case device.CommandAwaitingCompletion, device.CommandUnknown:
		return c.UnknownAcknowledgement == nil
	default:
		return false
	}
}

func transition(c *storedCommand, state device.CommandState, reason string) error {
	if c.Receipt.Revision == math.MaxUint64 {
		return ErrCapacity
	}
	c.Receipt.Revision++
	c.Receipt.State = state
	c.Reason = reason
	return nil
}

// Tick performs at most one command publication. Durable attempting is never replayed,
// including when a previous save or transport result was ambiguous.
func (a *Actor) Tick(ctx context.Context) (resultErr error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	s, err := a.load(ctx)
	if err != nil {
		return err
	}
	now := a.opts.Now()
	changed := false
	for id, c := range s.Commands {
		state := c.Receipt.State
		if state == device.CommandQueued && !a.currentGeneratedCommand(s, c, now) {
			if err = transition(&c, device.CommandCancelled, "desired revision, policy or observation no longer eligible"); err != nil {
				return err
			}
			s.Commands[id] = c
			changed = true
			continue
		}
		if state == device.CommandAttempting || ((state == device.CommandAwaitingResponse || state == device.CommandAwaitingCompletion) && !now.Before(c.Deadline)) {
			if err = transition(&c, device.CommandUnknown, "interrupted publish or response deadline; not replayed"); err != nil {
				return err
			}
			s.Commands[id] = c
			changed = true
		} else if state == device.CommandQueued && !now.Before(c.Deadline) {
			if err = transition(&c, device.CommandExpired, "deadline reached before publish"); err != nil {
				return err
			}
			s.Commands[id] = c
			changed = true
		}
	}
	a.compactQueue(s)
	if changed {
		if err = a.save(ctx, s); err != nil {
			return err
		}
	}
	handoffFailed, exportErr := a.exportBatch(ctx, s)
	if exportErr != nil {
		if !a.opts.DispatchWithEventBacklog || !handoffFailed || ctx.Err() != nil {
			return exportErr
		}
		// Failed event remains pending; any successful prefix removal was committed.
		// Preserve the export error even if command work succeeds or adds another failure.
		defer func() { resultErr = errors.Join(exportErr, resultErr) }()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.transport == nil || s.Execution.Paused {
		return nil
	}
	for _, c := range s.Commands {
		if holdsDispatchSlot(c) {
			return nil
		}
	}
	if ready, ok := a.transport.(interface{ Ready() bool }); ok && !ready.Ready() {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(s.Queue) == 0 {
		if err = a.scheduleReconciliation(ctx, s); err != nil {
			return err
		}
		if len(s.Queue) == 0 {
			return nil
		}
	}
	id := s.Queue[0]
	c := s.Commands[id]
	request := new(usp.Request)
	if err = proto.Unmarshal(c.Payload, request); err != nil {
		return a.cancelUndispatchable(ctx, s, c, "queued command payload cannot be decoded")
	}
	if op := request.GetOperate(); op != nil && !concreteOperation(op.Command) {
		return a.cancelUndispatchable(ctx, s, c, "Operate requires one concrete command path")
	}
	// Do not begin a new potentially asynchronous operation when even the hard
	// inbox/outbox limit has no room for its completion. No attempt is recorded.
	if request.GetOperate() != nil && a.opts.CompletionReserve.Notifications > 0 && (len(s.Inbox) >= a.opts.MaxReceipts || len(s.Outbox) >= a.opts.MaxCommands) {
		return ErrCapacity
	}
	kind, err := protocol.RequestType(request)
	if err != nil {
		return a.cancelUndispatchable(ctx, s, c, "queued command operation is unsupported")
	}
	if budget := a.opts.AttemptBudget; budget != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		release, ok := budget.TryAcquire()
		if !ok {
			return nil
		} // Leave intent queued; a later reminder can try again.
		defer release() // Includes begin/result commits, errors and panics.
	}
	if s.AttemptSequence == math.MaxUint64 {
		return ErrCapacity
	}
	random := make([]byte, 16)
	if _, err = rand.Read(random); err != nil {
		return err
	}
	messageID := hex.EncodeToString(random)
	msg := commandMessage(request, kind, messageID)
	// Validate encoding and size before committing the uncertainty boundary.
	if _, err = protocol.Encode(a.id.ControllerID, a.id.AgentID, msg); err != nil {
		// Earlier writers could queue commands that cannot be encoded.
		// Keep their receipt and unblock the FIFO without recording an attempt.
		return a.cancelUndispatchable(ctx, s, c, "command cannot be encoded for dispatch")
	}
	if rate := a.opts.AttemptRateBudget; rate != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !rate.TryTake() {
			return nil
		} // Leave intent queued without beginning.
	}
	// Cancellation gates the durable begin even when no host budget is configured.
	if err := ctx.Err(); err != nil {
		return err
	}
	// Check eligibility and deadline at the same instant recorded for begin.
	attemptedAt := a.opts.Now().UTC()
	if !a.currentGeneratedCommand(s, c, attemptedAt) {
		if err = transition(&c, device.CommandCancelled, "observation no longer eligible before attempt"); err != nil {
			return err
		}
		s.Commands[id] = c
		a.compactQueue(s)
		return a.save(ctx, s)
	}
	if !attemptedAt.Before(c.Deadline) {
		if err := transition(&c, device.CommandExpired, "deadline reached before beginning attempt"); err != nil {
			return err
		}
		s.Commands[id] = c
		a.compactQueue(s)
		return a.save(ctx, s)
	}
	c.MessageID = messageID
	if op := request.GetOperate(); op != nil {
		c.OperationKey = op.CommandKey
	}
	s.AttemptSequence++
	c.AttemptSequence = s.AttemptSequence
	c.AttemptedAt = attemptedAt
	if request.GetGet() != nil {
		until := attemptedAt.Add(a.opts.Freshness)
		c.ObservationFreshUntil = &until
	}
	if err = transition(&c, device.CommandAttempting, ""); err != nil {
		return err
	}
	if mutatesDevice(request) {
		cutoff := observationCutoff(s, attemptedAt)
		c.MutationBarrierAt = &cutoff
	}
	s.Commands[id] = c
	a.compactQueue(s)
	if err = a.saveOrdinary(ctx, s); err != nil {
		return err
	} // no send after an ambiguous begin commit
	// A confirmed begin is not rolled back. If cancellation won this boundary,
	// leave attempting for conservative unknown recovery without calling transport.
	if err := ctx.Err(); err != nil {
		return err
	}
	// The begin commit may consume the remaining lifetime. Never knowingly
	// enter transport after the accepted deadline, even if that transport does
	// not inspect its context before queueing. Keep the durable attempt for
	// conservative unknown recovery, just as for post-begin cancellation.
	handoffAt := a.opts.Now().UTC()
	if !handoffAt.Before(c.Deadline) {
		return context.DeadlineExceeded
	}
	// The derived barrier still reflects the pre-begin snapshot. The durable
	// mutation cutoff is on the command and is rebuilt on the next load.
	sendDeadline := c.Deadline
	if c.DesiredRevision != 0 {
		if !a.currentReconciliation(s, c, handoffAt) {
			return fmt.Errorf("%w: reconciliation observations expired before handoff", ErrConflict)
		}
		// All desired observations, including paths omitted from the Set,
		// contributed to eligibility. Bound transport by the earliest expiry.
		for path := range s.Desired {
			if until := s.Reported[path].FreshUntil; until.Before(sendDeadline) {
				sendDeadline = until
			}
		}
	}
	sendCtx, cancel := context.WithDeadline(ctx, sendDeadline)
	sendCtx, stop := context.WithTimeout(sendCtx, 5*time.Second)
	result, publishErr := a.transport.Publish(sendCtx, a.id, device.PublishAttempt{ID: c.MessageID, MessageID: c.MessageID, Message: msg, Deadline: c.Deadline})
	stop()
	cancel()
	state, reason := device.CommandAwaitingResponse, "local send completed; awaiting USP response"
	if result.BrokerAccepted {
		reason = "broker accepted; awaiting USP response"
	}
	if publishErr != nil {
		state = device.CommandUnknown
		reason = "publish outcome uncertain; not replayed"
	}
	if err = transition(&c, state, reason); err != nil {
		return err
	}
	s.Commands[id] = c
	// If this commit fails, durable attempting is recovered as unknown on next Tick.
	return a.save(ctx, s)
}

func matchResponse(c storedCommand, req *usp.Request, msg *usp.Msg) error {
	kind, err := protocol.RequestType(req)
	if err != nil {
		return err
	}
	if msg.GetHeader().GetMsgId() != c.MessageID ||
		(msg.GetHeader().GetMsgType() != kind+1 && msg.GetHeader().GetMsgType() != usp.Header_ERROR) {
		return ErrConflict
	}
	return nil
}

func validateStoredResponse(c storedCommand) error {
	if len(c.Result) == 0 {
		return nil
	}
	req, msg := new(usp.Request), new(usp.Msg)
	if c.MessageID == "" || proto.Unmarshal(c.Payload, req) != nil || proto.Unmarshal(c.Result, msg) != nil ||
		protocol.ValidateResponse(msg) != nil || matchResponse(c, req, msg) != nil {
		return fmt.Errorf("stored response does not match command attempt")
	}
	switch c.Receipt.State {
	case device.CommandAwaitingCompletion, device.CommandUnknown, device.CommandSucceeded, device.CommandFailed:
		return nil
	default:
		return fmt.Errorf("stored response on incompatible command state")
	}
}

func (a *Actor) HandleResponse(ctx context.Context, r device.DeviceResponse) error {
	if a.transport == nil {
		return ErrDisabled
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if r.Identity != a.id {
		return ErrInvalid
	}
	if err := protocol.ValidateResponse(r.Message); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	s, err := a.load(ctx)
	if err != nil {
		return err
	}
	for id, c := range s.Commands {
		if c.MessageID == "" || c.MessageID != r.Message.Header.MsgId {
			continue
		}
		req := new(usp.Request)
		if err = proto.Unmarshal(c.Payload, req); err != nil {
			return err
		}
		if err := matchResponse(c, req, r.Message); err != nil {
			return err
		}
		payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(r.Message)
		if err != nil {
			return err
		}
		if len(c.Result) > 0 {
			old := new(usp.Msg)
			if err = proto.Unmarshal(c.Result, old); err != nil {
				return err
			}
			if proto.Equal(old, r.Message) {
				return nil
			}
			return ErrConflict
		}
		maxBytes := a.opts.MaxBytes
		if !holdsDispatchSlot(c) {
			maxBytes -= a.opts.CompletionReserve.StateBytes
		}
		state := device.CommandSucceeded
		reason := "matching USP response received"
		if r.Message.Header.MsgType == usp.Header_ERROR || hasFailure(r.Message.ProtoReflect()) {
			state = device.CommandFailed
			reason = "USP response includes an operation or parameter failure"
		}
		if op := req.GetOperate(); op != nil && r.Message.Header.MsgType != usp.Header_ERROR {
			results := r.Message.GetBody().GetResponse().GetOperateResp().GetOperationResults()
			if len(results) != 1 || results[0].GetExecutedCommand() != op.Command || results[0].GetOperationResp() == nil {
				return ErrConflict
			}
			if _, async := results[0].OperationResp.(*usp.OperateResp_OperationResult_ReqObjPath); async {
				if results[0].GetReqObjPath() == "" {
					return ErrInvalid
				}
				state, reason = device.CommandAwaitingCompletion, "operation accepted; awaiting OperationComplete"
			}
		}
		if len(c.Completion) > 0 {
			// Completion is stronger evidence. Retain the late response without regression.
			if err := transition(&c, c.Receipt.State, c.Reason); err != nil {
				return err
			}
			c.Result = payload
			s.Commands[id] = c
			return a.saveResponseEvidence(ctx, s, c, req, r, maxBytes)
		}
		switch c.Receipt.State {
		case device.CommandAttempting, device.CommandAwaitingResponse, device.CommandUnknown:
		default:
			return ErrConflict
		}

		if err = transition(&c, state, reason); err != nil {
			return err
		}
		c.Result = payload
		a.markMutationOutcome(s, &c, req)
		s.Commands[id] = c
		return a.saveResponseEvidence(ctx, s, c, req, r, maxBytes)
	}
	return ErrNotFound
}

// Preserve partial errors nested in Set/Add/Delete/Get results. Failure variants
// are failures even if a peer incorrectly leaves their numeric code at zero.
func hasFailure(m protoreflect.Message) bool {
	failed := false
	m.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if (f.Name() == "err_code" && v.Uint() != 0) || f.Name() == "oper_failure" || f.Name() == "cmd_failure" {
			failed = true
			return false
		}
		if f.IsMap() {
			if f.MapValue().Kind() == protoreflect.MessageKind {
				v.Map().Range(func(_ protoreflect.MapKey, x protoreflect.Value) bool {
					failed = hasFailure(x.Message())
					return !failed
				})
			}
		} else if f.IsList() {
			if f.Kind() == protoreflect.MessageKind {
				for i := 0; i < v.List().Len(); i++ {
					if hasFailure(v.List().Get(i).Message()) {
						failed = true
						break
					}
				}
			}
		} else if f.Kind() == protoreflect.MessageKind {
			failed = hasFailure(v.Message())
		}
		return !failed
	})
	return failed
}
