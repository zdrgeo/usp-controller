// Package deviceactor implements Device state and opt-in single-host command execution.
package deviceactor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"example.com/usp-controller/internal/device"
	"example.com/usp-controller/internal/pb/usp"
	"example.com/usp-controller/internal/protocol"
	"google.golang.org/protobuf/proto"
)

var (
	ErrInvalid  = errors.New("deviceactor: invalid input")
	ErrConflict = errors.New("deviceactor: conflict")
	ErrCapacity = errors.New("deviceactor: capacity exhausted")
	ErrNotFound = errors.New("deviceactor: not found")
	ErrDisabled = errors.New("deviceactor: execution and protocol ingestion disabled")
)

// Backend is scoped to exactly one actor. Load returns nil for absent state.
// Save atomically replaces one bounded snapshot and returns only after commit.
// A failed Save may have committed. Dapr must serialize turns across hosts;
// the Actor mutex serializes only callers of this local instance.
type Backend interface {
	Load(context.Context) ([]byte, error)
	Save(context.Context, []byte) error
	EnsureReminder(context.Context) error
}

type Options struct {
	EventExportsPerTurn                               int
	DispatchWithEventBacklog                          bool
	AttemptRateBudget                                 *device.AttemptRateBudget
	AttemptBudget                                     *device.AttemptBudget
	CompletionReserve                                 CompletionReserve
	Policy                                            *device.TwinPolicy
	MaxBytes, MaxReceipts, MaxCommands, MaxParameters int
	Freshness                                         time.Duration
	Now                                               func() time.Time
}

func DefaultOptions() Options {
	return Options{EventExportsPerTurn: 1, MaxBytes: 1 << 20, MaxReceipts: 1024, MaxCommands: 64, MaxParameters: 1024, Freshness: 5 * time.Minute, Now: time.Now}
}

type Actor struct {
	mu        sync.Mutex
	id        device.DeviceIdentity
	backend   Backend
	opts      Options
	transport device.DeviceTransport
	publisher device.DeviceEventPublisher
}

func New(id device.DeviceIdentity, backend Backend, opts Options) (*Actor, error) {
	if opts.EventExportsPerTurn == 0 {
		opts.EventExportsPerTurn = 1
	}
	if opts.EventExportsPerTurn < 1 || opts.EventExportsPerTurn > MaxEventExportsPerTurn {
		return nil, ErrInvalid
	}
	if id.Tenant == "" || id.ControllerID == "" || id.AgentID == "" || backend == nil || opts.Now == nil || opts.MaxBytes <= 0 || opts.MaxReceipts <= 0 || opts.MaxCommands <= 0 || opts.MaxParameters <= 0 || opts.Freshness <= 0 {
		return nil, ErrInvalid
	}
	if opts.AttemptRateBudget != nil && !opts.AttemptRateBudget.Valid() {
		return nil, ErrInvalid
	}
	if opts.AttemptBudget != nil && (opts.AttemptBudget.Limit() < 1 || opts.AttemptBudget.Limit() > device.MaxAttemptConcurrency) {
		return nil, ErrInvalid
	}
	if err := opts.CompletionReserve.Validate(opts.MaxBytes, opts.MaxCommands, opts.MaxReceipts); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if opts.Policy != nil {
		if err := opts.Policy.Validate(); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
		}
		copyPolicy := *opts.Policy
		copyPolicy.Paths = map[string]device.ManagedPath{}
		for path, rule := range opts.Policy.Paths {
			copyPolicy.Paths[path] = rule
		}
		opts.Policy = &copyPolicy
	}
	return &Actor{id: id, backend: backend, opts: opts}, nil
}

type receipt struct {
	Kind, Fingerprint string
	Revision          uint64
}
type storedCommand struct {
	ObservationFreshUntil  *time.Time `json:",omitempty"`
	MutationBarrierAt      *time.Time `json:",omitempty"`
	MutationOutcomeAt      time.Time
	AttemptedAt            time.Time
	AttemptSequence        uint64
	UnknownAcknowledgement *device.UnknownAcknowledgement `json:",omitempty"`
	VerificationRevision   uint64
	ObservationRevision    uint64
	DesiredRevision        uint64
	Receipt                device.CommandReceipt
	Payload                []byte // deterministic protobuf, never encoding/json of a protobuf oneof
	Deadline               time.Time
	Reason                 string
	MessageID              string
	Result                 []byte
	OperationKey           string
	Completion             []byte
}
type snapshot struct {
	TopologyBarrier                   *topologyBarrier `json:",omitempty"`
	mutationBarrier                   time.Time        // derived mutation-only cutoff, not serialized
	observationBarrier                time.Time        // derived from retained mutation attempts; not serialized
	AttemptSequence                   uint64
	Execution                         *device.ExecutionState
	Schema                            int
	Identity                          device.DeviceIdentity
	DesiredRevision, ReportedRevision uint64
	Desired                           map[string]device.ParameterValue
	Reported                          map[string]device.Observation
	LastContact                       time.Time
	Receipts                          map[device.RequestID]receipt
	Commands                          map[device.RequestID]storedCommand
	Queue                             []device.RequestID
	Inbox                             map[string]string
	Outbox                            []storedEvent
	EventSequence                     uint64
}

func (a *Actor) load(ctx context.Context) (*snapshot, error) {
	b, err := a.backend.Load(ctx)
	if err != nil {
		return nil, err
	}
	s := &snapshot{Schema: 12, Execution: &device.ExecutionState{}, Identity: a.id, Desired: map[string]device.ParameterValue{}, Reported: map[string]device.Observation{}, Receipts: map[device.RequestID]receipt{}, Commands: map[device.RequestID]storedCommand{}}
	s.Inbox = map[string]string{}
	if len(b) == 0 {
		return s, nil
	}
	if len(b) > a.opts.MaxBytes {
		return nil, ErrCapacity
	}
	s = new(snapshot)
	if err = json.Unmarshal(b, s); err != nil {
		return nil, fmt.Errorf("decode actor state: %w", err)
	}
	if (s.Schema >= 2 && s.Inbox == nil) || (s.Schema != 1 && s.Schema != 2 && s.Schema != 3 && s.Schema != 4 && s.Schema != 5 && s.Schema != 6 && s.Schema != 7 && s.Schema != 8 && s.Schema != 9 && s.Schema != 10 && s.Schema != 11 && s.Schema != 12) || s.Identity != a.id || s.Desired == nil || s.Reported == nil || s.Receipts == nil || s.Commands == nil {
		return nil, fmt.Errorf("unsupported or inconsistent actor state")
	}
	if len(s.Receipts) > a.opts.MaxReceipts || len(s.Commands) > a.opts.MaxCommands || len(s.Desired) > a.opts.MaxParameters || len(s.Reported) > a.opts.MaxParameters {
		return nil, ErrCapacity
	}
	sourceSchema := s.Schema
	if err := validateObservationWindows(s, sourceSchema); err != nil {
		return nil, err
	}
	if err := validateExecution(s, sourceSchema); err != nil {
		return nil, err
	}
	if err := validateAttempts(s, sourceSchema); err != nil {
		return nil, err
	}
	if err := validateMutationOutcomes(s, sourceSchema); err != nil {
		return nil, err
	}
	if err := validateMutationBarriers(s, sourceSchema); err != nil {
		return nil, err
	}
	if err := validateTopology(s, sourceSchema); err != nil {
		return nil, err
	}
	s.Schema = 12 // upgrade on the next atomic save; older binaries must reject this state
	if s.Inbox == nil {
		s.Inbox = map[string]string{}
	}
	if err := a.validateEvents(s); err != nil {
		return nil, err
	}
	queued := map[device.RequestID]bool{}
	for _, id := range s.Queue {
		c, ok := s.Commands[id]
		if !ok || queued[id] || c.Receipt.State != device.CommandQueued {
			return nil, fmt.Errorf("inconsistent command queue")
		}
		queued[id] = true
	}
	acknowledged := map[device.RequestID]bool{}
	messageIDs := map[string]bool{}
	operationKeys := map[string]bool{}
	dispatchSlotHeld := false
	for id, c := range s.Commands {
		r, ok := s.Receipts[id]
		if !ok || r.Kind != "command" || c.Receipt.ID != id || c.Receipt.Revision == 0 || c.Deadline.IsZero() {
			return nil, fmt.Errorf("inconsistent command state")
		}
		if holdsDispatchSlot(c) {
			if dispatchSlotHeld {
				return nil, fmt.Errorf("multiple commands hold the dispatch slot")
			}
			dispatchSlotHeld = true
		}
		if c.MessageID != "" {
			if messageIDs[c.MessageID] {
				return nil, fmt.Errorf("duplicate command message ID")
			}
			messageIDs[c.MessageID] = true
		}
		if c.OperationKey != "" {
			if c.MessageID == "" || operationKeys[c.OperationKey] {
				return nil, fmt.Errorf("invalid command operation key")
			}
			operationKeys[c.OperationKey] = true
		}
		if ack := c.UnknownAcknowledgement; ack != nil {
			if sourceSchema < 4 || !validAcknowledgement(ack) || ack.Revision > c.Receipt.Revision || c.MessageID == "" || acknowledged[ack.RequestID] {
				return nil, fmt.Errorf("invalid unknown acknowledgement")
			}
			fp, err := fingerprint(device.AcknowledgeUnknownRequest{ID: id, RequestID: ack.RequestID, ExpectedRevision: ack.Revision - 1, Reason: ack.Reason})
			stored, ok := s.Receipts[ack.RequestID]
			if err != nil || !ok || stored.Kind != "unknown_ack" || stored.Revision != ack.Revision || stored.Fingerprint != fp {
				return nil, fmt.Errorf("inconsistent unknown acknowledgement receipt")
			}
			acknowledged[ack.RequestID] = true
			switch c.Receipt.State {
			case device.CommandUnknown, device.CommandAwaitingCompletion, device.CommandSucceeded, device.CommandFailed:
			default:
				return nil, fmt.Errorf("acknowledgement on unattempted command")
			}
		}
		if c.VerificationRevision != 0 {
			req := new(usp.Request)
			write, ok := s.Commands[device.RequestID(fmt.Sprintf("reconcile-%d", c.VerificationRevision))]
			if sourceSchema < 8 || c.DesiredRevision != 0 || c.ObservationRevision != 0 || c.VerificationRevision > s.DesiredRevision || string(id) != fmt.Sprintf("reconcile-verify-%d", c.VerificationRevision) || proto.Unmarshal(c.Payload, req) != nil || !validGeneratedGet(req) || !ok || write.DesiredRevision != c.VerificationRevision || write.Receipt.State != device.CommandSucceeded || write.AttemptSequence == 0 || c.AttemptSequence != 0 && c.AttemptSequence <= write.AttemptSequence {
				return nil, fmt.Errorf("invalid verification command provenance")
			}
		}
		if c.ObservationRevision != 0 {
			req := new(usp.Request)
			if sourceSchema < 7 || c.DesiredRevision != 0 || c.ObservationRevision > s.DesiredRevision || string(id) != fmt.Sprintf("reconcile-observe-%d", c.ObservationRevision) || proto.Unmarshal(c.Payload, req) != nil || !validGeneratedGet(req) {
				return nil, fmt.Errorf("invalid observation command provenance")
			}
		}
		if c.DesiredRevision != 0 {
			if c.DesiredRevision > s.DesiredRevision || string(id) != fmt.Sprintf("reconcile-%d", c.DesiredRevision) {
				return nil, fmt.Errorf("invalid reconciliation provenance")
			}
			req := new(usp.Request)
			if proto.Unmarshal(c.Payload, req) != nil || req.GetSet() == nil {
				return nil, fmt.Errorf("invalid reconciliation command")
			}
		}
		switch c.Receipt.State {
		case device.CommandQueued:
			if c.MessageID != "" || c.OperationKey != "" {
				return nil, fmt.Errorf("publish identity on queued command")
			}
			if !queued[id] {
				return nil, fmt.Errorf("queued command missing from index")
			}
		case device.CommandCancelled, device.CommandExpired:
			if c.MessageID != "" || c.OperationKey != "" {
				return nil, fmt.Errorf("publish identity on unattempted command")
			}
		case device.CommandAttempting, device.CommandAwaitingResponse, device.CommandAwaitingCompletion, device.CommandUnknown, device.CommandSucceeded, device.CommandFailed:
			if c.MessageID == "" {
				return nil, fmt.Errorf("missing publish identity")
			}
		default:
			return nil, fmt.Errorf("unsupported command state")
		}
	}
	for id, r := range s.Receipts {
		if id == "" || r.Revision == 0 || len(r.Fingerprint) != 64 {
			return nil, fmt.Errorf("inconsistent receipt")
		}
		switch r.Kind {
		case "desired", "reported", "execution_control":
		case "unknown_ack":
			if !acknowledged[id] {
				return nil, fmt.Errorf("orphan unknown acknowledgement receipt")
			}
		case "command":
			if _, ok := s.Commands[id]; !ok {
				return nil, fmt.Errorf("receipt missing command")
			}
		default:
			return nil, fmt.Errorf("unsupported receipt kind")
		}
	}
	if err := rebuildObservationBarrier(s); err != nil {
		return nil, err
	}
	return s, nil
}
func (a *Actor) save(ctx context.Context, s *snapshot) error {
	return a.saveWithBudget(ctx, s, a.opts.MaxBytes)
}
func (a *Actor) saveWithBudget(ctx context.Context, s *snapshot, maxBytes int) error {
	b, err := a.encodeSnapshot(s, maxBytes)
	if err != nil {
		return err
	}
	return a.backend.Save(ctx, b)
}
func (a *Actor) encodeSnapshot(s *snapshot, maxBytes int) ([]byte, error) {
	if err := validateObservationWindows(s, s.Schema); err != nil {
		return nil, err
	}
	if err := validateMutationBarriers(s, s.Schema); err != nil {
		return nil, err
	}
	if err := validateTopology(s, s.Schema); err != nil {
		return nil, err
	}
	if err := validateMutationOutcomes(s, s.Schema); err != nil {
		return nil, err
	}
	if err := validateAttempts(s, s.Schema); err != nil {
		return nil, err
	}
	if err := validateExecution(s, s.Schema); err != nil {
		return nil, err
	}
	if err := a.validateEvents(s); err != nil {
		return nil, err
	}
	if len(s.Receipts) > a.opts.MaxReceipts || len(s.Commands) > a.opts.MaxCommands || len(s.Desired) > a.opts.MaxParameters || len(s.Reported) > a.opts.MaxParameters {
		return nil, ErrCapacity
	}
	b, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	if len(b) > maxBytes {
		return nil, ErrCapacity
	}
	return b, nil
}
func fingerprint(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}
func check(s *snapshot, id device.RequestID, kind, fp string) (receipt, bool, error) {
	if id == "" {
		return receipt{}, false, ErrInvalid
	}
	r, ok := s.Receipts[id]
	if ok && (r.Kind != kind || r.Fingerprint != fp) {
		return receipt{}, false, ErrConflict
	}
	return r, ok, nil
}
func validPath(p string) bool {
	return strings.HasPrefix(p, "Device.") && len(p) > len("Device.") && strings.TrimSpace(p) == p
}

func (a *Actor) GetTwin(ctx context.Context) (device.DeviceTwin, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	s, err := a.load(ctx)
	if err != nil {
		return device.DeviceTwin{}, err
	}
	t := device.DeviceTwin{Execution: *s.Execution, Identity: a.id, DesiredRevision: s.DesiredRevision, ReportedRevision: s.ReportedRevision, Desired: s.Desired, Reported: s.Reported, LastContact: s.LastContact, Convergence: "converged"}
	now := a.opts.Now()
	t.Convergence = a.convergenceAt(s, now)
	for path, got := range t.Reported {
		got.FreshUntil = a.observationExpiry(s, path, now)
		t.Reported[path] = got // Historical values remain; this decoded view is never saved.
	}
	for id, c := range s.Commands {
		if c.Receipt.State == device.CommandUnknown {
			t.Unknown = append(t.Unknown, id)
			if blocksUnknown(c) {
				t.BlockingUnknown = append(t.BlockingUnknown, id)
			}
		}
		if c.Receipt.State == device.CommandQueued || c.Receipt.State == device.CommandAttempting || c.Receipt.State == device.CommandAwaitingResponse || c.Receipt.State == device.CommandAwaitingCompletion {
			t.Pending = append(t.Pending, id)
		}
	}
	sort.Slice(t.BlockingUnknown, func(i, j int) bool { return t.BlockingUnknown[i] < t.BlockingUnknown[j] })
	sort.Slice(t.Unknown, func(i, j int) bool { return t.Unknown[i] < t.Unknown[j] })
	sort.Slice(t.Pending, func(i, j int) bool { return t.Pending[i] < t.Pending[j] })
	if a.opts.Policy != nil {
		for p := range t.Desired {
			if _, ok := a.opts.Policy.Paths[p]; !ok {
				delete(t.Desired, p)
			}
		}
		for p := range t.Reported {
			if _, ok := a.opts.Policy.Paths[p]; !ok {
				delete(t.Reported, p)
			}
		}
	}
	return t, nil // all maps came from a fresh decode; no state is cached
}
func (a *Actor) SetDesired(ctx context.Context, r device.SetDesiredRequest) (device.DesiredReceipt, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	zero := device.DesiredReceipt{}
	if r.ID == "" || strings.HasPrefix(string(r.ID), "reconcile-") || len(r.Values)+len(r.Remove) == 0 {
		return zero, ErrInvalid
	}
	if r.ExpectedPolicyFingerprint != "" && !ValidTwinPolicyFingerprint(r.ExpectedPolicyFingerprint) {
		return zero, ErrInvalid
	}
	seen := map[string]bool{}
	remove := append([]string(nil), r.Remove...)
	sort.Strings(remove)
	for p := range r.Values {
		if !validPath(p) {
			return zero, ErrInvalid
		}
		seen[p] = true
	}
	for _, p := range remove {
		if !validPath(p) || seen[p] {
			return zero, ErrInvalid
		}
		seen[p] = true
	}
	r.Remove = remove
	fp, err := fingerprint(r)
	if err != nil {
		return zero, err
	}
	s, err := a.load(ctx)
	if err != nil {
		return zero, err
	}
	prior, ok, err := check(s, r.ID, "desired", fp)
	if err != nil {
		return zero, err
	}
	// Repair scheduling on identical retries too. Never reset an existing reminder.
	if ok {
		if err = a.backend.EnsureReminder(ctx); err != nil {
			return zero, err
		}
		return device.DesiredReceipt{ID: r.ID, Revision: prior.Revision}, nil
	}
	if err := a.requireTwinPolicy(r.ExpectedPolicyFingerprint); err != nil {
		return zero, err
	}
	// An immutable receipt recovers prior admission; current policy applies only
	// to new intent and must not make old retries reapply or lose that receipt.
	for p, v := range r.Values {
		if a.opts.Policy != nil && !a.opts.Policy.Allows(p, v, true) {
			return zero, ErrInvalid
		}
	}
	if r.ExpectedRevision != s.DesiredRevision {
		return zero, ErrConflict
	}
	if s.DesiredRevision == math.MaxUint64 {
		return zero, ErrCapacity
	}
	for p, v := range r.Values {
		s.Desired[p] = v
	}
	for _, p := range remove {
		delete(s.Desired, p)
	}
	s.DesiredRevision++
	s.Receipts[r.ID] = receipt{"desired", fp, s.DesiredRevision}
	if err = a.backend.EnsureReminder(ctx); err != nil {
		return zero, err
	}
	if err = a.saveOrdinary(ctx, s); err != nil {
		return zero, err
	}
	return device.DesiredReceipt{ID: r.ID, Revision: s.DesiredRevision}, nil
}

// ReportRequest is a trusted observation adapter input, not a public device API.
// ReceivedAt must be assigned by ingress, not copied from the device clock.
type ReportRequest struct {
	ID         device.RequestID
	Identity   device.DeviceIdentity
	ReceivedAt time.Time
	Values     map[string]device.ParameterValue
}

func (a *Actor) Report(ctx context.Context, r ReportRequest) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if r.ID == "" || strings.HasPrefix(string(r.ID), "reconcile-") || r.Identity != a.id || r.ReceivedAt.IsZero() || len(r.Values) == 0 {
		return 0, ErrInvalid
	}
	for p := range r.Values {
		if !validPath(p) {
			return 0, ErrInvalid
		}
	}
	r.ReceivedAt = r.ReceivedAt.UTC()
	fp, err := fingerprint(r)
	if err != nil {
		return 0, err
	}
	s, err := a.load(ctx)
	if err != nil {
		return 0, err
	}
	prior, ok, err := check(s, r.ID, "reported", fp)
	if err != nil {
		return 0, err
	}
	if ok {
		if err = a.backend.EnsureReminder(ctx); err != nil {
			return 0, err
		}
		return prior.Revision, nil
	}
	// Duplicates above retain their original receipt without refreshing data,
	// even after policy withdrawal or a controller clock rollback.
	if r.ReceivedAt.After(a.opts.Now()) {
		return 0, ErrInvalid
	}
	for p, v := range r.Values {
		if a.opts.Policy != nil && !a.opts.Policy.Allows(p, v, false) {
			return 0, ErrInvalid
		}
	}
	if s.ReportedRevision == math.MaxUint64 {
		return 0, ErrCapacity
	}
	for p, v := range r.Values {
		old, exists := s.Reported[p]
		if exists && !r.ReceivedAt.After(old.ReceivedAt) {
			continue
		}
		s.Reported[p] = device.Observation{Value: v, ReceivedAt: r.ReceivedAt, FreshUntil: r.ReceivedAt.Add(a.opts.Freshness), Source: "validated-ingress"}
	}
	if r.ReceivedAt.After(s.LastContact) {
		s.LastContact = r.ReceivedAt
	}
	s.ReportedRevision++
	s.Receipts[r.ID] = receipt{"reported", fp, s.ReportedRevision}
	if err = a.backend.EnsureReminder(ctx); err != nil {
		return 0, err
	}
	if err = a.saveOrdinary(ctx, s); err != nil {
		return 0, err
	}
	return s.ReportedRevision, nil
}
func (a *Actor) EnqueueCommand(ctx context.Context, r device.CommandRequest) (device.CommandReceipt, error) {
	return a.enqueueCommand(ctx, r, nil)
}

func (a *Actor) enqueueCommand(ctx context.Context, r device.CommandRequest, validateNew func() error) (device.CommandReceipt, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	zero := device.CommandReceipt{}
	if r.ID == "" || strings.HasPrefix(string(r.ID), "reconcile-") || r.Deadline.IsZero() {
		return zero, ErrInvalid
	}
	if r.ExpectedPolicyFingerprint != "" && !ValidTwinPolicyFingerprint(r.ExpectedPolicyFingerprint) {
		return zero, ErrInvalid
	}
	kind, err := protocol.RequestType(r.Request)
	if err != nil {
		return zero, fmt.Errorf("%w: %v", ErrInvalid, err)
	}

	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(r.Request)
	if err != nil {
		return zero, err
	}
	r.Deadline = r.Deadline.UTC()
	fp, err := fingerprint(struct {
		Payload                   []byte
		Deadline                  time.Time
		ExpectedPolicyFingerprint string `json:",omitempty"`
	}{payload, r.Deadline, r.ExpectedPolicyFingerprint})
	if err != nil {
		return zero, err
	}
	s, err := a.load(ctx)
	if err != nil {
		return zero, err
	}
	_, ok, err := check(s, r.ID, "command", fp)
	if err != nil {
		return zero, err
	}
	if ok {
		if err = a.backend.EnsureReminder(ctx); err != nil {
			return zero, err
		}
		return s.Commands[r.ID].Receipt, nil
	}
	if validateNew != nil {
		if err := validateNew(); err != nil {
			return zero, err
		}
	}
	if err := a.requireTwinPolicy(r.ExpectedPolicyFingerprint); err != nil {
		return zero, err
	}
	if !r.Deadline.After(a.opts.Now()) {
		return zero, ErrInvalid
	}
	if a.transport != nil {
		request := r.Request
		if op := request.GetOperate(); op != nil {
			if !concreteOperation(op.Command) {
				return zero, fmt.Errorf("%w: Operate requires one concrete command path", ErrInvalid)
			}
			request = proto.CloneOf(request)
		}
		msg := commandMessage(request, kind, strings.Repeat("0", 32))
		if _, err := protocol.Encode(a.id.ControllerID, a.id.AgentID, msg); err != nil {
			return zero, fmt.Errorf("%w: %v", ErrInvalid, err)
		}
	}
	result := device.CommandReceipt{ID: r.ID, Revision: 1, State: device.CommandQueued}
	s.Commands[r.ID] = storedCommand{Receipt: result, Payload: payload, Deadline: r.Deadline}
	s.Queue = append(s.Queue, r.ID)
	s.Receipts[r.ID] = receipt{"command", fp, 1}
	if err = a.backend.EnsureReminder(ctx); err != nil {
		return zero, err
	}
	if err = a.saveOrdinary(ctx, s); err != nil {
		return zero, err
	}
	return result, nil
}
func (a *Actor) GetCommand(ctx context.Context, id device.RequestID) (device.DeviceCommand, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	s, err := a.load(ctx)
	if err != nil {
		return device.DeviceCommand{}, err
	}
	c, ok := s.Commands[id]
	if !ok {
		return device.DeviceCommand{}, ErrNotFound
	}
	return commandView(c)
}
func (a *Actor) CancelCommand(ctx context.Context, r device.CancelCommandRequest) (device.DeviceCommand, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	s, err := a.load(ctx)
	if err != nil {
		return device.DeviceCommand{}, err
	}
	c, ok := s.Commands[r.ID]
	if !ok {
		return device.DeviceCommand{}, ErrNotFound
	}
	// A retry after an ambiguous cancellation commit returns the same result.
	if c.Receipt.State == device.CommandCancelled && r.ExpectedRevision < math.MaxUint64 && c.Receipt.Revision == r.ExpectedRevision+1 {
		return commandView(c)
	}
	if c.Receipt.State != device.CommandQueued || c.Receipt.Revision != r.ExpectedRevision {
		return device.DeviceCommand{}, ErrConflict
	}
	if c.Receipt.Revision == math.MaxUint64 {
		return device.DeviceCommand{}, ErrCapacity
	}
	c.Receipt.State = device.CommandCancelled
	c.Receipt.Revision++
	c.Reason = "cancelled before dispatch"
	s.Commands[r.ID] = c
	a.compactQueue(s)
	if err = a.save(ctx, s); err != nil {
		return device.DeviceCommand{}, err
	}
	return commandView(c)
}
func (a *Actor) compactQueue(s *snapshot) {
	out := s.Queue[:0]
	for _, id := range s.Queue {
		if s.Commands[id].Receipt.State == device.CommandQueued {
			out = append(out, id)
		}
	}
	s.Queue = out
}

// Activate repairs scheduling without publishing anything. Repeated activation is safe.
func (a *Actor) Activate(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, err := a.load(ctx); err != nil {
		return err
	}
	return a.backend.EnsureReminder(ctx)
}

var _ device.DeviceActor = (*Actor)(nil)
