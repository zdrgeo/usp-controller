package deviceactor

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"example.com/usp-controller/internal/device"
	"example.com/usp-controller/internal/pb/usp"
	"example.com/usp-controller/internal/protocol"
	"google.golang.org/protobuf/proto"
)

func (a *Actor) observedValue(path, value string) device.ParameterValue {
	v := device.ParameterValue{Value: value}
	if a.opts.Policy != nil {
		v.Type = a.opts.Policy.Paths[path].Type
	}
	return v
}
func (a *Actor) managedObservation(path, value string) bool {
	return a.opts.Policy == nil || a.opts.Policy.Allows(path, a.observedValue(path, value), false)
}

// Both maintenance and the final pre-attempt check use the same provenance gates.
func (a *Actor) currentGeneratedCommand(s *snapshot, c storedCommand, now time.Time) bool {
	return (c.DesiredRevision == 0 || a.currentReconciliation(s, c, now)) &&
		(c.ObservationRevision == 0 || a.currentObservation(s, c, now)) &&
		(c.VerificationRevision == 0 || a.currentVerification(s, c, now))
}

func (a *Actor) currentReconciliation(s *snapshot, c storedCommand, now time.Time) bool {
	if c.DesiredRevision != s.DesiredRevision {
		return false
	}
	// Rebuild the complete diff without the one-command-per-revision admission
	// guard. Observation changes may invalidate paths omitted from the old Set.
	expected, _ := a.reconciliationDiff(s, now)
	if expected == nil {
		return false
	}
	req := new(usp.Request)
	return proto.Unmarshal(c.Payload, req) == nil && proto.Equal(req, expected)
}

// planReconciliation requires a fresh observation for every managed desired path.
// A revision gets at most one generated command, even after failure, expiry or
// later drift. A new operator revision is required to authorize another attempt.
func (a *Actor) planReconciliation(s *snapshot, now time.Time) (*usp.Request, string) {
	if a.opts.Policy == nil || !a.opts.Policy.Reconcile {
		return nil, "disabled"
	}
	if s.Execution.Paused {
		return nil, "paused"
	}
	if s.DesiredRevision == 0 || len(s.Desired) == 0 {
		return nil, "idle"
	}
	recorded := false
	for _, c := range s.Commands {
		if blocksUnknown(c) {
			return nil, "blocked_unknown"
		}
		if c.DesiredRevision == s.DesiredRevision {
			recorded = true
		}
	}
	if recorded {
		return nil, "attempt_recorded"
	}
	return a.reconciliationDiff(s, now)
}

// Planning and both dispatch checks use one deterministic diff at one clock
// reading, including fresh observations for paths that need no update.
func (a *Actor) reconciliationDiff(s *snapshot, now time.Time) (*usp.Request, string) {
	if a.opts.Policy == nil || !a.opts.Policy.Reconcile {
		return nil, "disabled"
	}
	if s.DesiredRevision == 0 || len(s.Desired) == 0 {
		return nil, "idle"
	}
	paths := make([]string, 0, len(s.Desired))
	for path, want := range s.Desired {
		if !a.opts.Policy.Allows(path, want, true) {
			return nil, "policy_blocked"
		}
		got, ok := s.Reported[path]
		if !ok || !observationFresh(s, got, now) || !a.opts.Policy.Allows(path, got.Value, false) {
			return nil, "waiting_observation"
		}
		if got.Value != want {
			paths = append(paths, path)
		}
	}
	if len(paths) == 0 {
		return nil, "converged"
	}
	sort.Strings(paths)
	set := &usp.Set{AllowPartial: false}
	objects := map[string]*usp.Set_UpdateObject{}
	objectPaths := []string{}
	for _, path := range paths {
		dot := strings.LastIndex(path, ".")
		objectPath := path[:dot+1]
		object := objects[objectPath]
		if object == nil {
			object = &usp.Set_UpdateObject{ObjPath: objectPath}
			objects[objectPath] = object
			objectPaths = append(objectPaths, objectPath)
		}
		object.ParamSettings = append(object.ParamSettings, &usp.Set_UpdateParamSetting{Param: path[dot+1:], Value: s.Desired[path].Value, Required: true})
	}
	sort.Strings(objectPaths)
	for _, path := range objectPaths {
		set.UpdateObjs = append(set.UpdateObjs, objects[path])
	}
	return &usp.Request{ReqType: &usp.Request_Set{Set: set}}, "eligible"
}
func (a *Actor) scheduleReconciliation(ctx context.Context, s *snapshot) error {
	now := a.opts.Now().UTC()
	req, reason := a.planReconciliation(s, now)
	observation, verification := false, false
	if req == nil && reason == "waiting_observation" {
		req, _ = a.planObservation(s, now)
		observation = req != nil
	}
	if req == nil && reason == "attempt_recorded" {
		req, _ = a.planVerification(s, now)
		verification = req != nil
	}
	if req == nil {
		return nil
	}
	id := device.RequestID(fmt.Sprintf("reconcile-%d", s.DesiredRevision))
	if observation {
		id = device.RequestID(fmt.Sprintf("reconcile-observe-%d", s.DesiredRevision))
	}
	if verification {
		id = device.RequestID(fmt.Sprintf("reconcile-verify-%d", s.DesiredRevision))
	}
	if _, exists := s.Receipts[id]; exists {
		return ErrConflict
	}
	// Use a placeholder with the same wire size as the dispatch message ID.
	// Generated requests are Gets or Sets and need no Operate key substitution.
	kind, err := protocol.RequestType(req)
	if err != nil {
		return err
	}
	msg := &usp.Msg{
		Header: &usp.Header{MsgId: strings.Repeat("0", 32), MsgType: kind},
		Body:   &usp.Body{MsgBody: &usp.Body_Request{Request: req}},
	}
	if _, err := protocol.Encode(a.id.ControllerID, a.id.AgentID, msg); err != nil {
		return fmt.Errorf("encode generated command: %w", err)
	}
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(req)
	if err != nil {
		return err
	}
	deadline := a.opts.Now().Add(time.Duration(a.opts.Policy.CommandTimeoutSeconds) * time.Second).UTC()
	fp, err := fingerprint(struct {
		Payload  []byte
		Deadline time.Time
	}{payload, deadline})
	if err != nil {
		return err
	}
	c := storedCommand{DesiredRevision: s.DesiredRevision, Receipt: device.CommandReceipt{ID: id, Revision: 1, State: device.CommandQueued}, Payload: payload, Deadline: deadline}
	if observation {
		c.DesiredRevision = 0
		c.ObservationRevision = s.DesiredRevision
	}
	if verification {
		c.DesiredRevision = 0
		c.VerificationRevision = s.DesiredRevision
	}
	s.Commands[id] = c
	s.Receipts[id] = receipt{Kind: "command", Fingerprint: fp, Revision: 1}
	s.Queue = append(s.Queue, id)
	return a.saveOrdinary(ctx, s)
}

// Status contains no desired/reported values and performs no fleet fanout.
type Status struct {
	TwinPolicyFingerprint           string                      `json:"twin_policy_fingerprint,omitempty"`
	ObservationCoverage             *ObservationCoverage        `json:"observation_coverage,omitempty"`
	Capacity                        *CapacityStatus             `json:"capacity,omitempty"`
	ReservedCompletionBytes         int                         `json:"reserved_completion_bytes"`
	ReservedCompletionNotifications int                         `json:"reserved_completion_notifications"`
	ExecutionPaused                 bool                        `json:"execution_paused"`
	ExecutionRevision               uint64                      `json:"execution_revision"`
	Convergence                     string                      `json:"convergence"`
	SiteID                          string                      `json:"site_id"`
	DesiredRevision                 uint64                      `json:"desired_revision"`
	ReportedRevision                uint64                      `json:"reported_revision"`
	Reconciliation                  string                      `json:"reconciliation"`
	BlockingUnknown                 int                         `json:"blocking_unknown"`
	CommandStates                   map[device.CommandState]int `json:"command_states"`
	PendingEvents                   int                         `json:"pending_events"`
	NotificationReceipts            int                         `json:"notification_receipts"`
	MutationReceipts                int                         `json:"mutation_receipts"`
	StateBytes                      int                         `json:"state_bytes"`
	MaxStateBytes                   int                         `json:"max_state_bytes"`
	MaxCommands                     int                         `json:"max_commands"`
	MaxReceipts                     int                         `json:"max_receipts"`
	OldestEventAt                   *time.Time                  `json:"oldest_event_at,omitempty"`
	LastContact                     time.Time                   `json:"last_contact"`
}

func (a *Actor) GetStatus(ctx context.Context) (Status, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	s, err := a.load(ctx)
	if err != nil {
		return Status{}, err
	}
	now := a.opts.Now().UTC()
	policyFingerprint, err := a.twinPolicyFingerprint()
	if err != nil {
		return Status{}, err
	}
	_, reason := a.planReconciliation(s, now)
	if reason == "waiting_observation" {
		_, reason = a.planObservation(s, now)
	}
	if reason == "attempt_recorded" {
		_, reason = a.planVerification(s, now)
	}
	b, err := json.Marshal(s)
	if err != nil {
		return Status{}, err
	}
	out := Status{TwinPolicyFingerprint: policyFingerprint, ReservedCompletionBytes: a.opts.CompletionReserve.StateBytes, ReservedCompletionNotifications: a.opts.CompletionReserve.Notifications, ExecutionPaused: s.Execution.Paused, ExecutionRevision: s.Execution.Revision, Convergence: a.convergenceAt(s, now), ObservationCoverage: a.observationCoverage(s, now), DesiredRevision: s.DesiredRevision, ReportedRevision: s.ReportedRevision, Reconciliation: reason, CommandStates: map[device.CommandState]int{}, PendingEvents: len(s.Outbox), NotificationReceipts: len(s.Inbox), MutationReceipts: len(s.Receipts), StateBytes: len(b), MaxStateBytes: a.opts.MaxBytes, MaxCommands: a.opts.MaxCommands, MaxReceipts: a.opts.MaxReceipts, LastContact: s.LastContact}
	if a.opts.Policy != nil {
		out.SiteID = a.opts.Policy.SiteID
	}
	for _, c := range s.Commands {
		out.CommandStates[c.Receipt.State]++
		if blocksUnknown(c) {
			out.BlockingUnknown++
		}
	}
	if len(s.Outbox) > 0 {
		at := s.Outbox[0].ReceivedAt
		out.OldestEventAt = &at
	}
	capacity := out.RemainingCapacity()
	out.Capacity = &capacity
	return out, nil
}
