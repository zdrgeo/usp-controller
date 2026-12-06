package deviceactor

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"example.com/usp-controller/internal/device"
)

func TestSnapshotAdministration(t *testing.T) {
	var mu sync.Mutex
	var state, legacy []byte
	version, writes, legacyReads := 0, 0, 0
	raceWrite, ambiguous := false, false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("dapr-api-token") != "secret" {
			t.Error("missing API token")
			w.WriteHeader(401)
			return
		}
		if strings.Contains(r.URL.Path, "/reminders") {
			if r.Method == http.MethodGet {
				fmt.Fprint(w, `{"reminders":[]}`)
			} else {
				w.WriteHeader(http.StatusNoContent)
			}
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v1.0/actors/") {
			legacyReads++
			if len(legacy) == 0 {
				w.WriteHeader(204)
			} else {
				w.Write(legacy)
			}
			return
		}
		if r.Method == "GET" {
			if state == nil {
				w.WriteHeader(204)
				return
			}
			w.Header().Set("ETag", fmt.Sprint(version))
			w.Write(state)
			return
		}
		var ops []struct {
			Value   json.RawMessage
			ETag    string
			Options map[string]string
		}
		if e := json.NewDecoder(r.Body).Decode(&ops); e != nil || len(ops) != 1 {
			t.Error("invalid save")
			w.WriteHeader(400)
			return
		}
		if ops[0].Options["concurrency"] != "first-write" {
			t.Error("unconditional admin save")
		}
		writes++
		if raceWrite {
			version++
			raceWrite = false
		}
		if state != nil && ops[0].ETag != fmt.Sprint(version) {
			w.WriteHeader(409)
			return
		}
		// Match pinned Redis: an absent key accepts even an existing ETag. The
		// application preflight must reject already-missing keys before posting.
		state = append([]byte(nil), ops[0].Value...)
		version++
		if ambiguous {
			w.WriteHeader(500)
			return
		}
		w.WriteHeader(204)
	}))
	defer server.Close()
	fresh := func() *FencedDaprBackend {
		b, e := NewFencedDaprBackend(server.URL, server.Client(), "secret", identity, time.Second, 1<<20, "state")
		if e != nil {
			t.Fatal(e)
		}
		return b
	}
	b := fresh()
	if _, e := b.Load(ctx); !errors.Is(e, ErrNotFound) {
		t.Fatal("missing snapshot", e)
	}
	mu.Lock()
	reads := legacyReads
	mu.Unlock()
	if reads != 0 {
		t.Fatal("runtime attempted legacy fallback")
	}
	if e := b.InitializeSnapshot(ctx, true); !errors.Is(e, ErrNotFound) {
		t.Fatal("missing legacy accepted", e)
	}
	if e := b.InitializeSnapshot(ctx, false); e != nil {
		t.Fatal(e)
	}
	backup, initial, e := b.ExportSnapshot(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if e := fresh().InitializeSnapshot(ctx, false); !errors.Is(e, ErrConflict) {
		t.Fatal("initializer overwrote state", e)
	}
	stale := fresh()
	if _, e := stale.Load(ctx); e != nil {
		t.Fatal(e)
	}
	if e := b.RestoreSnapshot(ctx, backup, initial); e != nil {
		t.Fatal(e)
	}
	_, current, e := b.ExportSnapshot(ctx)
	if e != nil || current == initial {
		t.Fatal("restore reused storage version", e)
	}
	if e := stale.Save(ctx, backup.Snapshot); !errors.Is(e, ErrConflict) {
		t.Fatal("pre-restore writer accepted", e)
	}
	if e := b.RestoreSnapshot(ctx, backup, initial); !errors.Is(e, ErrConflict) {
		t.Fatal("stale restore accepted", e)
	}
	mu.Lock()
	raceWrite = true
	mu.Unlock()
	if e := b.RestoreSnapshot(ctx, backup, current); !errors.Is(e, ErrConflict) {
		t.Fatal("write racing restore was overwritten", e)
	}
	_, current, e = b.ExportSnapshot(ctx)
	if e != nil {
		t.Fatal(e)
	}
	mu.Lock()
	before := writes
	mu.Unlock()
	for _, invalid := range []SnapshotBackup{{}, {Format: 2, Snapshot: backup.Snapshot}, {Format: 1, Snapshot: json.RawMessage(`null`)}, {Format: 1, Snapshot: json.RawMessage(`{"Schema":999}`)}} {
		if e := b.RestoreSnapshot(ctx, invalid, current); e == nil {
			t.Fatal("invalid backup accepted")
		}
	}
	if e := b.RestoreSnapshot(ctx, backup, ""); e == nil {
		t.Fatal("missing restore precondition accepted")
	}
	mu.Lock()
	after := writes
	mu.Unlock()
	if after != before {
		t.Fatal("invalid restore wrote state")
	}
	mu.Lock()
	ambiguous = true
	mu.Unlock()
	if e := b.RestoreSnapshot(ctx, backup, current); e == nil {
		t.Fatal("ambiguous restore acknowledged")
	}
	mu.Lock()
	ambiguous = false
	mu.Unlock()
	if e := b.Save(ctx, backup.Snapshot); e == nil {
		t.Fatal("ambiguous version reused")
	}
	got, _, e := b.ExportSnapshot(ctx)
	if e != nil || !sameStateJSON(got.Snapshot, backup.Snapshot) {
		t.Fatal("ambiguous restore not recoverable", e)
	}
	actor, e := New(identity, b, DefaultOptions())
	if e != nil {
		t.Fatal(e)
	}
	request := command("restore-queue", time.Now().Add(time.Hour))
	if _, e = actor.EnqueueCommand(ctx, request); e != nil {
		t.Fatal(e)
	}
	queuedBackup, current, e := b.ExportSnapshot(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if e = b.RestoreSnapshot(ctx, queuedBackup, current); e != nil {
		t.Fatal("restore rejected identical live queued intent", e)
	}
	if _, e = actor.CancelCommand(ctx, device.CancelCommandRequest{ID: request.ID, ExpectedRevision: 1}); e != nil {
		t.Fatal(e)
	}
	_, current, e = b.ExportSnapshot(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if e = b.RestoreSnapshot(ctx, queuedBackup, current); !errors.Is(e, ErrConflict) {
		t.Fatal("restore resurrected cancelled queued intent", e)
	}
	retained, e := actor.GetCommand(ctx, request.ID)
	if e != nil || retained.State != device.CommandCancelled {
		t.Fatal("rejected restore changed command state", e)
	}
	sender := &fakeSender{ready: true}
	executing, e := NewExecuting(identity, b, DefaultOptions(), sender)
	if e != nil {
		t.Fatal(e)
	}
	second := command("unresolved", time.Now().Add(time.Hour))
	if _, e = executing.EnqueueCommand(ctx, second); e != nil {
		t.Fatal(e)
	}
	if e = executing.Tick(ctx); e != nil || len(sender.calls) != 1 {
		t.Fatal("fixture did not dispatch an unresolved command", e)
	}
	unresolved, current, e := b.ExportSnapshot(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if e = b.RestoreSnapshot(ctx, backup, current); !errors.Is(e, ErrConflict) {
		t.Fatal("restore erased unresolved dispatch barrier", e)
	}
	if e = b.RestoreSnapshot(ctx, unresolved, current); e != nil {
		t.Fatal("restore rejected the identical unresolved attempt", e)
	}
	attempted, e := executing.GetCommand(ctx, second.ID)
	if e != nil {
		t.Fatal(e)
	}
	if e = executing.HandleResponse(ctx, device.DeviceResponse{Identity: identity, Message: response(attempted.MessageID)}); e != nil {
		t.Fatal(e)
	}
	settledBackup, current, e := b.ExportSnapshot(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if e = b.RestoreSnapshot(ctx, backup, current); !errors.Is(e, ErrConflict) ||
		!strings.Contains(e.Error(), "roll back the command attempt sequence") {
		t.Fatal("restore lost the settled attempt ordering boundary", e)
	}
	var altered snapshot
	if e := json.Unmarshal(settledBackup.Snapshot, &altered); e != nil {
		t.Fatal(e)
	}
	prior := altered.Receipts[second.ID]
	prior.Fingerprint = strings.Repeat("0", 64)
	altered.Receipts[second.ID] = prior
	conflicting, e := json.Marshal(altered)
	if e != nil {
		t.Fatal(e)
	}
	if e := b.RestoreSnapshot(ctx, SnapshotBackup{Format: 1, Snapshot: conflicting}, current); !errors.Is(e, ErrConflict) ||
		!strings.Contains(e.Error(), "replace retained command attempt evidence") {
		t.Fatal("restore replaced the receipt of a retained attempt", e)
	}
	_, current, e = b.ExportSnapshot(ctx)
	if e != nil {
		t.Fatal(e)
	}
	mu.Lock()
	state = nil
	legacy = backup.Snapshot
	before = writes
	mu.Unlock()
	if e := b.Save(ctx, backup.Snapshot); e == nil {
		t.Fatal("deleted state recreated")
	}
	if _, e := fresh().Load(ctx); !errors.Is(e, ErrNotFound) {
		t.Fatal("legacy fallback after deletion", e)
	}
	if e := b.RestoreSnapshot(ctx, backup, current); !errors.Is(e, ErrNotFound) {
		t.Fatal("restore recreated deleted state", e)
	}
	mu.Lock()
	after = writes
	mu.Unlock()
	if after != before {
		t.Fatal("missing-state check submitted a write")
	}
}

func TestRestoreDispatchPreservesGeneratedWriteDecision(t *testing.T) {
	a, b, _, now := managedActor(t)
	observe(t, a, "observed", *now, "old")
	earlier := append([]byte(nil), b.state...)
	if _, err := a.SetDesired(ctx, desired("desired", 0)); err != nil {
		t.Fatal(err)
	}
	stale := append([]byte(nil), b.state...)
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	cmd, err := a.GetCommand(ctx, "reconcile-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.HandleResponse(ctx, device.DeviceResponse{Identity: identity, Message: setResponse(cmd.MessageID)}); err != nil {
		t.Fatal(err)
	}
	settled, err := a.GetCommand(ctx, cmd.ID)
	if err != nil || settled.State != device.CommandSucceeded {
		t.Fatal("fixture generated command did not settle", settled.State, err)
	}
	for _, backup := range [][]byte{earlier, stale} {
		if err := validateRestoreDispatch(backup, b.state); !errors.Is(err, ErrConflict) ||
			!strings.Contains(err.Error(), "forget a generated write") {
			t.Fatal("restore allowed a desired revision to generate another write", err)
		}
	}
	if err := validateRestoreDispatch(b.state, b.state); err != nil {
		t.Fatal("restore rejected retained generated write evidence", err)
	}
}

func TestRestoreDispatchPreservesObservationInvalidation(t *testing.T) {
	a, b, _, now := managedActor(t)
	observe(t, a, "observed", *now, "target")
	before := append([]byte(nil), b.state...)
	*now = now.Add(time.Second)
	if _, err := a.HandleNotify(ctx, topologyNotification("onboard", "on_board_request", "", *now)); err != nil {
		t.Fatal(err)
	}
	if err := validateRestoreDispatch(before, b.state); !errors.Is(err, ErrConflict) ||
		!strings.Contains(err.Error(), "roll back observation invalidation") {
		t.Fatal("restore allowed pre-onboarding observations to look fresh", err)
	}
	if err := validateRestoreDispatch(b.state, b.state); err != nil {
		t.Fatal("restore rejected its current observation boundary", err)
	}
}

func TestRestoreDispatchPreservesSettledAttempt(t *testing.T) {
	a, b, _, now := executable(t)
	if _, err := a.EnqueueCommand(ctx, command("read", now.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	beforeAttempt := append([]byte(nil), b.state...)
	if err := a.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	beforeResponse := append([]byte(nil), b.state...)
	if err := validateRestoreDispatch(beforeResponse, beforeAttempt); !errors.Is(err, ErrConflict) ||
		!strings.Contains(err.Error(), "introduce an unrecognized command attempt") {
		t.Fatal("restore allowed an attempt absent from live state", err)
	}
	c, err := a.GetCommand(ctx, "read")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.HandleResponse(ctx, device.DeviceResponse{Identity: identity, Message: response(c.MessageID)}); err != nil {
		t.Fatal(err)
	}
	if err := validateRestoreDispatch(beforeResponse, b.state); !errors.Is(err, ErrConflict) ||
		!strings.Contains(err.Error(), "replace retained command attempt evidence") {
		t.Fatal("restore allowed a settled attempt to become unresolved", err)
	}
	if err := validateRestoreDispatch(b.state, b.state); err != nil {
		t.Fatal("restore rejected its settled attempt evidence", err)
	}
}

func TestRestoreDispatchPreservesQueueOrder(t *testing.T) {
	a, b, _, now := executable(t)
	for _, id := range []device.RequestID{"first", "second"} {
		if _, err := a.EnqueueCommand(ctx, command(id, now.Add(time.Hour))); err != nil {
			t.Fatal(err)
		}
	}
	s, err := a.load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s.Queue[0], s.Queue[1] = s.Queue[1], s.Queue[0]
	reordered, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateRestoreDispatch(reordered, b.state); !errors.Is(err, ErrConflict) ||
		!strings.Contains(err.Error(), "reorder live queued commands") {
		t.Fatal("restore allowed queued commands to change order", err)
	}
}

func TestRestoreDispatchPreservesExecutionPause(t *testing.T) {
	a, b, _, now := executable(t)
	if _, err := a.EnqueueCommand(ctx, command("read", now.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	beforePause := append([]byte(nil), b.state...)
	if _, err := a.SetExecution(ctx, device.SetExecutionRequest{RequestID: "pause", Paused: true, Reason: "maintenance"}); err != nil {
		t.Fatal(err)
	}
	if err := validateRestoreDispatch(beforePause, b.state); !errors.Is(err, ErrConflict) ||
		!strings.Contains(err.Error(), "replace the live execution control decision") {
		t.Fatal("restore allowed a backup to reopen paused execution", err)
	}
	if err := validateRestoreDispatch(b.state, b.state); err != nil {
		t.Fatal("restore rejected its current pause decision", err)
	}
}
