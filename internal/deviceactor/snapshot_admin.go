package deviceactor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"

	"example.com/usp-controller/internal/device"
)

// SnapshotBackup contains application data only. Storage ETags must never be
// restored from a backup: the live version must advance on every replacement.
type SnapshotBackup struct {
	Format   int             `json:"format"`
	Snapshot json.RawMessage `json:"snapshot"`
}

// ExportSnapshot returns a validated portable backup and the current live ETag.
// Treat all snapshot contents as sensitive device data.
func (b *FencedDaprBackend) ExportSnapshot(ctx context.Context) (SnapshotBackup, string, error) {
	data, err := b.Load(ctx)
	if err != nil {
		return SnapshotBackup{}, "", err
	}
	if _, err = b.validateSnapshot(ctx, data); err != nil {
		b.loaded = false
		return SnapshotBackup{}, "", err
	}
	return SnapshotBackup{Format: 1, Snapshot: data}, b.etag, nil
}

// InitializeSnapshot is an explicit, create-only administrative operation. It is
// never called by the runtime. legacy=true requires an existing legacy snapshot;
// false requires no legacy snapshot and creates a genuinely new device.
// Retire old binaries before migration. Never use initialization to repair a
// deleted authoritative key; recover from a verified inventory/backup offline.
func (b *FencedDaprBackend) InitializeSnapshot(ctx context.Context, legacy bool) error {
	b.loaded = false
	b.etag = ""
	_, _, status, err := b.read(ctx)
	if err != nil {
		return err
	}
	if status == http.StatusOK {
		return ErrConflict
	}
	if status != http.StatusNoContent {
		return fmt.Errorf("snapshot initialization: HTTP %d", status)
	}
	data, err := b.DaprBackend.Load(ctx)
	if err != nil {
		return err
	}
	if legacy && len(data) == 0 {
		return fmt.Errorf("%w: legacy snapshot missing", ErrNotFound)
	}
	if !legacy && len(data) != 0 {
		return fmt.Errorf("%w: legacy snapshot exists; explicit migration required", ErrConflict)
	}
	data, err = b.validateSnapshot(ctx, data)
	if err != nil {
		return err
	}
	return b.commit(ctx, data, "")
}

// RestoreSnapshot conditionally replaces application data without replacing the
// live storage version. An operator must supply a freshly inspected ETag, never
// one from a backup. No automatic retry: a timeout may have committed. Drain
// admission and senders before restore; this cannot revoke external side effects.
// Missing keys fail closed. Raw store restore/deletion remains unsupported.
func (b *FencedDaprBackend) RestoreSnapshot(ctx context.Context, backup SnapshotBackup, expectedETag string) error {
	b.loaded = false
	b.etag = ""
	if expectedETag == "" || backup.Format != 1 || len(backup.Snapshot) == 0 {
		return ErrInvalid
	}
	data, err := b.validateSnapshot(ctx, backup.Snapshot)
	if err != nil {
		return err
	}
	live, err := b.Load(ctx)
	if err != nil {
		return err
	}
	if b.etag != expectedETag {
		b.loaded = false
		b.etag = ""
		return ErrConflict
	}
	if err := validateRestoreDispatch(data, live); err != nil {
		b.loaded = false
		b.etag = ""
		return err
	}
	return b.commit(ctx, data, expectedETag)
}

// A storage version fences concurrent writers. Compare dispatch state with the
// protected live snapshot before replacing its application data.
func validateRestoreDispatch(backup, live []byte) error {
	var restored, current snapshot
	if err := json.Unmarshal(backup, &restored); err != nil {
		return err
	}
	if err := json.Unmarshal(live, &current); err != nil {
		return err
	}
	// Schema versions before execution control implicitly started unpaused.
	restoredExecution := device.ExecutionState{}
	if restored.Execution != nil {
		restoredExecution = *restored.Execution
	}
	currentExecution := device.ExecutionState{}
	if current.Execution != nil {
		currentExecution = *current.Execution
	}
	if !reflect.DeepEqual(restoredExecution, currentExecution) {
		return fmt.Errorf("%w: backup would replace the live execution control decision", ErrConflict)
	}
	for id, receipt := range current.Receipts {
		if receipt.Kind == "execution_control" && restored.Receipts[id] != receipt {
			return fmt.Errorf("%w: backup would replace a live execution control receipt", ErrConflict)
		}
	}
	for id, command := range current.Commands {
		if holdsDispatchSlot(command) &&
			(!reflect.DeepEqual(restored.Commands[id], command) || restored.Receipts[id] != current.Receipts[id]) {
			return fmt.Errorf("%w: backup would replace an unresolved command attempt", ErrConflict)
		}
		// A restored revision can run now or be reached again by new desired
		// mutations. Preserve generated-write decisions at both boundaries.
		if command.DesiredRevision != 0 && command.DesiredRevision >= restored.DesiredRevision {
			if restored.Commands[id].DesiredRevision != command.DesiredRevision ||
				restored.Receipts[id] != current.Receipts[id] {
				return fmt.Errorf("%w: backup would forget a generated write for its desired revision", ErrConflict)
			}
		}
	}
	if restored.AttemptSequence < current.AttemptSequence {
		return fmt.Errorf("%w: backup would roll back the command attempt sequence", ErrConflict)
	}
	for id, command := range current.Commands {
		if command.MessageID == "" {
			continue
		}
		kept := restored.Commands[id]
		if !reflect.DeepEqual(kept, command) || restored.Receipts[id] != current.Receipts[id] {
			return fmt.Errorf("%w: backup would replace retained command attempt evidence", ErrConflict)
		}
	}
	for id, command := range restored.Commands {
		if command.MessageID != "" && current.Commands[id].MessageID == "" {
			return fmt.Errorf("%w: backup would introduce an unrecognized command attempt", ErrConflict)
		}
	}
	for _, s := range []*snapshot{&restored, &current} {
		if err := rebuildObservationBarrier(s); err != nil {
			return err
		}
	}
	if restored.observationBarrier.Before(current.observationBarrier) {
		return fmt.Errorf("%w: backup would roll back observation invalidation", ErrConflict)
	}
	liveQueue := make(map[device.RequestID]int, len(current.Queue))
	for position, id := range current.Queue {
		liveQueue[id] = position + 1
	}
	previousPosition := 0
	for _, id := range restored.Queue {
		position := liveQueue[id]
		want, have := restored.Commands[id], current.Commands[id]
		if position == 0 || have.Receipt.State != device.CommandQueued || have.MessageID != "" ||
			have.AttemptSequence != 0 || !have.AttemptedAt.IsZero() || have.OperationKey != "" ||
			restored.Receipts[id] != current.Receipts[id] || want.Receipt != have.Receipt ||
			!want.Deadline.Equal(have.Deadline) || !bytes.Equal(want.Payload, have.Payload) ||
			want.DesiredRevision != have.DesiredRevision || want.ObservationRevision != have.ObservationRevision ||
			want.VerificationRevision != have.VerificationRevision {
			return fmt.Errorf("%w: backup queue differs from live unattempted intent", ErrConflict)
		}
		if position <= previousPosition {
			return fmt.Errorf("%w: backup would reorder live queued commands", ErrConflict)
		}
		previousPosition = position
	}
	return nil
}

// Reuse the Actor's full snapshot validation and schema upgrade without running
// reminders, command dispatch, or outbox publication.
func (b *FencedDaprBackend) validateSnapshot(ctx context.Context, data []byte) ([]byte, error) {
	opts := DefaultOptions()
	opts.MaxBytes = b.maxBytes
	a, err := New(b.identity, snapshotInput(data), opts)
	if err != nil {
		return nil, err
	}
	s, err := a.load(ctx)
	if err != nil {
		return nil, err
	}
	normalized, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	if len(normalized) > b.maxBytes {
		return nil, ErrCapacity
	}
	return normalized, nil
}

type snapshotInput []byte

func (s snapshotInput) Load(context.Context) ([]byte, error) { return s, nil }
func (snapshotInput) Save(context.Context, []byte) error {
	return fmt.Errorf("read-only snapshot validation")
}
func (snapshotInput) EnsureReminder(context.Context) error {
	return fmt.Errorf("read-only snapshot validation")
}

// ImportSnapshot explicitly creates a missing target from a verified backup.
// It never overwrites existing state and never executes queued work. All source
// writers must be retired before copying a Redis cohort into independent etcd.
func (b *FencedDaprBackend) ImportSnapshot(ctx context.Context, backup SnapshotBackup) error {
	b.loaded = false
	b.etag = ""
	if b.etcd == nil || backup.Format != 1 || len(backup.Snapshot) == 0 {
		return ErrInvalid
	}
	data, err := b.validateSnapshot(ctx, backup.Snapshot)
	if err != nil {
		return err
	}
	return b.commit(ctx, data, "")
}
