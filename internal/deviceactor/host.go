package deviceactor

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"example.com/usp-controller/internal/actormetrics"
	"example.com/usp-controller/internal/device"
	"example.com/usp-controller/internal/pb/usp"
	"google.golang.org/protobuf/encoding/protojson"
)

// Host is an opt-in Dapr callback handler for a fixed provisioned device set.
// The production main mounts it only for explicit actor canaries. Command
// methods are available only for execution-enabled actors.
// Put it on a private app channel; token must match Dapr's app API token.
type Host struct {
	metrics *actormetrics.Registry
	actors  map[string]*Actor
	token   string
	maxBody int64
}

func NewHost(actors []*Actor, token string, maxBody int64, metrics ...*actormetrics.Registry) (*Host, error) {
	if len(token) < 32 || maxBody <= 0 {
		return nil, ErrInvalid
	}
	h := &Host{actors: map[string]*Actor{}, token: token, maxBody: maxBody}
	if len(metrics) > 0 {
		h.metrics = metrics[0]
	}
	for _, a := range actors {
		if a == nil {
			return nil, ErrInvalid
		}
		id := ActorID(a.id)
		if _, ok := h.actors[id]; ok {
			return nil, ErrConflict
		}
		h.actors[id] = a
	}
	return h, nil
}
func (h *Host) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if subtle.ConstantTimeCompare([]byte(r.Header.Get("dapr-api-token")), []byte(h.token)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/dapr/config" {
		writeJSON(w, map[string]any{"entities": []string{ActorType}, "reentrancy": map[string]bool{"enabled": false}, "drainRebalancedActors": true})
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/healthz" {
		w.WriteHeader(http.StatusOK)
		return
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) < 3 || parts[0] != "actors" || parts[1] != ActorType {
		http.NotFound(w, r)
		return
	}
	a, ok := h.actors[parts[2]]
	if !ok {
		http.NotFound(w, r)
		return
	}
	// No mutable state cache exists to flush or discard at deactivation. Actor
	// objects contain only dependencies and local locks, bounded by inventory.
	if r.Method == http.MethodDelete && len(parts) == 3 {
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodPut || len(parts) < 5 || parts[3] != "method" {
		http.NotFound(w, r)
		return
	}
	if h.metrics != nil {
		operation := parts[4]
		if len(parts) == 6 && parts[4] == "remind" && parts[5] == ReminderName {
			operation = "Tick"
		}
		observed := &callMetricsWriter{ResponseWriter: w}
		w = observed
		started := time.Now()
		defer func() {
			if failure := recover(); failure != nil {
				observed.domainError = errors.New("actor panic")
				observeActor(h.metrics, operation, started, observed)
				panic(failure)
			}
			observeActor(h.metrics, operation, started, observed)
		}()
	}
	if len(parts) == 6 && parts[4] == "remind" && parts[5] == ReminderName {
		respond(w, nil, a.Tick(r.Context()))
		return
	}
	if len(parts) != 5 {
		http.NotFound(w, r)
		return
	}
	if a.transport != nil {
		switch parts[4] {
		case "GetExecution":
			state, err := a.GetExecution(r.Context())
			respond(w, state, err)
			return
		case "SetExecution":
			var input ExecutionInput
			if !h.decode(w, r, &input) {
				return
			}
			request, err := input.Domain()
			if err != nil {
				respond(w, nil, err)
				return
			}
			receipt, err := a.SetExecution(r.Context(), request)
			respond(w, receipt, err)
			return
		case "RefreshTwin":
			var input device.RefreshTwinRequest
			if !h.decode(w, r, &input) {
				return
			}
			receipt, err := a.RefreshTwin(r.Context(), input)
			respond(w, CommandOutput{RequestID: receipt.ID, Revision: receipt.Revision, State: receipt.State}, err)
			return
		case "EnqueueCommand":
			var input CommandInput
			if !h.decode(w, r, &input) {
				return
			}
			request, err := input.Domain()
			if err != nil {
				respond(w, nil, err)
				return
			}
			receipt, err := a.EnqueueCommand(r.Context(), request)
			respond(w, CommandOutput{RequestID: receipt.ID, Revision: receipt.Revision, State: receipt.State}, err)
			return
		case "ListEvents":
			var query device.EventQuery
			if !h.decode(w, r, &query) {
				return
			}
			page, err := a.ListEvents(r.Context(), query)
			respond(w, page, err)
			return
		case "ListCommands":
			var query device.CommandQuery
			if !h.decode(w, r, &query) {
				return
			}
			page, err := a.ListCommands(r.Context(), query)
			respond(w, page, err)
			return
		case "GetCommand":
			var input CommandLookup
			if !h.decode(w, r, &input) {
				return
			}
			command, err := a.GetCommand(r.Context(), input.RequestID)
			if err != nil {
				respond(w, nil, err)
				return
			}
			out, err := commandOutput(command)
			respond(w, out, err)
			return
		case "CancelCommand":
			var input CommandCancel
			if !h.decode(w, r, &input) {
				return
			}
			command, err := a.CancelCommand(r.Context(), device.CancelCommandRequest{ID: input.RequestID, ExpectedRevision: input.ExpectedRevision})
			if err != nil {
				respond(w, nil, err)
				return
			}
			out, err := commandOutput(command)
			respond(w, out, err)
			return
		case "AcknowledgeUnknown":
			var input CommandUnknownAcknowledgement
			if !h.decode(w, r, &input) {
				return
			}
			command, err := a.AcknowledgeUnknown(r.Context(), device.AcknowledgeUnknownRequest{ID: input.CommandID, RequestID: input.RequestID, ExpectedRevision: input.ExpectedRevision, Reason: input.Reason})
			if err != nil {
				respond(w, nil, err)
				return
			}
			out, err := commandOutput(command)
			respond(w, out, err)
			return
		case "HandleNotify":
			var input ResponseInput
			if !h.decode(w, r, &input) {
				return
			}
			receivedAt := time.Now().UTC()
			if input.ReceivedAt != nil {
				receivedAt = input.ReceivedAt.UTC()
			}
			msg := new(usp.Msg)
			if err := protojson.Unmarshal(input.Message, msg); err != nil {
				respond(w, nil, ErrInvalid)
				return
			}
			receipt, err := a.HandleNotify(r.Context(), device.DeviceNotification{Identity: input.Identity, Message: msg, ReceivedAt: receivedAt})
			respond(w, receipt, err)
			return
		case "HandleResponse":
			var input ResponseInput
			if !h.decode(w, r, &input) {
				return
			}
			receivedAt := time.Now().UTC()
			if input.ReceivedAt != nil {
				receivedAt = input.ReceivedAt.UTC()
			}
			msg := new(usp.Msg)
			if err := protojson.Unmarshal(input.Message, msg); err != nil {
				respond(w, nil, ErrInvalid)
				return
			}
			respond(w, nil, a.HandleResponse(r.Context(), device.DeviceResponse{Identity: input.Identity, Message: msg, ReceivedAt: receivedAt}))
			return
		case "Tick":
			respond(w, nil, a.Tick(r.Context()))
			return
		}
	}
	switch parts[4] {
	case "GetStatus":
		v, err := a.GetStatus(r.Context())
		respond(w, v, err)
	case "GetTwinDiff":
		v, err := a.GetTwinDiff(r.Context())
		respond(w, v, err)
	case "GetTwin":
		v, err := a.GetTwin(r.Context())
		respond(w, v, err)
	case "SetDesired":
		var v device.SetDesiredRequest
		if !h.decode(w, r, &v) {
			return
		}
		out, err := a.SetDesired(r.Context(), v)
		respond(w, out, err)
	case "Report":
		var v ReportRequest
		if !h.decode(w, r, &v) {
			return
		}
		revision, err := a.Report(r.Context(), v)
		respond(w, map[string]uint64{"Revision": revision}, err)
	case "Activate":
		respond(w, nil, a.Activate(r.Context()))
	default:
		http.NotFound(w, r)
	}
}
func (h *Host) decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, h.maxBody)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return false
	}
	if err := d.Decode(new(any)); err != io.EOF {
		http.Error(w, "expected one JSON value", http.StatusBadRequest)
		return false
	}
	return true
}
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
func respond(w http.ResponseWriter, v any, err error) {
	if err != nil {
		if observed, ok := w.(interface{ actorError(error) }); ok {
			observed.actorError(err)
		}
		status := http.StatusInternalServerError
		switch {
		case errors.Is(err, ErrInvalid):
			status = http.StatusBadRequest
		case errors.Is(err, ErrConflict):
			status = http.StatusConflict
		case errors.Is(err, ErrCapacity):
			status = http.StatusTooManyRequests
		case errors.Is(err, ErrDisabled):
			status = http.StatusServiceUnavailable
		case errors.Is(err, ErrNotFound):
			status = http.StatusNotFound
		}
		if status != http.StatusInternalServerError {
			// Dapr wraps non-2xx actor callback responses as HTTP 500. Carry
			// known domain errors in a typed successful transport envelope.
			writeJSON(w, map[string]int{"device_actor_error": status})
			return
		}
		http.Error(w, http.StatusText(status), status)
		return
	}
	if v == nil {
		w.WriteHeader(http.StatusOK)
		return
	}
	writeJSON(w, v)
}
