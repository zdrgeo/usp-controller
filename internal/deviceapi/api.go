// Package deviceapi exposes opt-in asynchronous commands. It never publishes MQTT.
package deviceapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"example.com/usp-controller/internal/device"
	"example.com/usp-controller/internal/deviceactor"
	"example.com/usp-controller/internal/protocol"
)

type Invoker interface {
	Invoke(context.Context, device.DeviceIdentity, string, any) (json.RawMessage, error)
}

type Options struct {
	SiteID      string
	TwinEnabled bool
}
type DesiredInput struct {
	ExpectedPolicyFingerprint string                           `json:"expected_policy_fingerprint,omitempty"`
	RequestID                 device.RequestID                 `json:"request_id"`
	ExpectedRevision          *uint64                          `json:"expected_revision"`
	Values                    map[string]device.ParameterValue `json:"values"`
	Remove                    []string                         `json:"remove"`
}

// Handler routes only explicit inventory entries; readiness of MQTT is not an
// admission prerequisite. A durable 202 survives caller disconnection.
func Handler(next http.Handler, invoker Invoker, devices map[string]device.DeviceIdentity, token string, options ...Options) http.Handler {
	var opts Options
	if len(options) > 0 {
		opts = options[0]
	}
	inventory := make(map[string]device.DeviceIdentity, len(devices))
	for k, v := range devices {
		inventory[k] = v
	}
	mux := http.NewServeMux()
	mux.Handle("/", next)
	auth := func(fn func(http.ResponseWriter, *http.Request, device.DeviceIdentity)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			// Actor evidence and access failures must not be stored as reusable state.
			w.Header().Set("Cache-Control", "no-store")
			if len(token) < 32 || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
				http.Error(w, "unauthorized", 401)
				return
			}
			if opts.SiteID != "" {
				w.Header().Set("X-USP-Site", opts.SiteID)
				if site := r.Header.Get("X-USP-Site"); site != "" && site != opts.SiteID {
					http.Error(w, "wrong site", 409)
					return
				}
			}
			id, ok := inventory[r.PathValue("device")]
			if !ok {
				http.Error(w, "device not enabled for actor commands", 404)
				return
			}
			fn(w, r, id)
		}
	}
	mux.HandleFunc("POST /v2/devices/{device}/commands", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
		var input deviceactor.CommandInput
		if !decode(w, r, &input) {
			return
		}
		if !validID(string(input.RequestID)) || input.Deadline.IsZero() {
			http.Error(w, "request_id and absolute deadline required", 400)
			return
		}
		if _, err := input.Domain(); err != nil {
			http.Error(w, "invalid USP request", 400)
			return
		}
		b, err := invoker.Invoke(r.Context(), id, "EnqueueCommand", input)
		if err != nil {
			failure(w, err)
			return
		}
		commandAccepted(w, id, input.RequestID, b)
	}))
	mux.HandleFunc("GET /v2/devices/{device}/events", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
		values, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			http.Error(w, "invalid event query", 400)
			return
		}
		for name, value := range values {
			if len(value) != 1 || (name != "limit" && name != "cursor") {
				http.Error(w, "unknown or repeated event query field", 400)
				return
			}
		}
		query := device.EventQuery{Cursor: values.Get("cursor")}
		if raw, ok := values["limit"]; ok {
			query.Limit, err = strconv.Atoi(raw[0])
			if err != nil || query.Limit < 1 || query.Limit > deviceactor.MaxEventPageSize {
				http.Error(w, "limit must be 1–100", 400)
				return
			}
		}
		if len(query.Cursor) > deviceactor.MaxEventCursorBytes {
			http.Error(w, "invalid event cursor", 400)
			return
		}
		b, err := invoker.Invoke(r.Context(), id, "ListEvents", query)
		if err != nil {
			if errors.Is(err, deviceactor.ErrConflict) {
				http.Error(w, "event view changed; restart without a cursor", 409)
			} else {
				readFailure(w, err)
			}
			return
		}
		output(w, 200, b)
	}))
	mux.HandleFunc("GET /v2/devices/{device}/commands", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
		values, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			http.Error(w, "invalid command query", 400)
			return
		}
		for name, value := range values {
			if len(value) != 1 || (name != "limit" && name != "cursor" && name != "state") {
				http.Error(w, "unknown or repeated command query field", 400)
				return
			}
		}
		query := device.CommandQuery{Cursor: values.Get("cursor"), State: device.CommandState(values.Get("state"))}
		if raw, ok := values["limit"]; ok {
			query.Limit, err = strconv.Atoi(raw[0])
			if err != nil || query.Limit < 1 || query.Limit > deviceactor.MaxCommandPageSize {
				http.Error(w, "limit must be 1–100", 400)
				return
			}
		}
		if len(query.Cursor) > deviceactor.MaxCommandCursorBytes || !deviceactor.ValidCommandFilter(query.State) {
			http.Error(w, "invalid command filter or cursor", 400)
			return
		}
		b, err := invoker.Invoke(r.Context(), id, "ListCommands", query)
		if err != nil {
			commandListFailure(w, err)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		output(w, 200, b)
	}))
	mux.HandleFunc("GET /v2/devices/{device}/commands/{command}", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
		if !validID(r.PathValue("command")) {
			http.Error(w, "invalid command ID", 400)
			return
		}
		b, err := invoker.Invoke(r.Context(), id, "GetCommand", deviceactor.CommandLookup{RequestID: device.RequestID(r.PathValue("command"))})
		if err != nil {
			readFailure(w, err)
			return
		}
		output(w, 200, b)
	}))
	mux.HandleFunc("POST /v2/devices/{device}/commands/{command}/cancel", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
		var input struct {
			ExpectedRevision uint64 `json:"expected_revision"`
		}
		if !decode(w, r, &input) {
			return
		}
		if !validID(r.PathValue("command")) || input.ExpectedRevision == 0 {
			http.Error(w, "invalid cancellation", 400)
			return
		}
		b, err := invoker.Invoke(r.Context(), id, "CancelCommand", deviceactor.CommandCancel{RequestID: device.RequestID(r.PathValue("command")), ExpectedRevision: input.ExpectedRevision})
		if err != nil {
			failure(w, err)
			return
		}
		var receipt deviceactor.CommandOutput
		if err := json.Unmarshal(b, &receipt); err != nil || receipt.RequestID != device.RequestID(r.PathValue("command")) ||
			receipt.State != device.CommandCancelled || receipt.Revision == 0 || receipt.Revision-1 != input.ExpectedRevision {
			failure(w, errors.New("invalid cancellation receipt"))
			return
		}
		output(w, 200, b)
	}))
	mux.HandleFunc("POST /v2/devices/{device}/commands/{command}/acknowledge-unknown", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
		var input struct {
			RequestID        device.RequestID `json:"request_id"`
			ExpectedRevision uint64           `json:"expected_revision"`
			Reason           string           `json:"reason"`
		}
		if !decode(w, r, &input) {
			return
		}
		if !validID(r.PathValue("command")) || !validID(string(input.RequestID)) || strings.HasPrefix(string(input.RequestID), "reconcile-") || input.ExpectedRevision == 0 || strings.TrimSpace(input.Reason) == "" || len(input.Reason) > 1024 {
			http.Error(w, "request_id, current expected_revision and operator reason required", 400)
			return
		}
		b, err := invoker.Invoke(r.Context(), id, "AcknowledgeUnknown", deviceactor.CommandUnknownAcknowledgement{CommandID: device.RequestID(r.PathValue("command")), RequestID: input.RequestID, ExpectedRevision: input.ExpectedRevision, Reason: input.Reason})
		if err != nil {
			failure(w, err)
			return
		}
		var receipt deviceactor.CommandOutput
		if err := json.Unmarshal(b, &receipt); err != nil || receipt.RequestID != device.RequestID(r.PathValue("command")) ||
			receipt.UnknownAcknowledgement == nil {
			failure(w, errors.New("missing unknown-outcome acknowledgement"))
			return
		}
		ack := receipt.UnknownAcknowledgement
		if ack.RequestID != input.RequestID || ack.Revision == 0 || ack.Revision-1 != input.ExpectedRevision ||
			receipt.Revision < ack.Revision || ack.Reason != strings.TrimSpace(input.Reason) || ack.RecordedAt.IsZero() {
			failure(w, errors.New("invalid unknown-outcome acknowledgement"))
			return
		}
		output(w, 200, b)
	}))
	mux.HandleFunc("GET /v2/devices/{device}/execution", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
		b, err := invoker.Invoke(r.Context(), id, "GetExecution", nil)
		if err != nil {
			readFailure(w, err)
			return
		}
		output(w, 200, b)
	}))
	mux.HandleFunc("PUT /v2/devices/{device}/execution", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
		// Require an explicit boolean: an omitted field must never resume dispatch.
		var input deviceactor.ExecutionInput
		if !decode(w, r, &input) {
			return
		}
		if !validID(string(input.RequestID)) || strings.HasPrefix(string(input.RequestID), "reconcile-") || input.ExpectedRevision == nil || input.Paused == nil || strings.TrimSpace(input.Reason) == "" || len(input.Reason) > 1024 {
			http.Error(w, "request_id, expected_revision, explicit paused boolean and reason required", 400)
			return
		}
		request, err := input.Domain()
		if err != nil {
			failure(w, err)
			return
		}
		b, err := invoker.Invoke(r.Context(), id, "SetExecution", request)
		if err != nil {
			failure(w, err)
			return
		}
		var receipt struct {
			RequestID device.RequestID `json:"request_id"`
			Revision  uint64           `json:"revision"`
			Paused    *bool            `json:"paused"`
		}
		if err := json.Unmarshal(b, &receipt); err != nil || receipt.RequestID != request.RequestID ||
			receipt.Revision == 0 || receipt.Revision-1 != request.ExpectedRevision ||
			receipt.Paused == nil || *receipt.Paused != request.Paused {
			failure(w, errors.New("invalid execution control receipt"))
			return
		}
		output(w, 200, b)
	}))
	if opts.TwinEnabled {
		mux.HandleFunc("GET /v2/devices/{device}/twin/diff", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
			if r.URL.RawQuery != "" {
				http.Error(w, "twin diff accepts no query fields", 400)
				return
			}
			b, err := invoker.Invoke(r.Context(), id, "GetTwinDiff", nil)
			if err != nil {
				readFailure(w, err)
				return
			}
			w.Header().Set("Cache-Control", "no-store")
			output(w, 200, b)
		}))
		mux.HandleFunc("POST /v2/devices/{device}/twin/refresh", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
			var input device.RefreshTwinRequest
			if !decode(w, r, &input) {
				return
			}
			if !validID(string(input.RequestID)) || strings.HasPrefix(string(input.RequestID), "reconcile-") || input.Deadline.IsZero() {
				http.Error(w, "request_id and absolute deadline required", 400)
				return
			}
			b, err := invoker.Invoke(r.Context(), id, "RefreshTwin", input)
			if err != nil {
				failure(w, err)
				return
			}
			commandAccepted(w, id, input.RequestID, b)
		}))
		mux.HandleFunc("GET /v2/devices/{device}/twin", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
			b, err := invoker.Invoke(r.Context(), id, "GetTwin", nil)
			if err != nil {
				readFailure(w, err)
				return
			}
			output(w, 200, b)
		}))
		mux.HandleFunc("PATCH /v2/devices/{device}/desired", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
			var input DesiredInput
			if !decode(w, r, &input) {
				return
			}
			if !validID(string(input.RequestID)) || strings.HasPrefix(string(input.RequestID), "reconcile-") {
				http.Error(w, "invalid or reserved request ID", 400)
				return
			}
			if input.ExpectedRevision == nil {
				http.Error(w, "expected_revision is required", http.StatusBadRequest)
				return
			}
			b, err := invoker.Invoke(r.Context(), id, "SetDesired", device.SetDesiredRequest{ExpectedPolicyFingerprint: input.ExpectedPolicyFingerprint, ID: input.RequestID, ExpectedRevision: *input.ExpectedRevision, Values: input.Values, Remove: input.Remove})
			if err != nil {
				failure(w, err)
				return
			}
			var receipt device.DesiredReceipt
			if err := json.Unmarshal(b, &receipt); err != nil || receipt.ID != input.RequestID ||
				receipt.Revision == 0 || receipt.Revision-1 != *input.ExpectedRevision {
				failure(w, errors.New("invalid desired state receipt"))
				return
			}
			output(w, 200, b)
		}))
		mux.HandleFunc("GET /v2/devices/{device}/status", auth(func(w http.ResponseWriter, r *http.Request, id device.DeviceIdentity) {
			b, err := invoker.Invoke(r.Context(), id, "GetStatus", nil)
			if err != nil {
				readFailure(w, err)
				return
			}
			output(w, 200, b)
		}))
	}
	return mux
}
func validID(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return s != "." && s != ".."
}
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, protocol.MaxRecord)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		http.Error(w, "invalid JSON", 400)
		return false
	}
	if err := d.Decode(new(any)); err != io.EOF {
		http.Error(w, "expected one JSON object", 400)
		return false
	}
	return true
}
func output(w http.ResponseWriter, status int, b []byte) {
	if !json.Valid(b) {
		http.Error(w, "invalid actor response", 502)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}
func commandAccepted(w http.ResponseWriter, id device.DeviceIdentity, requestID device.RequestID, body json.RawMessage) {
	var receipt deviceactor.CommandOutput
	if err := json.Unmarshal(body, &receipt); err != nil || receipt.RequestID != requestID ||
		receipt.Revision == 0 || receipt.State == "" || !deviceactor.ValidCommandFilter(receipt.State) {
		failure(w, errors.New("invalid actor command receipt"))
		return
	}
	w.Header().Set("Location", "/v2/devices/"+url.PathEscape(id.AgentID)+"/commands/"+url.PathEscape(string(requestID)))
	output(w, http.StatusAccepted, body)
}

func failureStatus(err error) int {
	switch {
	case errors.Is(err, deviceactor.ErrInvalid):
		return 400
	case errors.Is(err, deviceactor.ErrConflict):
		return 409
	case errors.Is(err, deviceactor.ErrNotFound):
		return 404
	case errors.Is(err, deviceactor.ErrCapacity):
		return 429
	default:
		return 503
	}
}
func failure(w http.ResponseWriter, err error) {
	status := failureStatus(err)
	http.Error(w, http.StatusText(status)+"; admission may have committed: retry the same request_id and body", status)
}
func readFailure(w http.ResponseWriter, err error) {
	status := failureStatus(err)
	http.Error(w, http.StatusText(status), status)
}
func commandListFailure(w http.ResponseWriter, err error) {
	if errors.Is(err, deviceactor.ErrConflict) {
		http.Error(w, "command view changed; restart without a cursor", http.StatusConflict)
		return
	}
	readFailure(w, err)
}

// Timeout limits API work independently of the command's durable deadline.
func Timeout(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
		defer cancel()
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}
