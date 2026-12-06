package canary

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"example.com/usp-controller/internal/api"
	"example.com/usp-controller/internal/config"
	"example.com/usp-controller/internal/controller"
	"example.com/usp-controller/internal/device"
	"example.com/usp-controller/internal/deviceactor"
	"example.com/usp-controller/internal/deviceapi"
	"example.com/usp-controller/internal/pb/record"
	"example.com/usp-controller/internal/pb/usp"
	"example.com/usp-controller/internal/protocol"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type mqttFake struct {
	mu    sync.Mutex
	sends [][]byte
	ready bool
}

func (m *mqttFake) Ready() bool { return m.ready }
func (m *mqttFake) Publish(_ context.Context, _ string, b []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sends = append(m.sends, append([]byte(nil), b...))
	return nil
}

type journalFake struct{ count int }

func (j *journalFake) Append(string, []byte) error { j.count++; return nil }

func TestCanaryAsyncEndToEnd(t *testing.T) {
	ctx := context.Background()
	appToken := strings.Repeat("p", 32)
	apiToken := strings.Repeat("a", 32)
	var runtime *Runtime
	var mu sync.Mutex
	states := map[string]json.RawMessage{}
	reminders := map[string]bool{}
	failSave := false
	exports := 0
	var notifyRoutedAt time.Time
	fakeNotifyReceipt := false
	sidecar := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/method/") {
			if strings.HasSuffix(r.URL.Path, "/HandleNotify") {
				mu.Lock()
				notifyRoutedAt = time.Now().UTC()
				fake := fakeNotifyReceipt
				mu.Unlock()
				if fake {
					w.Write([]byte(`{"MessageID":"different-notification"}`))
					return
				}
			}
			clone := r.Clone(r.Context())
			u := *r.URL
			clone.URL = &u
			clone.URL.Path = strings.TrimPrefix(u.Path, "/v1.0")
			clone.Method = http.MethodPut
			clone.Header = clone.Header.Clone()
			clone.Header.Set("dapr-api-token", appToken)
			runtime.Host.ServeHTTP(w, clone)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if strings.HasPrefix(r.URL.Path, "/v1.0/publish/") {
			exports++
			w.WriteHeader(204)
			return
		}
		parts := strings.Split(r.URL.Path, "/")
		id := parts[4]
		switch {
		case strings.HasSuffix(r.URL.Path, "/state/"+deviceactor.StateKey):
			if b := states[id]; b != nil {
				w.Write(b)
			} else {
				w.WriteHeader(204)
			}
		case strings.HasSuffix(r.URL.Path, "/state"):
			if failSave {
				w.WriteHeader(500)
				return
			}
			var ops []struct {
				Request struct {
					Value json.RawMessage `json:"value"`
				} `json:"request"`
			}
			if err := json.NewDecoder(r.Body).Decode(&ops); err != nil {
				t.Error(err)
				w.WriteHeader(500)
				return
			}
			states[id] = append([]byte(nil), ops[0].Request.Value...)
			w.WriteHeader(204)
		case strings.HasSuffix(r.URL.Path, "/reminders"):
			if reminders[id] {
				w.Write([]byte(`{"reminders":[{"name":"maintenance-v1","period":"@every 7s"}]}`))
			} else {
				w.Write([]byte(`{"reminders":[]}`))
			}
		case strings.HasSuffix(r.URL.Path, "/reminders/maintenance-v1"):
			var reminder map[string]string
			if err := json.NewDecoder(r.Body).Decode(&reminder); err != nil {
				t.Error(err)
			}
			due, err := time.ParseDuration(reminder["dueTime"])
			if err != nil || due <= 0 || due > 7*time.Second || reminder["period"] != "7s" || reminder["ttl"] != "" {
				t.Error("configured cadence/staggering not used", reminder)
			}
			reminders[id] = true
			w.WriteHeader(204)
		default:
			t.Error("unexpected sidecar path", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer sidecar.Close()
	cfg := config.Config{EndpointID: "controller", ClientID: "client", Listen: "127.0.0.1:8080", Broker: "tls://localhost:8883", JournalPath: "events", JournalMaxBytes: 1 << 20, RequestTimeoutSeconds: 1, MaxPending: 10, QoS: 1, Agents: map[string]config.Agent{"device": {Topic: "device/topic", Inbox: "controller/device"}, "legacy": {Topic: "legacy/topic", Inbox: "controller/legacy"}}, ActorCanary: &config.ActorCanary{Enabled: true, EventPubsub: "events", EventTopic: "device-events", Tenant: "tenant", Devices: []string{"device"}, DaprURL: sidecar.URL, CallbackListen: "127.0.0.1:8081", LockPath: filepath.Join(t.TempDir(), "canary.lock")}}
	cfg.ActorCanary.MaintenanceIntervalSeconds = 7
	cfg.ActorCanary.ObservationFreshnessSeconds = 75
	cfg.ActorCanary.ReminderRepairWorkers = 2
	cfg.ActorCanary.EventExportsPerTurn = 2
	cfg.ActorCanary.MaxConcurrentAttempts = 1
	cfg.ActorCanary.AttemptRatePerSecond = 1
	cfg.ActorCanary.AttemptRateBurst = 256
	cfg.ActorCanary.CompletionReserve = &deviceactor.CompletionReserve{StateBytes: 65536, Notifications: 1}
	mqtt := &mqttFake{ready: true}
	journal := &journalFake{}
	legacy := controller.New(cfg.EndpointID, map[string]string{"device": "device/topic", "legacy": "legacy/topic"}, mqtt, journal, 10)
	var err error
	runtime, err = New(cfg, mqtt, legacy, appToken, "")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	if runtime.repairWorkers != 2 {
		t.Fatal("runtime repair worker configuration missing")
	}
	for _, identity := range runtime.Devices {
		body, err := runtime.Client.Invoke(ctx, identity, "GetStatus", nil)
		var status deviceactor.Status
		if err != nil || json.Unmarshal(body, &status) != nil || status.ReservedCompletionBytes != 65536 || status.ReservedCompletionNotifications != 1 {
			t.Fatal("reserve not wired into runtime", string(body), err)
		}
	}

	if duplicate, err := New(cfg, mqtt, legacy, appToken, ""); err == nil {
		duplicate.Close()
		t.Fatal("second owner acquired lock")
	}
	if _, err = runtime.Request(ctx, "device", &usp.Request{ReqType: &usp.Request_Get{Get: &usp.Get{}}}); !errors.Is(err, controller.ErrActorManaged) {
		t.Fatal("legacy fallback", err)
	}
	h := deviceapi.Handler(api.Handler(runtime, func() bool { return true }, apiToken, time.Second), runtime.Client, runtime.Devices, apiToken)
	call := func(method, path string, body []byte, token string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, bytes.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	request := deviceactor.CommandInput{RequestID: "cmd-1", Deadline: time.Now().Add(time.Minute).UTC(), Request: json.RawMessage(`{"get":{"paramPaths":["Device.DeviceInfo."]}}`)}
	request.ExpectedPolicyFingerprint = strings.Repeat("0", 64)
	guardedBody, _ := json.Marshal(request)
	if w := call("POST", "/v2/devices/device/commands", guardedBody, apiToken); w.Code != 409 {
		t.Fatal("policy guard did not reach command admission", w.Code, w.Body.String())
	}
	request.ExpectedPolicyFingerprint = ""
	body, _ := json.Marshal(request)
	if w := call("POST", "/v2/devices/device/commands", body, "wrong"); w.Code != 401 {
		t.Fatal(w.Code)
	}
	if w := call("POST", "/v2/devices/legacy/commands", body, apiToken); w.Code != 404 {
		t.Fatal("allowlist bypass", w.Code)
	}
	if w := call("POST", "/v1/requests", []byte(`{"agent_id":"device","request":{"get":{}}}`), apiToken); w.Code != 409 {
		t.Fatal("legacy API bypass", w.Code)
	}
	mqtt.ready = false
	for i := 0; i < 2; i++ {
		w := call("POST", "/v2/devices/device/commands", body, apiToken)
		if w.Code != 202 || w.Header().Get("Location") != "/v2/devices/device/commands/cmd-1" {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	if len(mqtt.sends) != 0 {
		t.Fatal("admission sent MQTT")
	}
	if _, err = runtime.Client.Invoke(ctx, runtime.Devices["device"], "Tick", nil); err != nil {
		t.Fatal(err)
	}
	if len(mqtt.sends) != 0 {
		t.Fatal("offline dispatch")
	}
	mqtt.ready = true
	if runtime.AttemptBudget == nil || runtime.AttemptBudget.Limit() != 1 {
		t.Fatal("runtime budget missing")
	}
	releaseBudget, ok := runtime.AttemptBudget.TryAcquire()
	if !ok {
		t.Fatal("new budget already full")
	}
	defer releaseBudget()
	if _, err := runtime.Client.Invoke(ctx, runtime.Devices["device"], "Tick", nil); err != nil {
		t.Fatal(err)
	}
	if len(mqtt.sends) != 0 || runtime.AttemptBudget.Denied() != 1 {
		t.Fatal("actor did not use the runtime's shared budget")
	}
	releaseBudget()
	mqtt.ready = true
	if _, err = runtime.Client.Invoke(ctx, runtime.Devices["device"], "Tick", nil); err != nil {
		t.Fatal(err)
	}
	if len(mqtt.sends) != 1 {
		t.Fatal("no dispatch")
	}
	if runtime.AttemptRateBudget == nil {
		t.Fatal("runtime rate budget missing")
	}
	rate, burst, granted, denied := runtime.AttemptRateBudget.Stats()
	if rate != 1 || burst != 256 || granted != 1 || denied != 0 {
		t.Fatal("actor did not use shared rate budget", rate, burst, granted, denied)
	}

	rec := new(record.Record)
	if err = proto.Unmarshal(mqtt.sends[0], rec); err != nil {
		t.Fatal(err)
	}
	out := new(usp.Msg)
	proto.Unmarshal(rec.GetNoSessionContext().Payload, out)
	response := &usp.Msg{Header: &usp.Header{MsgId: out.Header.MsgId, MsgType: usp.Header_GET_RESP}, Body: &usp.Body{MsgBody: &usp.Body_Response{Response: &usp.Response{RespType: &usp.Response_GetResp{GetResp: &usp.GetResp{}}}}}}
	wire, _ := protocol.Encode("device", "controller", response)
	if err = runtime.Receive(ctx, wire, "device/topic", "device"); err != nil {
		t.Fatal(err)
	}
	w := call("GET", "/v2/devices/device/commands/cmd-1", nil, apiToken)
	var status deviceactor.CommandOutput
	if err = json.Unmarshal(w.Body.Bytes(), &status); err != nil {
		t.Fatal(err)
	}
	if w.Code != 200 || status.State != device.CommandSucceeded {
		t.Fatal(w.Code, w.Body.String())
	}
	returned := new(usp.Msg)
	if err = protojson.Unmarshal(status.Result, returned); err != nil || !proto.Equal(returned, response) {
		t.Fatal("protobuf result", err)
	}
	if _, err = runtime.Client.Invoke(ctx, runtime.Devices["device"], "Tick", nil); err != nil {
		t.Fatal(err)
	}
	if len(mqtt.sends) != 1 {
		t.Fatal("duplicate dispatch")
	}
	// A second command can be cancelled without publishing; malformed bodies and
	// changed retry content never become another queued command.
	request.RequestID = "cmd-2"
	body, _ = json.Marshal(request)
	if w = call("POST", "/v2/devices/device/commands", body, apiToken); w.Code != 202 {
		t.Fatal(w.Body.String())
	}
	w = call("POST", "/v2/devices/device/commands/cmd-2/cancel", []byte(`{"expected_revision":1}`), apiToken)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	request.RequestID = "cmd-1"
	request.Request = json.RawMessage(`{"get":{}}`)
	body, _ = json.Marshal(request)
	if w = call("POST", "/v2/devices/device/commands", body, apiToken); w.Code != 409 {
		t.Fatal("conflicting retry", w.Code)
	}
	if w = call("POST", "/v2/devices/device/commands", append(body, []byte(` {}`)...), apiToken); w.Code != 400 {
		t.Fatal("trailing JSON", w.Code)
	}
	// Canary notifications commit actor state before acknowledgement, bypassing Journal.
	notify := &usp.Msg{Header: &usp.Header{MsgId: "n", MsgType: usp.Header_NOTIFY}, Body: &usp.Body{MsgBody: &usp.Body_Request{Request: &usp.Request{ReqType: &usp.Request_Notify{Notify: &usp.Notify{SubscriptionId: "sub", SendResp: true, Notification: &usp.Notify_ValueChange_{ValueChange: &usp.Notify_ValueChange{ParamPath: "Device.X", ParamValue: "v"}}}}}}}}
	wire, _ = protocol.Encode("device", "controller", notify)
	mu.Lock()
	failSave = true
	mu.Unlock()
	if err = runtime.Receive(ctx, wire, "device/topic", "device"); err == nil || len(mqtt.sends) != 1 {
		t.Fatal("acknowledged failed notification commit", err)
	}
	mu.Lock()
	failSave = false
	mu.Unlock()
	mu.Lock()
	fakeNotifyReceipt = true
	mu.Unlock()
	if err := runtime.Receive(ctx, wire, "device/topic", "device"); err == nil || len(mqtt.sends) != 1 {
		t.Fatal("notification acknowledged without a matching actor receipt", err)
	}
	mu.Lock()
	fakeNotifyReceipt = false
	mu.Unlock()
	arrival := time.Now().UTC().Add(-time.Second)
	if err = runtime.ReceiveAt(ctx, wire, "device/topic", "device", arrival); err != nil || journal.count != 0 {
		t.Fatal("actor notification route", err)
	}
	if len(mqtt.sends) != 2 {
		t.Fatal("missing NotifyResp")
	}
	twinBody, err := runtime.Client.Invoke(ctx, runtime.Devices["device"], "GetTwin", nil)
	var twin device.DeviceTwin
	if err != nil || json.Unmarshal(twinBody, &twin) != nil || twin.Reported["Device.X"].FreshUntil.Sub(twin.Reported["Device.X"].ReceivedAt) != 75*time.Second {
		t.Fatal("configured observation freshness did not reach actor ingestion", string(twinBody), err)
	}
	mu.Lock()
	routedAt := notifyRoutedAt
	mu.Unlock()
	if arrived := twin.Reported["Device.X"].ReceivedAt; !arrived.Equal(arrival) || !arrived.Before(routedAt) {
		t.Fatal("notification was timestamped after actor routing", arrived, routedAt)
	}
	secondNotify := proto.Clone(notify).(*usp.Msg)
	secondNotify.Header.MsgId = "n-batch"
	secondWire, _ := protocol.Encode("device", "controller", secondNotify)
	if err = runtime.Receive(ctx, secondWire, "device/topic", "device"); err != nil {
		t.Fatal(err)
	}

	if _, err = runtime.Client.Invoke(ctx, runtime.Devices["device"], "Tick", nil); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	count := exports
	mu.Unlock()
	if count != 2 {
		t.Fatal("configured batch did not export both events", count)
	}
	if err = runtime.Receive(ctx, wire, "device/topic", "device"); err != nil {
		t.Fatal(err)
	}
	if _, err = runtime.Client.Invoke(ctx, runtime.Devices["device"], "Tick", nil); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	count = exports
	mu.Unlock()
	if count != 2 || len(mqtt.sends) != 4 {
		t.Fatal("duplicate receipt failed", count, len(mqtt.sends))
	}
	// Non-cohort notifications still go through Journal.
	wire, _ = protocol.Encode("legacy", "controller", notify)
	if err = runtime.Receive(ctx, wire, "legacy/topic", "legacy"); err != nil || journal.count != 1 {
		t.Fatal("legacy journal changed", err)
	}
	legacyCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	_, err = runtime.Request(legacyCtx, "legacy", &usp.Request{ReqType: &usp.Request_Get{Get: &usp.Get{}}})
	if !errors.Is(err, context.DeadlineExceeded) || len(mqtt.sends) != 6 {
		t.Fatal("non-cohort legacy path changed", err)
	}
}

func TestClientDoesNotFollowRedirect(t *testing.T) {
	targetCalls := 0
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { targetCalls++; io.WriteString(w, `{}`) }))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, 307) }))
	defer redirect.Close()
	client := deviceactor.Client{Endpoint: redirect.URL, Token: "secret"}
	_, err := client.Invoke(context.Background(), device.DeviceIdentity{Tenant: "t", ControllerID: "c", AgentID: "d"}, "GetTwin", nil)
	if err == nil || targetCalls != 0 {
		t.Fatal("redirect followed", err, targetCalls)
	}
}

func TestActorPublishChecksCancellationAtMQTTBoundary(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mqtt := &mqttFake{ready: true}
	transport := transport{mqtt: mqtt, qos: 1, available: func() bool {
		cancel()
		return true
	}}
	id := device.DeviceIdentity{Tenant: "tenant", ControllerID: "controller", AgentID: "device"}
	msg := &usp.Msg{
		Header: &usp.Header{MsgId: "read", MsgType: usp.Header_GET},
		Body:   &usp.Body{MsgBody: &usp.Body_Request{Request: &usp.Request{ReqType: &usp.Request_Get{Get: &usp.Get{}}}}},
	}
	result, err := transport.Publish(ctx, id, device.PublishAttempt{ID: "read", MessageID: "read", Message: msg})
	if !errors.Is(err, context.Canceled) || result.BrokerAccepted || len(mqtt.sends) != 0 {
		t.Fatal("cancellation reached MQTT publication", result, err)
	}
}
