package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

const fixtureToken = "fixture-token"
const fixtureLight = "light.example"
const fixtureSwitch = "switch.example"
const fixtureSensor = "sensor.example_energy"
const fixturePrivate = "sensor.example_private"
const registryCommand = "config/entity_registry/get_entries"

type fixtureHA struct {
	url           string
	t             *testing.T
	mu            sync.Mutex
	states        map[string]haState
	requests      []string
	writes        int
	failWrite     bool
	blockWrites   bool
	noWS          bool
	stallWS       chan struct{}
	registry      json.RawMessage
	next          chan *fixtureStream
	startupEvents []wsFrame
}

type fixtureStream struct {
	events chan wsFrame
	drop   chan struct{}
}

func newFixtureHA(t *testing.T) *fixtureHA {
	f := &fixtureHA{t: t, states: make(map[string]haState), next: make(chan *fixtureStream, 8)}
	f.registry = json.RawMessage(`{"sensor.example_energy":{"options":{"sensor":{"display_precision":1,"suggested_display_precision":3}}}}`)
	f.set(fixtureLight, "off")
	f.set(fixtureSwitch, "on")
	f.set(fixtureSensor, "12")
	f.set(fixturePrivate, "90")
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	f.url = srv.URL
	return f
}

func (f *fixtureHA) set(id, value string) haState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.setLocked(id, value)
}

func (f *fixtureHA) setLocked(id, value string) haState {
	s := haState{ID: id, Value: value, Updated: time.Now().UTC()}
	s.Context.ID = s.Updated.Format(time.RFC3339Nano)
	f.states[id] = s
	return s
}

func (f *fixtureHA) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	if strings.HasPrefix(r.URL.Path, "/api/") {
		f.requests = append(f.requests, r.Method+" "+r.URL.Path)
	}
	noWS, stallWS, startupEvents := f.noWS, f.stallWS, f.startupEvents
	f.mu.Unlock()
	if r.URL.Path == "/api/websocket" {
		if stallWS != nil {
			<-r.Context().Done()
			select {
			case stallWS <- struct{}{}:
			default:
			}
			return
		}
		if noWS {
			http.NotFound(w, r)
			return
		}
		f.serveWS(w, r, startupEvents)
		return
	}
	if r.Header.Get("Authorization") != "Bearer "+fixtureToken {
		http.Error(w, "fixture body "+fixtureToken, http.StatusUnauthorized)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/api/":
		f.respond(w, map[string]string{"message": "API running."})
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/states/"):
		s, ok := f.states[strings.TrimPrefix(r.URL.Path, "/api/states/")]
		if !ok {
			http.NotFound(w, r)
			return
		}
		f.respond(w, struct {
			haState
			Attributes struct {
				sensorDisplayOptions
				FriendlyName string `json:"friendly_name"`
			} `json:"attributes"`
		}{s, struct {
			sensorDisplayOptions
			FriendlyName string `json:"friendly_name"`
		}{s.Attributes, "untrusted-attribute-" + fixtureToken}})
	case r.Method == http.MethodPost && r.URL.Path == "/api/services/scene/apply":
		var p struct {
			Entities map[string]string `json:"entities"`
		}
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil || p.Entities[fixtureLight] != "off" ||
			p.Entities[fixtureSwitch] != "on" || len(p.Entities) != 2 {
			f.t.Errorf("invalid scene target: %v %v", p, err)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		for id, state := range p.Entities {
			f.setLocked(id, state)
		}
		f.writes++
		f.respond(w, []int{})
	case r.Method == http.MethodPost &&
		(r.URL.Path == "/api/services/light/turn_on" || r.URL.Path == "/api/services/light/turn_off"):
		var p map[string]string
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil || p["entity_id"] != fixtureLight || len(p) != 1 {
			f.t.Errorf("invalid target: %v %v", p, err)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		f.writes++
		if !f.blockWrites {
			f.setLocked(p["entity_id"], strings.TrimPrefix(r.URL.Path, "/api/services/light/turn_"))
		}
		if f.failWrite {
			http.Error(w, "fixture body "+fixtureToken, http.StatusBadGateway)
			return
		}
		f.respond(w, []int{})
	default:
		f.t.Errorf("unplanned request: %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}
}

func (f *fixtureHA) respond(w http.ResponseWriter, v any) {
	if err := json.NewEncoder(w).Encode(v); err != nil {
		f.t.Log("fixture client disconnected before it read response")
	}
}

func (f *fixtureHA) serveWS(w http.ResponseWriter, r *http.Request, startupEvents []wsFrame) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		f.t.Error(err)
		return
	}
	defer conn.CloseNow()
	ctx := f.t.Context()
	if err := wsjson.Write(ctx, conn, map[string]string{"type": "auth_required"}); err != nil {
		return
	}
	var auth map[string]string
	if err := wsjson.Read(ctx, conn, &auth); err != nil {
		return
	}
	if auth["type"] != "auth" || auth["access_token"] != fixtureToken {
		if err := wsjson.Write(ctx, conn, map[string]string{"type": "auth_invalid"}); err != nil {
			f.t.Log("fixture authorization response was interrupted")
		}
		return
	}
	if err := wsjson.Write(ctx, conn, map[string]string{"type": "auth_ok"}); err != nil {
		return
	}
	var sub struct {
		ID    int    `json:"id"`
		Type  string `json:"type"`
		Event string `json:"event_type"`
	}
	if err := wsjson.Read(ctx, conn, &sub); err != nil {
		return
	}
	if sub.Type != "subscribe_events" || sub.Event != "state_changed" {
		f.t.Errorf("invalid subscription: %+v", sub)
		return
	}
	if err := wsjson.Write(ctx, conn, wsFrame{ID: sub.ID, Type: "result", Success: true}); err != nil {
		return
	}
	for _, event := range startupEvents {
		event.ID = sub.ID
		if err := wsjson.Write(ctx, conn, event); err != nil {
			return
		}
	}
	var request struct {
		ID        int      `json:"id"`
		Type      string   `json:"type"`
		EntityIDs []string `json:"entity_ids"`
	}
	if err := wsjson.Read(ctx, conn, &request); err != nil {
		return
	}
	if request.Type != registryCommand || !slices.Equal(request.EntityIDs, []string{fixtureSensor, fixturePrivate}) {
		f.t.Errorf("invalid sensor registry request: %+v", request)
		return
	}
	f.mu.Lock()
	registry := f.registry
	f.mu.Unlock()
	if err := wsjson.Write(ctx, conn, wsFrame{ID: request.ID, Type: "result", Success: registry != nil,
		Result: registry,
	}); err != nil {
		return
	}
	s := &fixtureStream{events: make(chan wsFrame, 8), drop: make(chan struct{})}
	select {
	case f.next <- s:
	case <-ctx.Done():
		return
	}
	for {
		select {
		case event := <-s.events:
			event.ID = sub.ID
			if err := wsjson.Write(ctx, conn, event); err != nil {
				return
			}
		case <-s.drop:
			return
		case <-ctx.Done():
			return
		}
	}
}

func (f *fixtureHA) stream(t *testing.T) *fixtureStream {
	t.Helper()
	select {
	case s := <-f.next:
		return s
	case <-time.After(5 * time.Second):
		t.Fatal("websocket did not subscribe")
		return nil
	}
}

func (s *fixtureStream) send(id string, state *haState) {
	s.events <- fixtureEvent(id, state)
}

func fixtureEvent(id string, state *haState) wsFrame {
	m := wsFrame{Type: "event"}
	m.Event.Type = "state_changed"
	m.Event.Fired = time.Now().UTC()
	m.Event.Data.ID, m.Event.Data.State = id, state
	return m
}

type fixtureHost struct {
	saved         secrets
	failLoad      bool
	statusChanges chan struct{}
}

func (p *fixtureHost) notifyStatus() error {
	select {
	case p.statusChanges <- struct{}{}:
	default:
	}
	return nil
}

func (p *fixtureHost) call(_ context.Context, method string, in, out any) error {
	secret, ok := in.(secrets)
	if !ok || secret.Contribution != extensionID {
		return errors.New("invalid secret request")
	}
	switch method {
	case "connector.secrets.load":
		if p.failLoad {
			return errors.New("fixture load failure")
		}
		*out.(*secrets) = p.saved
	case "connector.secrets.save":
		p.saved = secret
	case "connector.secrets.delete":
		p.saved = secrets{}
	default:
		return errors.New("invalid method")
	}
	return nil
}

func fixtureApp(t *testing.T, host *fixtureHost, endpoint string) *app {
	t.Helper()
	cfg := map[string]string{
		"base_url": endpoint,
		"rooms":    `[{"id":"area-a","label":"区域 A"}]`,
		"entities": `[{"id":"light.example","label":"示例灯","room":"area-a","favorite":true,"share":true,"control":true},
			{"id":"switch.example","label":"示例开关","control":true},{"id":"lock.example","label":"示例锁"}]`,
		"energy_sensors": `[{"id":"sensor.example_energy","label":"用电示例","unit":"kWh","share":true,"snapshot":true,"trend":true},
			{"id":"sensor.example_private","label":"指标 B"}]`,
		"scenes": `[{"label":"示例场景","effects":[{"entity":"light.example","state":"off"},{"entity":"switch.example","state":"on"}]}]`,
	}
	a := newApp(t.Context(), host, t.Log)
	t.Cleanup(a.close)
	callOK(t, a, "initialize", map[string]any{"protocol": 1, "extension": map[string]string{"id": extensionID}, "config": cfg})
	waitUntil(t, func() bool {
		if a.credentials.TryLock() {
			a.credentials.Unlock()
			return true
		}
		return false
	})
	return a
}

func call(t *testing.T, a *app, method string, in any) (any, *rpcError) {
	t.Helper()
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	return a.handle(t.Context(), method, raw)
}

func callOK(t *testing.T, a *app, method string, in any) any {
	t.Helper()
	out, err := call(t, a, method, in)
	if err != nil {
		t.Fatalf("%s: %v", method, err)
	}
	return out
}

func waitUntil(t *testing.T, ok func() bool) {
	t.Helper()
	for until := time.Now().Add(5 * time.Second); time.Now().Before(until); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatal("timed out waiting for condition")
}

func authorizeFixture(t *testing.T, a *app) {
	t.Helper()
	done := callOK(t, a, "connector.login.step", map[string]string{"step": "token", "secret": fixtureToken}).(loginStep)
	if !done.Done {
		t.Fatalf("authorization failed: %+v", done)
	}
}

func readHas(s *session, purpose, text string) bool {
	body, err := s.read(purpose)
	return err == nil && strings.Contains(body.Markdown, text)
}
