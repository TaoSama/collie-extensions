package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestStatusNotificationFrame(t *testing.T) {
	var out bytes.Buffer
	if err := newPeer(&out).notifyStatus(); err != nil {
		t.Fatal(err)
	}
	const expected = `{"params":{"contribution":"homeassistant","scope":"status"},"event":"connector.changed"}` + "\n"
	if out.String() != expected {
		t.Fatalf("notification = %q, want %q", out.String(), expected)
	}
}

func TestSecretLoadFailureNotifiesAndAllowsReauthorization(t *testing.T) {
	f := newFixtureHA(t)
	host := &fixtureHost{failLoad: true, statusChanges: make(chan struct{}, 16)}
	a := fixtureApp(t, host, f.url)
	select {
	case <-host.statusChanges:
	case <-time.After(time.Second):
		t.Fatal("restore did not notify the host")
	}
	status := callOK(t, a, "connector.status", nil).(connectorStatus)
	if status.State != "not_signed_in" || status.Error == "" {
		t.Fatalf("unexpected status after restore failure: %+v", status)
	}
	step := callOK(t, a, "connector.login.step", nil).(loginStep)
	if step.Kind != "secret" {
		t.Fatalf("reauthorization prompt missing: %+v", step)
	}
	authorizeFixture(t, a)
	waitUntil(t, func() bool { return a.session.Load().render().Status == wsReady })
	callOK(t, a, "connector.logout", nil)
	if status := a.status(); status.State != "not_signed_in" || a.loadError.Load() {
		t.Fatalf("unexpected status after logout: %+v", status)
	}
}

func TestSnapshotRefusesUnauthorizedOrUnhealthySession(t *testing.T) {
	a := fixtureApp(t, new(fixtureHost), defaultURL)
	request := map[string]string{"view": viewID, "purpose": "snapshot"}
	check := func(want string) {
		t.Helper()
		out, err := call(t, a, "workbench.read", request)
		if out != nil && out != (readResult{}) || err == nil || err.Code != want || err.Message == "" {
			t.Fatalf("snapshot = %+v, %v, want %s", out, err, want)
		}
	}
	check("not_signed_in")
	s := newSession(t.Context(), a.config, fixtureToken)
	a.session.Store(s)
	check("not_ready")
	s.setStatus(disconnected)
	check("not_ready")
	s.setStatus(restReady)
	s.baselineAt = time.Now().Add(-2 * fallbackFreshness)
	check("not_ready")
	s.setStatus(needsAuth)
	check("not_signed_in")
	if _, err := call(t, a, "workbench.read", map[string]string{"view": viewID, "purpose": "human"}); err != nil {
		t.Fatalf("human summary should still explain connection status: %v", err)
	}
}

func TestInvalidConfigLoginReturnsRPCError(t *testing.T) {
	a := newApp(t.Context(), new(fixtureHost), t.Log)
	t.Cleanup(a.close)
	callOK(t, a, "initialize", map[string]any{
		"protocol":  protocolVersion,
		"extension": map[string]string{"id": extensionID},
		"config":    map[string]string{"base_url": "file:///example"},
	})
	result, err := call(t, a, "connector.login.step", nil)
	if result != nil || err == nil || err.Code != "invalid_params" || err.Message != errConfig.Error() {
		t.Fatalf("invalid configuration login = %+v, %v", result, err)
	}
}

func TestSessionStopsAfterAuthorizationRejection(t *testing.T) {
	for _, tc := range []struct {
		name     string
		path     string
		status   int
		requests int32
	}{
		{"REST probe", "/api/", http.StatusUnauthorized, 2},
		{"REST entity fetch", "/api/states/" + fixtureLight, http.StatusForbidden, 3},
		{"WebSocket upgrade", "/api/websocket", http.StatusUnauthorized, 1},
		{"WebSocket handshake", "/api/websocket", 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				if r.URL.Path == tc.path {
					if tc.status == 0 {
						sendAuthInvalid(t, w, r)
					} else {
						w.WriteHeader(tc.status)
					}
					return
				}
				if r.URL.Path == "/api/" {
					w.WriteHeader(http.StatusOK)
					return
				}
				if r.URL.Path == "/api/websocket" {
					http.NotFound(w, r)
					return
				}
				if err := json.NewEncoder(w).Encode(haState{ID: fixtureLight, Value: "on", Updated: time.Now()}); err != nil {
					t.Error(err)
				}
			}))
			t.Cleanup(server.Close)
			a := fixtureApp(t, new(fixtureHost), server.URL)
			c := a.config
			c.ids = []string{fixtureLight}
			s := newSession(t.Context(), c, fixtureToken)
			t.Cleanup(s.close)
			s.update(haState{ID: fixtureLight, Value: "off", Updated: time.Now().Add(-time.Second)})
			var states []connection
			s.notifyStatus = func() { states = append(states, s.render().Status) }
			done := make(chan struct{})
			go func() {
				defer close(done)
				s.run()
			}()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("session worker did not exit after authorization rejection")
			}
			want := []connection{needsAuth}
			if !reflect.DeepEqual(states, want) || hits.Load() != tc.requests {
				t.Fatalf("status changes %v, requests %d, want %v and %d", states, hits.Load(), want, tc.requests)
			}
			s.update(haState{ID: fixtureLight, Value: "on", Updated: time.Now()})
			if len(s.states) != 0 || len(s.trends) != 0 || !s.updated.IsZero() {
				t.Fatal("unauthorized session retained cached state")
			}
		})
	}
}

func sendAuthInvalid(t *testing.T, w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		t.Error(err)
		return
	}
	defer conn.CloseNow()
	ctx := t.Context()
	if err := wsjson.Write(ctx, conn, map[string]string{"type": "auth_required"}); err != nil {
		t.Error(err)
		return
	}
	var auth map[string]string
	if err := wsjson.Read(ctx, conn, &auth); err != nil {
		t.Error(err)
		return
	}
	if err := wsjson.Write(ctx, conn, map[string]string{"type": "auth_invalid"}); err != nil {
		t.Error(err)
	}
}

func TestBaselinePreservesNewerConcurrentReadback(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(map[bool]string{false: "older response", true: "missing response"}[missing], func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})
			stale := haState{ID: fixtureLight, Value: "off", Updated: time.Now().UTC()}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/" {
					w.WriteHeader(http.StatusOK)
					return
				}
				close(started)
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
				if missing {
					http.NotFound(w, r)
					return
				}
				if err := json.NewEncoder(w).Encode(stale); err != nil {
					t.Error(err)
				}
			}))
			t.Cleanup(server.Close)
			a := fixtureApp(t, new(fixtureHost), server.URL)
			c := a.config
			c.ids = []string{fixtureLight}
			s := newSession(t.Context(), c, fixtureToken)
			t.Cleanup(s.close)
			done := make(chan error, 1)
			go func() { done <- s.baseline(restReady) }()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("baseline did not start its entity request")
			}
			fresh := haState{ID: fixtureLight, Value: "on", Updated: stale.Updated.Add(time.Second)}
			s.update(fresh)
			close(release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if got := s.states[fixtureLight]; got != fresh {
				t.Fatalf("baseline rolled state back: got %+v, want %+v", got, fresh)
			}
		})
	}
}
