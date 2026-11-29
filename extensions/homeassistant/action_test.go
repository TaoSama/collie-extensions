package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestActionChecksRevisionsAndDeduplicates(t *testing.T) {
	f := newFixtureHA(t)
	a := fixtureApp(t, new(fixtureHost), f.url)
	authorizeFixture(t, a)
	waitUntil(t, func() bool { return a.status().State == "ok" })
	for _, denied := range []string{"lock.example", "scene-91", "device-2-on", "device-00-on"} {
		req := actionRequest{View: viewID, Phase: "prepare", Action: denied, OperationID: "denied"}
		if _, err := call(t, a, "workbench.action", req); err == nil || err.Code != "forbidden" {
			t.Fatalf("%q was accepted: %v", denied, err)
		}
	}
	if _, err := call(t, a, "connector.actions.do", map[string]string{"name": "turn_on"}); err == nil || err.Code != "unknown_method" {
		t.Fatalf("unexpected actions method: %v", err)
	}
	for _, key := range []string{"url", "service", "params"} {
		raw := map[string]string{"view": viewID, "phase": "prepare", "action": "device-0-on", "operation_id": "extra", key: "unexpected"}
		if _, err := call(t, a, "workbench.action", raw); err == nil || err.Code != "invalid_params" {
			t.Fatalf("accepted arbitrary %s: %v", key, err)
		}
	}
	req := actionRequest{View: viewID, Phase: "execute", Action: "device-0-on", OperationID: "forged", Expected: "abc"}
	if _, err := call(t, a, "workbench.action", req); err == nil || err.Code != "conflict" {
		t.Fatalf("unexpected execution without prepare: %v", err)
	}
	prep := func(id, action string) (actionRequest, preview) {
		t.Helper()
		req := actionRequest{View: viewID, Phase: "prepare", Action: action, OperationID: id}
		p := callOK(t, a, "workbench.action", req).(preview)
		req.Phase, req.Expected = "execute", p.Expected
		return req, p
	}
	expectWrites := func(want int) {
		t.Helper()
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.writes != want {
			t.Fatalf("got %d writes, want %d", f.writes, want)
		}
	}
	req, p := prep("state-changed", "device-0-on")
	if !strings.Contains(p.Detail, "示例灯：关闭 → 开启") || len(p.Expected) != 64 {
		t.Fatalf("invalid preview: %+v", p)
	}
	f.set(fixtureLight, "on")
	f.set(fixtureLight, "off")
	if _, err := call(t, a, "workbench.action", req); err == nil || err.Code != "conflict" {
		t.Fatalf("stale precondition was accepted: %v", err)
	}
	expectWrites(0)

	req, _ = prep("correct", "device-0-on")
	result := callOK(t, a, "workbench.action", req).(actionResult)
	if result.Message != "示例灯 · 开启" || callOK(t, a, "workbench.action", req) != result {
		t.Fatalf("inconsistent readback or duplicate receipt: %+v", result)
	}
	expectWrites(1)

	f.set(fixtureSwitch, "off")
	req, p = prep("scene", "scene-0")
	if !strings.Contains(p.Detail, "示例灯：开启 → 关闭") || !strings.Contains(p.Detail, "示例开关：关闭 → 开启") {
		t.Fatalf("scene does not list actual effects: %+v", p)
	}
	callOK(t, a, "workbench.action", req)
	expectWrites(2)

	req, _ = prep("lost-result", "device-0-on")
	f.mu.Lock()
	f.failWrite = true
	f.mu.Unlock()
	for range 2 {
		if _, err := call(t, a, "workbench.action", req); err == nil || err.Code != "uncertain" ||
			strings.Contains(err.Message, fixtureToken) {
			t.Fatalf("expected redacted uncertainty: %v", err)
		}
	}
	expectWrites(3)

	req, _ = prep("stale-ticket", "device-0-off")
	a.credentials.Lock()
	a.operations[req.OperationID].deadline = time.Now().Add(-time.Second)
	a.credentials.Unlock()
	if _, err := call(t, a, "workbench.action", req); err == nil || err.Code != "conflict" {
		t.Fatalf("expired request executed: %v", err)
	}
	expectWrites(3)
}

func TestActionRequiresReadback(t *testing.T) {
	f := newFixtureHA(t)
	f.blockWrites = true
	a := fixtureApp(t, new(fixtureHost), f.url)
	a.waitForReadback = func(context.Context) bool { return false }
	authorizeFixture(t, a)
	waitUntil(t, func() bool { return a.status().State == "ok" })
	req := actionRequest{View: viewID, Phase: "prepare", Action: "device-0-on", OperationID: "no-change"}
	p := callOK(t, a, "workbench.action", req).(preview)
	req.Phase, req.Expected = "execute", p.Expected
	for range 2 {
		if _, err := call(t, a, "workbench.action", req); err == nil || err.Code != "uncertain" {
			t.Fatalf("unobserved state was reported as success: %v", err)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.writes != 1 {
		t.Fatalf("uncertain outcome caused %d writes", f.writes)
	}
}

func TestConfigRejectsUnsafeControls(t *testing.T) {
	for _, domain := range []string{"lock", "cover", "alarm_control_panel", "camera", "script", "automation", "scene"} {
		cfg, err := json.Marshal(map[string]string{"entities": `[{"id":"` + domain + `.example","label":"Example","control":true}]`})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := parseConfig(cfg); err == nil {
			t.Fatalf("control enabled for %s", domain)
		}
	}
	for _, raw := range []string{
		`{"scenes":"[{\"label\":\"Example\",\"effects\":[{\"entity\":\"light.example\",\"state\":\"on\"}]}]"}`,
		`{"entities":"[{\"id\":\"light.example\",\"label\":\"Example\",\"room\":\"missing\"}]"}`,
		`{"energy_sensors":"[{\"id\":\"person.example\",\"label\":\"Example\",\"snapshot\":true}]"}`,
		`{"entities":"[{\"id\":\"light.example\",\"label\":\"Example\",\"url\":\"https://example.test\"}]"}`,
	} {
		if _, err := parseConfig(json.RawMessage(raw)); err == nil {
			t.Fatalf("accepted invalid configuration: %s", raw)
		}
	}
	for _, value := range []string{"http://example.test", "https://user:pass@example.test", "https://example.test/path", "https://example.test/?token=example", "file:///dev/null"} {
		if _, err := parseBaseURL(value); err == nil {
			t.Fatalf("accepted unsafe origin: %s", value)
		}
	}
}

func TestAuthorizationNeverFollowsRedirects(t *testing.T) {
	var hits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	a := fixtureApp(t, new(fixtureHost), redirect.URL)
	step := callOK(t, a, "connector.login.step", map[string]string{"step": "token", "secret": fixtureToken}).(loginStep)
	if step.Error == "" || step.Done || hits.Load() != 0 || strings.Contains(step.Error, fixtureToken) {
		t.Fatalf("unexpected redirect handling: %+v (%d requests)", step, hits.Load())
	}
}
