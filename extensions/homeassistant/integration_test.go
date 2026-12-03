package main

import (
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestLoginStorageAndOriginBinding(t *testing.T) {
	f := newFixtureHA(t)
	host := new(fixtureHost)
	a := fixtureApp(t, host, f.url)
	start := callOK(t, a, "connector.login.step", nil).(loginStep)
	if start.Kind != "secret" || start.Step != "token" {
		t.Fatalf("bad login prompt: %+v", start)
	}
	bad := callOK(t, a, "connector.login.step", map[string]string{"step": "token", "secret": "bad-token"}).(loginStep)
	if bad.Error == "" || bad.Done || strings.Contains(bad.Error, fixtureToken) || host.saved.Data != "" {
		t.Fatalf("invalid login handling: %+v", bad)
	}
	authorizeFixture(t, a)
	blob, err := base64.StdEncoding.DecodeString(host.saved.Data)
	var stored authorization
	if err != nil || json.Unmarshal(blob, &stored) != nil || stored.Origin != f.url || stored.Token != fixtureToken {
		t.Fatal("authorization record missing")
	}
	restored := fixtureApp(t, host, f.url)
	waitUntil(t, func() bool { return restored.status().State == "ok" })
	other := newFixtureHA(t)
	changed := fixtureApp(t, host, other.url)
	if changed.session.Load() != nil || changed.status().State != "not_signed_in" {
		t.Fatal("saved secret was reused for another origin")
	}
	other.mu.Lock()
	requests := len(other.requests)
	other.mu.Unlock()
	if requests != 0 {
		t.Fatal("changed origin received unexpected network requests")
	}
	callOK(t, restored, "connector.logout", nil)
	if host.saved.Data != "" || restored.session.Load() != nil {
		t.Fatal("logout did not remove credentials")
	}
}

func TestWebSocketAllowlistReconnectAndSnapshots(t *testing.T) {
	f := newFixtureHA(t)
	a := fixtureApp(t, new(fixtureHost), f.url)
	authorizeFixture(t, a)
	stream := f.stream(t)
	s := a.session.Load()
	waitUntil(t, func() bool { return s.render().Status == wsReady })
	unsolicited := f.set("sensor.unlisted", fixtureToken)
	stream.send(unsolicited.ID, &unsolicited)
	oldSample := f.set(fixtureSensor, "13.500001")
	stream.send(fixtureSensor, &oldSample)
	waitUntil(t, func() bool { return readHas(s, "snapshot", "13.5 kWh") })
	older := oldSample
	older.Value = "1000"
	older.Updated = older.Updated.Add(-time.Second)
	stream.send(fixtureSensor, &older)
	latest := f.set(fixtureSensor, "14")
	stream.send(fixtureSensor, &latest)
	waitUntil(t, func() bool { return readHas(s, "snapshot", "14.0 kWh") })
	v := callOK(t, a, "workbench.render", map[string]string{"view": viewID}).(view)
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{fixtureToken, "untrusted-attribute", fixtureLight, "sensor.unlisted", "1000"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("unexpected value in projection: %q", forbidden)
		}
	}
	if !strings.Contains(string(raw), `"value":"14.0 kWh"`) ||
		!strings.Contains(string(raw), `"trend":[12,13.500001,14]`) ||
		!strings.Contains(string(raw), "区域 A") || !strings.Contains(string(raw), noData) {
		t.Fatalf("missing view contents: %s", raw)
	}
	for _, purpose := range []string{"agent", "human", "snapshot"} {
		r := callOK(t, a, "workbench.read", map[string]string{"view": viewID, "purpose": purpose}).(readResult)
		if r.DataAt.IsZero() || !strings.Contains(r.Markdown, "用电示例") ||
			strings.Contains(r.Markdown, "指标 B") || strings.Contains(r.Markdown, fixtureToken) ||
			(strings.Contains(r.Markdown, "示例灯") != (purpose != "snapshot")) {
			t.Fatalf("bad %s projection: %+v", purpose, r)
		}
	}
	f.mu.Lock()
	f.noWS = true
	f.mu.Unlock()
	f.set(fixtureLight, "on")
	close(stream.drop)
	waitUntil(t, func() bool {
		return s.render().Status == restReady && readHas(s, "agent", "开启")
	})
	f.mu.Lock()
	f.registry = json.RawMessage(`{
		"sensor.example_energy":{"options":{"sensor":{"display_precision":2}}},
		"sensor.example_private":null,
		"sensor.unlisted":{"options":{"sensor":{"display_precision":3}}}
	}`)
	f.noWS = false
	f.mu.Unlock()
	f.set(fixtureSensor, "16")
	stream = f.stream(t)
	waitUntil(t, func() bool {
		return s.render().Status == wsReady && readHas(s, "snapshot", "16.00 kWh")
	})
	s.mu.RLock()
	_, unlisted := s.sensorRegistry["sensor.unlisted"]
	privateOptions := s.sensorRegistry[fixturePrivate].Options.Sensor
	s.mu.RUnlock()
	if unlisted || privateOptions.Display != nil || privateOptions.Suggested != nil {
		t.Fatal("unexpected precision from null or unlisted registry entry")
	}
	stream.send(fixtureSensor, nil)
	waitUntil(t, func() bool { body, err := s.read("snapshot"); return err == nil && body.Markdown == "" })
	f.mu.Lock()
	defer f.mu.Unlock()
	if slices.Contains(f.requests, "GET /api/states") || slices.Contains(f.requests, "GET /api/states/sensor.unlisted") {
		t.Fatalf("non-whitelist fetch: %v", f.requests)
	}
}

func TestWebSocketContinuesAfterRegistryRejection(t *testing.T) {
	f := newFixtureHA(t)
	f.mu.Lock()
	f.registry = nil
	f.mu.Unlock()
	a := fixtureApp(t, new(fixtureHost), f.url)
	authorizeFixture(t, a)
	stream := f.stream(t)
	sample := f.set(fixtureSensor, "24.700001")
	stream.send(fixtureSensor, &sample)
	s := a.session.Load()
	waitUntil(t, func() bool {
		return s.render().Status == wsReady && readHas(s, "snapshot", "24.7 kWh")
	})
}
