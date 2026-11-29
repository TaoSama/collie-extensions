package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRegistrationBindsOnlyAfterPrivateChatProof(t *testing.T) {
	const deviceCode = "fixture-device-code"
	var polls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil || r.Method != http.MethodPost {
			t.Errorf("invalid registration request: method=%s err=%v", r.Method, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var body string
		switch r.Form.Get("action") {
		case "begin":
			if r.Form.Get("archetype") != "PersonalAgent" || r.Form.Get("auth_method") != "client_secret" {
				t.Error("unexpected registration options")
			}
			body = `{"device_code":"fixture-device-code","user_code":"test + code","interval":5,"expires_in":90}`
		case "poll":
			if r.Form.Get("device_code") != deviceCode {
				t.Error("poll did not use the issued device code")
			}
			switch polls.Add(1) {
			case 1:
				w.WriteHeader(http.StatusBadRequest)
				body = `{"error":"authorization_pending"}`
			case 2:
				w.WriteHeader(http.StatusBadRequest)
				body = `{"error":"slow_down"}`
			default:
				body = `{"client_id":"cli_created","client_secret":"` + fakeSecret + `","user_info":{"tenant_brand":"feishu"}}`
			}
		default:
			t.Error("unknown registration action")
			w.WriteHeader(http.StatusBadRequest)
		}
		if _, err := fmt.Fprint(w, body); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	h := &fixtureHost{}
	b := fixtureBot(t, t.TempDir(), "", nil, h, &fixturePlatform{})
	defer b.close()
	b.createApp = true
	b.registrar = appRegistrar{server.URL, server.Client()}

	call := func(params loginParams) loginStep {
		t.Helper()
		step, err := b.login(context.Background(), params)
		if err != nil {
			t.Fatal(err)
		}
		raw, marshalErr := json.Marshal(step)
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		if strings.Contains(string(raw), deviceCode) || strings.Contains(string(raw), fakeSecret) {
			t.Fatal("login step exposed private registration data")
		}
		return step
	}
	step := call(loginParams{})
	link, err := url.Parse(step.URL)
	if err != nil || step.Kind != "qr" || step.Interval != 5 || link.Host != "open.feishu.cn" ||
		link.Query().Get("user_code") != "test + code" {
		t.Fatal("unexpected QR step")
	}
	params := loginParams{Step: step.Step}
	if early := call(params); early.Kind != "qr" || polls.Load() != 0 {
		t.Fatal("polled before the platform interval elapsed")
	}
	for _, want := range []int{5, 10} {
		b.pairing.registration.nextPoll = time.Time{}
		if polled := call(params); polled.Kind != "qr" || polled.Interval != want {
			t.Fatalf("unexpected pending registration step: interval=%d", polled.Interval)
		}
	}
	b.pairing.registration.nextPoll = time.Time{}
	approved := call(params)
	if approved.Kind != "secret" || approved.Label != "一次性配对验证码" || approved.Error != "" {
		t.Fatal("approval did not move to private-chat proof")
	}
	if _, found, err := b.loadCredentials(context.Background()); err != nil || found {
		t.Fatal("saved credentials before private-chat proof")
	}
	proof := loginParams{Step: approved.Step, Secret: b.pairing.code}
	active := pairFinish(t, b, proof, b.pairing.source, "ou_owner", "oc_owner")
	if active.AppID != "cli_created" || active.Binding.Owner != "ou_owner" {
		t.Fatal("private-chat binding did not use the registered application")
	}
	if creds, found, err := b.loadCredentials(context.Background()); err != nil || !found || creds.Secret != fakeSecret {
		t.Fatal("registered credentials were not saved through the node secret interface")
	}
}

func TestDeniedRegistrationOffersManualLogin(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		if _, err := fmt.Fprint(w, `{"error":"access_denied"}`); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	b := fixtureBot(t, t.TempDir(), "", nil, &fixtureHost{}, &fixturePlatform{})
	defer b.close()
	b.registrar = appRegistrar{server.URL, server.Client()}
	start, err := b.login(context.Background(), loginParams{})
	if err != nil {
		t.Fatal(err)
	}
	b.pairing.registration = &registration{deviceCode: "denied"}
	step, err := b.login(context.Background(), loginParams{Step: start.Step})
	if err != nil || step.Kind != "secret" || step.Label != "App ID" || step.Error == "" || b.pairing.registration != nil {
		t.Fatalf("denied registration did not return to manual login: %+v %v", step, err)
	}
}
