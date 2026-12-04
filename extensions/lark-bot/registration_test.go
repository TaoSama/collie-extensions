package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRegistrationBindsOnlyAfterPrivateChatProof(t *testing.T) {
	const deviceCode = "fixture-device-code"
	var polls atomic.Int32
	b := fixtureBot(t, t.TempDir(), "", nil, &fixtureHost{}, &fixturePlatform{})
	defer b.close()
	b.createApp = true
	serveRegistration(t, b, func(form url.Values) (int, any) {
		switch form.Get("action") {
		case "begin":
			if form.Get("archetype") != "PersonalAgent" || form.Get("auth_method") != "client_secret" {
				t.Error("unexpected registration options")
			}
			return http.StatusOK, map[string]any{
				"device_code": deviceCode, "user_code": "test + code", "interval": 5, "expires_in": 90,
			}
		case "poll":
			if form.Get("device_code") != deviceCode {
				t.Error("poll did not use the issued device code")
			}
			switch polls.Add(1) {
			case 1:
				return http.StatusBadRequest, map[string]string{"error": "authorization_pending"}
			case 2:
				return http.StatusBadRequest, map[string]string{"error": "slow_down"}
			default:
				return http.StatusOK, map[string]any{
					"client_id": "cli_created", "client_secret": fakeSecret,
					"user_info": map[string]string{"tenant_brand": "feishu"},
				}
			}
		default:
			t.Error("unknown registration action")
			return http.StatusBadRequest, nil
		}
	})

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
	const hostedAvatar = "https://collie.example.com/registration-avatar/fixture/avatar.jpg"
	b.signupAvatar = "https://example.com/advanced.jpg"
	step := call(loginParams{AvatarURL: hostedAvatar})
	link, err := url.Parse(step.URL)
	if err != nil || step.Kind != "qr" || step.Interval != 5 || link.Host != "open.feishu.cn" ||
		link.Query().Get("user_code") != "test + code" || link.Query().Get("avatar") != hostedAvatar ||
		step.RegistrationTTL != 90 || step.RegistrationComplete {
		t.Fatal("unexpected QR step")
	}
	params := loginParams{Step: step.Step}
	if early := call(params); early.Kind != "qr" || polls.Load() != 0 {
		t.Fatal("polled before the platform interval elapsed")
	}
	for _, want := range []int{5, 10} {
		allowRegistrationPoll(b)
		if polled := call(params); polled.Kind != "qr" || polled.Interval != want {
			t.Fatalf("unexpected pending registration step: interval=%d", polled.Interval)
		}
	}
	allowRegistrationPoll(b)
	created := call(params)
	if !created.RegistrationComplete || created.URL != "" || created.Interval != 1 || b.pairing.target != nil {
		t.Fatal("temporary avatar was not released before preparing the binding")
	}
	allowRegistrationPoll(b)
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

func TestRegistrationPollRetriesAndPreservesAppIDOnFallback(t *testing.T) {
	var polls atomic.Int32
	b := fixtureBot(t, t.TempDir(), "", nil, &fixtureHost{}, &fixturePlatform{})
	defer b.close()
	serveRegistration(t, b, func(form url.Values) (int, any) {
		if form.Get("action") != "poll" {
			t.Error("unexpected registration action")
			return http.StatusBadRequest, nil
		}
		switch polls.Add(1) {
		case 1:
			return http.StatusServiceUnavailable, map[string]string{}
		case 2:
			return http.StatusOK, map[string]string{"client_id": "cli_created"}
		case 3:
			return http.StatusOK, map[string]string{"client_id": "cli_created", "client_secret": " "}
		default:
			t.Error("unexpected registration poll")
			return http.StatusBadRequest, nil
		}
	})
	start, err := b.login(context.Background(), loginParams{})
	if err != nil {
		t.Fatal(err)
	}
	p := b.pairing
	b.mu.Lock()
	p.registration = &registration{deviceCode: "fixture", interval: maxPollSeconds - 1}
	b.mu.Unlock()

	poll := func() loginStep {
		t.Helper()
		allowRegistrationPoll(b)
		step, err := b.login(context.Background(), loginParams{Step: start.Step})
		if err != nil {
			t.Fatal(err)
		}
		return step
	}

	step := poll()
	if step.Kind != "qr" || step.Interval != maxPollSeconds || !strings.Contains(step.Error, "稍后自动重试") {
		t.Fatalf("transient platform failure did not schedule a retry: %+v", step)
	}
	step = poll()
	if step.Kind != "qr" || step.Error != "" || step.RegistrationComplete || p.appID != "cli_created" {
		t.Fatalf("partial registration did not retain the issued App ID: %+v", step)
	}
	step = poll()
	if step.Kind != "secret" || step.Label != "App Secret" || !strings.Contains(step.Error, "应用凭证无效") || p.registration != nil {
		t.Fatalf("invalid credentials did not return to manual pairing: %+v", step)
	}
}

func TestDeniedRegistrationOffersManualLogin(t *testing.T) {
	b := fixtureBot(t, t.TempDir(), "", nil, &fixtureHost{}, &fixturePlatform{})
	defer b.close()
	serveRegistration(t, b, func(form url.Values) (int, any) {
		if form.Get("action") != "poll" {
			t.Error("unexpected registration action")
		}
		return http.StatusBadRequest, map[string]string{"error": "access_denied"}
	})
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

func TestExpiredRegistrationRetainsAppIDAndClearsSecrets(t *testing.T) {
	b := fixtureBot(t, t.TempDir(), "", nil, &fixtureHost{}, &fixturePlatform{})
	defer b.close()
	for _, appID := range []string{"", "cli_created"} {
		b.mu.Lock()
		b.pairing = &pairing{
			step: "scan", appID: appID, expires: time.Now().Add(-time.Minute),
			registration: &registration{deviceCode: "fixture", secret: fakeSecret},
		}
		b.mu.Unlock()
		b.expirePairing()
		step, err := b.login(context.Background(), loginParams{Step: "scan"})
		wantLabel := "App ID"
		if appID != "" {
			wantLabel = "App Secret"
		}
		if err != nil || step.Label != wantLabel || !strings.Contains(step.Error, "过期") {
			t.Fatalf("expired registration failed to offer manual credentials: %+v %v", step, err)
		}
		b.mu.RLock()
		appPreserved := b.pairing.appID == appID && b.pairing.registration == nil
		b.mu.RUnlock()
		if !appPreserved {
			t.Fatal("expired registration lost its App ID or retained sensitive registration state")
		}
	}
}

func TestCreateModeReusesActiveApplication(t *testing.T) {
	b := fixtureBot(t, t.TempDir(), "", nil, &fixtureHost{}, &fixturePlatform{})
	defer b.close()
	proof, ep := pairStart(t, b, "cli_fixture")
	pairFinish(t, b, proof, ep, "ou_owner", "oc_owner")
	b.createApp = true

	step, err := b.login(context.Background(), loginParams{})
	if err != nil || step.Label != "App Secret" || b.pairing.appID != "cli_fixture" {
		t.Fatalf("did not reuse existing application: %+v %v", step, err)
	}
}

func TestRegistrationLogsSafeFailureDiagnostics(t *testing.T) {
	var logs bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(previous)

	logRegistrationFailure("begin", registrationResponse{Error: "tenant_forbidden", Secret: fakeSecret}, fmt.Errorf("HTTP %d", http.StatusForbidden))
	logRegistrationFailure("poll", registrationResponse{Error: "fixture_secret", Secret: "fixture_secret"}, registrationTransportError(&url.Error{
		Op: "Post", URL: "https://example.test/" + fakeSecret, Err: fmt.Errorf("redirect to %s", fakeSecret),
	}))
	result := logs.String()
	for _, want := range []string{"begin", "tenant_forbidden", "HTTP 403", "poll", "invalid_error_code", "transport error"} {
		if !strings.Contains(result, want) {
			t.Fatalf("missing safe diagnostic %q", want)
		}
	}
	for _, secret := range []string{fakeSecret, "fixture_secret"} {
		if strings.Contains(result, secret) {
			t.Fatal("diagnostic included secret data")
		}
	}
}

func TestExistingAppLoginIgnoresSignupAvatar(t *testing.T) {
	b := fixtureBot(t, t.TempDir(), "cli_existing", nil, &fixtureHost{}, &fixturePlatform{})
	defer b.close()
	step, err := b.login(context.Background(), loginParams{AvatarURL: "https://collie.example.com/registration-avatar/fixture/avatar.jpg"})
	if err != nil || step.Kind != "secret" || step.Label != "App Secret" || b.pairing.registration != nil {
		t.Fatalf("existing app did not proceed to its usual secret step: %+v %v", step, err)
	}
}
