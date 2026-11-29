package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func startRegisteredOwner(t *testing.T, b *bot) loginParams {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch r.Form.Get("action") {
		case "begin":
			httpJSON(t, w, map[string]string{"device_code": "fixture", "user_code": "public-fixture"})
		case "poll":
			httpJSON(t, w, map[string]any{
				"client_id": "cli_created", "client_secret": fakeSecret,
				"user_info": map[string]string{"open_id": "ou_owner", "tenant_brand": "feishu"},
			})
		default:
			t.Error("unexpected registration action")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	b.createApp = true
	b.registrar = appRegistrar{server.URL, server.Client()}
	login, err := b.login(context.Background(), loginParams{})
	if err != nil || login.Kind != "qr" {
		t.Fatalf("could not start QR login: %+v %v", login, err)
	}
	b.pairing.registration.nextPoll = time.Time{}
	return loginParams{Step: login.Step}
}

func TestRegistrationAutomaticallyBindsVerifiedCreator(t *testing.T) {
	dir := t.TempDir()
	host, platform := &fixtureHost{}, &fixturePlatform{creator: "ou_owner"}
	b := fixtureBot(t, dir, "", []string{capDecision}, host, platform)
	t.Cleanup(func() { b.close() })

	poll := startRegisteredOwner(t, b)
	login, err := b.login(context.Background(), poll)
	if err != nil || !login.Done || login.Kind == "secret" || b.pairing != nil {
		t.Fatalf("verified creator was not signed in directly: %+v %v", login, err)
	}
	active := b.current()
	if active == nil || active.Binding.Owner != "ou_owner" || active.OwnerChat != "" || active.Tenant != "" {
		t.Fatal("unexpected registered binding")
	}
	creds, found, loadErr := b.loadCredentials(context.Background())
	if loadErr != nil || !found || creds.Secret != fakeSecret || !creds.RegisteredOwner || creds.OwnerChat != "" {
		t.Fatal("proven binding and credentials were not saved without a chat ID")
	}
	waitFor(t, func() bool {
		status := b.status()
		return status.State == "ok" && strings.Contains(status.Detail["phase"].(string), "等待主人首条私聊")
	})

	// Restart before the first DM and keep the same authenticated owner.
	b.close()
	b = fixtureBot(t, dir, "", []string{capDecision}, host, platform)
	active = b.current()
	if active == nil || active.Binding.ID != creds.Binding.ID || active.OwnerChat != "" {
		t.Fatal("pending personal route did not survive restart")
	}
	event := func(kind, chat, id, sender string, at time.Time) {
		t.Helper()
		if err := b.onMessage(active.endpoint, imEvent(active.AppID, kind, chat, id, sender, "普通消息", at)); err != nil {
			t.Fatal(err)
		}
	}
	event("p2p", "oc_stranger", "om_stranger", "ou_stranger", time.Now())
	event("group", "oc_group", "om_group", "ou_owner", time.Now())
	event("p2p", "oc_old", "om_old", "ou_owner", active.PairedAt.Add(-time.Second))
	if b.current().OwnerChat != "" {
		t.Fatal("an unrelated event established the owner route")
	}
	req := sendRequest{Ref: "fixture", Chat: active.Binding.ID + "/oc_stranger", Kind: "answer", Text: "test"}
	if _, err := b.validateRoute(req, active); err == nil {
		t.Fatal("an unknown chat was available before routing")
	}

	event("p2p", "oc_owner", "om_owner", "ou_owner", time.Now())
	b.deliverInbox()
	host.mu.Lock()
	received := append([]message(nil), host.received...)
	host.mu.Unlock()
	if len(received) != 1 || received[0].Text != "普通消息" ||
		received[0].ChatID != active.Binding.ID+"/oc_owner" || received[0].Owner == nil || !*received[0].Owner {
		t.Fatalf("expected only the authenticated creator's ordinary DM, got %d messages", len(received))
	}

	b.close()
	b = fixtureBot(t, dir, "", []string{capDecision}, host, platform)
	active = b.current()
	if active == nil || active.OwnerChat != "oc_owner" || active.Tenant != "tenant_fixture" || active.OwnerTenant != "tenant_fixture" {
		t.Fatal("verified owner route did not survive restart")
	}
	event("p2p", "oc_second", "om_second", "ou_owner", time.Now())
	if queued, err := records[inboundRecord](b.store, bucketInbox); err != nil || len(queued) != 0 {
		t.Fatal("a different chat could replace the established owner route")
	}
}

func TestRegistrationFallsBackWhenCreatorCannotBeVerified(t *testing.T) {
	for _, tc := range []struct {
		name, owner string
		err         error
	}{
		{name: "different creator", owner: "ou_different"},
		{name: "lookup unavailable", err: errors.New("fixture unavailable")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := fixtureBot(t, t.TempDir(), "", nil, &fixtureHost{}, &fixturePlatform{creator: tc.owner, creatorErr: tc.err})
			defer b.close()
			step, err := b.login(context.Background(), startRegisteredOwner(t, b))
			if err != nil || step.Done || step.Kind != "secret" || step.Label != "一次性配对验证码" || b.current() != nil {
				t.Fatalf("login did not require the existing proof: %+v %v", step, err)
			}
			if _, found, loadErr := b.loadCredentials(context.Background()); loadErr != nil || found {
				t.Fatal("unverified creator was persisted")
			}
			pairFinish(t, b, loginParams{Step: step.Step, Secret: b.pairing.code}, b.pairing.source, "ou_owner", "oc_owner")
		})
	}
}

func TestRegistrationRetriesSavingWithoutStartingAnotherApplication(t *testing.T) {
	host := &fixtureHost{failSave: true}
	b := fixtureBot(t, t.TempDir(), "", nil, host, &fixturePlatform{creator: "ou_owner"})
	defer b.close()
	poll := startRegisteredOwner(t, b)
	step, err := b.login(context.Background(), poll)
	if err != nil || step.Kind != "qr" || step.Error == "" || b.current() != nil || b.pairing == nil || b.pairing.target == nil || b.pairing.target.online.Load() {
		t.Fatalf("registration did not stay retryable after save failure: %+v %v", step, err)
	}
	target := b.pairing.target
	host.mu.Lock()
	host.failSave = false
	host.mu.Unlock()
	b.pairing.registration.nextPoll = time.Time{}
	step, err = b.login(context.Background(), poll)
	if err != nil || !step.Done || b.current().endpoint != target {
		t.Fatalf("save retry did not reuse the existing endpoint: %+v %v", step, err)
	}
	if raw, err := json.Marshal(step); err != nil || strings.Contains(string(raw), fakeSecret) || strings.Contains(string(raw), "ou_owner") {
		t.Fatal("login result exposed stored credentials or the creator ID")
	}
}
