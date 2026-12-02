package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type scopedFixtureHost struct {
	fixtureHost
	secrets    map[string]secretBlob
	failLoadID string
}

func (h *scopedFixtureHost) Call(ctx context.Context, method string, req, out any) error {
	var id string
	switch v := req.(type) {
	case contribution:
		id = v.Contribution
	case secretBlob:
		id = v.Contribution
	}
	if !strings.HasPrefix(id, extensionID+":") {
		return h.fixtureHost.Call(ctx, method, req, out)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	switch method {
	case "connector.secrets.load":
		if id == h.failLoadID {
			return errors.New("fixture load failed")
		}
		*out.(*secretBlob) = h.secrets[id]
	case "connector.secrets.save":
		h.secrets[id] = req.(secretBlob)
	case "connector.secrets.delete":
		delete(h.secrets, id)
	}
	return nil
}

type profileFixture struct {
	platform
	info botInfo
}

func (f profileFixture) botInfo(ctx context.Context) (botInfo, error) {
	_, err := f.platform.identity(ctx)
	return f.info, err
}

type multiFixtureFactory map[string]*fixturePlatform

func (m multiFixtureFactory) open(app, secret string) platform {
	return profileFixture{m[app].open(app, secret), botInfo{
		OpenID: "ou_robot_" + app, Name: "机器人 " + app, AvatarURL: "https://sf3-cn.feishucdn.com/" + app + ".png",
	}}
}

func startBotManager(t *testing.T, h host, factory platformFactory, dir string, multi bool) *botManager {
	t.Helper()
	m := newBotManager(h, factory)
	var p initParams
	p.Protocol, p.Extension.ID, p.Extension.DataDir = 1, extensionID, dir
	if multi {
		p.Host.Capabilities = []string{capMultiBot, capDecision}
	}
	if _, err := m.initialize(p); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		bots := m.snapshot()
		for _, b := range bots {
			b.mu.RLock()
			restoring := b.restoring
			b.mu.RUnlock()
			if restoring {
				return false
			}
		}
		return true
	})
	return m
}

func managerCall(t *testing.T, m *botManager, method string, params any) (any, *rpcError) {
	t.Helper()
	raw, err := json.Marshal(params)
	if err != nil {
		t.Fatal(err)
	}
	return m.handle(context.Background(), method, raw)
}

func TestBotProfileUpdateValidation(t *testing.T) {
	single := startBotManager(t, &fixtureHost{}, &fixturePlatform{}, t.TempDir(), false)
	defer single.close()
	multi := startBotManager(t, &fixtureHost{}, &fixturePlatform{}, t.TempDir(), true)
	defer multi.close()
	// A retiring slot can still be found before it is deleted from the registry.
	multi.mu.Lock()
	multi.bots["removed"] = &managedBot{removed: true}
	multi.mu.Unlock()

	oversized, err := json.Marshal(botProfileUpdate{Avatar: make([]byte, maxProfileAvatarBytes+1)})
	if err != nil {
		t.Fatal(err)
	}
	const (
		badParams      = "无效的请求参数"
		noContribution = "未知扩展接入项"
		missingTarget  = "该机器人已移除或未完成接入"
	)
	for _, tc := range []struct {
		name, raw, code, message string
		manager                  *botManager
	}{
		{"single/bad contribution before bad avatar", `{"contribution":"wrong","avatar":"?"}`, "no_contribution", noContribution, single},
		{"multi/bad contribution before bad avatar", `{"contribution":"wrong","avatar":"?"}`, "no_contribution", noContribution, multi},
		{"multi/invalid bot ID before bad avatar", `{"bot_id":"bad/route","avatar":"?"}`, "invalid_params", "无效的机器人标识", multi},
		{"multi/missing bot before bad avatar", `{"avatar":"?","bot_id":"missing"}`, "not_signed_in", missingTarget, multi},
		{"multi/removed bot before bad avatar", `{"avatar":"?","bot_id":"removed"}`, "not_signed_in", missingTarget, multi},
		{"multi/non-string bot ID and bad avatar", `{"avatar":"?","bot_id":3}`, "invalid_params", badParams, multi},
		{"single/ignores bot ID", `{"name":"name","bot_id":3}`, "not_signed_in", "请先登录飞书机器人", single},
		{"multi/omitted bot ID uses default", `{"name":"name"}`, "not_signed_in", "请先登录飞书机器人", multi},
		{"multi/invalid base64", `{"avatar":"?"}`, "invalid_params", badParams, multi},
		{"multi/invalid image", `{"avatar":"AA=="}`, "invalid_params", "请选择宽高均大于 240 像素的 PNG 或 JPEG 图片", multi},
		{"single/ignores malformed bot ID on fallback", `{"avatar":"?","bot_id":3,"contribution":"wrong"}`, "no_contribution", noContribution, single},
		{"single/malformed contribution takes precedence", `{"name":"name","contribution":3}`, "invalid_params", badParams, single},
		{"multi/valid contribution and name reach the default bot", `{"contribution":"lark-bot","name":"name"}`, "not_signed_in", "请先登录飞书机器人", multi},
		{"single/invalid base64", `{"avatar":"?"}`, "invalid_params", badParams, single},
		{"single/null params", `null`, "invalid_params", "请填写机器人名称或选择头像", single},
		{"multi/malformed JSON", `{`, "invalid_params", badParams, multi},
		{"multi/missing fields", `{}`, "invalid_params", "请填写机器人名称或选择头像", multi},
		{"multi/oversized avatar", string(oversized), "invalid_params", "头像不能超过 2 MiB", multi},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.manager.handle(context.Background(), "connector.bot_profile.update", json.RawMessage(tc.raw))
			if err == nil || err.Code != tc.code || err.Message != tc.message {
				t.Fatalf("got %#v, want %s: %s", err, tc.code, tc.message)
			}
		})
	}
}

func managedFixturePair(t *testing.T, m *botManager, id, app, owner, chat string, config *botConfig) *session {
	t.Helper()
	got, err := managerCall(t, m, "connector.login.step", loginParams{BotID: id, Config: config})
	if err != nil || got.(loginStep).Label != "App Secret" {
		t.Fatalf("setup: %+v %v", got, err)
	}
	step := got.(loginStep)
	got, err = managerCall(t, m, "connector.login.step", loginParams{BotID: id, Step: step.Step, Secret: fakeSecret})
	if err != nil || got.(loginStep).Label != "一次性配对验证码" {
		t.Fatalf("credentials: %+v %v", got, err)
	}
	b, err := m.find(id, false)
	if err != nil {
		t.Fatal(err)
	}
	b.mu.RLock()
	proof, ep := b.pairing.code, b.pairing.source
	b.mu.RUnlock()
	event := imEvent(app, "p2p", chat, "om_proof", owner, pairPrefix+proof, time.Now())
	if err := b.onMessage(ep, event); err != nil {
		t.Fatal(err)
	}
	got, err = managerCall(t, m, "connector.login.step", loginParams{BotID: id, Step: step.Step, Secret: proof})
	if err != nil || !got.(loginStep).Done {
		t.Fatalf("verify: %+v %v", got, err)
	}
	return b.current()
}

func listFixtureBots(t *testing.T, m *botManager) []botEntry {
	t.Helper()
	out, err := managerCall(t, m, "connector.status", nil)
	if err != nil {
		t.Fatal(err)
	}
	return out.(multiStatus).Bots
}

func TestMultiBotStatusUsesActiveNamedSlotWhenDefaultIsInactive(t *testing.T) {
	h := &scopedFixtureHost{secrets: make(map[string]secretBlob)}
	factory := multiFixtureFactory{"cli_second": &fixturePlatform{}}
	m := startBotManager(t, h, factory, t.TempDir(), true)
	defer m.close()

	config := &botConfig{AppID: "cli_second", LoginMethod: "manual"}
	named := managedFixturePair(t, m, "second", "cli_second", "ou_second", "oc_second", config)
	result, err := managerCall(t, m, "connector.status", nil)
	if err != nil {
		t.Fatal(err)
	}
	st := result.(multiStatus)
	if st.State != "ok" || st.Binding == nil || st.Binding.ID != named.Binding.ID ||
		len(st.Bots) != 1 || st.Bots[0].ID != "second" {
		t.Fatalf("unexpected aggregate status: %+v", st)
	}
	if _, err := managerCall(t, m, "connector.logout", botTarget{}); err != nil {
		t.Fatal(err)
	}
	if _, err := managerCall(t, m, "connector.logout", botTarget{BotID: "second"}); err != nil {
		t.Fatal(err)
	}
	result, err = managerCall(t, m, "connector.status", nil)
	if err != nil {
		t.Fatal(err)
	}
	st = result.(multiStatus)
	if st.State != "not_signed_in" || len(st.Bots) != 1 || st.Bots[0].ID != "second" || st.Bots[0].State != "not_signed_in" {
		t.Fatalf("unexpected status after targeted logout: %+v", st)
	}
}

func TestMultipleBotsKeepLegacyBindingAndIsolateRouting(t *testing.T) {
	dir := t.TempDir()
	h := &scopedFixtureHost{secrets: make(map[string]secretBlob)}
	first, second := &fixturePlatform{}, &fixturePlatform{}
	factory := multiFixtureFactory{"cli_first": first, "cli_second": second}
	legacy := fixtureBot(t, dir, "cli_first", nil, &h.fixtureHost, first)
	proof, ep := pairStart(t, legacy, "cli_first")
	a := pairFinish(t, legacy, proof, ep, "ou_first", "oc_first")
	// A real legacy identity lacks cached profile metadata but uses the same binding.
	legacy.close()

	m := startBotManager(t, h, factory, dir, true)
	wantFirst := a.Binding.ID
	if bots := listFixtureBots(t, m); len(bots) != 1 || bots[0].ID != defaultBotID || bots[0].Binding.ID != wantFirst {
		t.Fatalf("legacy binding changed: %+v", bots)
	}
	config := &botConfig{AppID: "cli_second", LoginMethod: "manual"}
	b := managedFixturePair(t, m, "second", "cli_second", "ou_second", "oc_second", config)
	if b.Binding.ID == wantFirst || b.Binding.Owner != "ou_second" {
		t.Fatalf("second bot reused the first binding: %+v", b.Binding)
	}
	reqA := sendRequest{Ref: "same_ref", Chat: wantFirst + "/oc_first", Text: "first message", Kind: "answer"}
	reqB := sendRequest{Ref: "same_ref", Chat: b.Binding.ID + "/oc_second", Text: "second message", Kind: "answer"}
	for _, req := range []sendRequest{reqA, reqB} {
		if _, err := managerCall(t, m, "channel.send", req); err != nil {
			t.Fatal(err)
		}
	}
	if len(first.sends) != 1 || first.sends[0].chat != "oc_first" || len(second.sends) != 1 || second.sends[0].chat != "oc_second" {
		t.Fatal("sends were not isolated by binding")
	}
	inbound := imEvent("cli_second", "p2p", "oc_second", "om_in", "ou_second", "hello", time.Now())
	child, err := m.find("second", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := child.onMessage(b.endpoint, inbound); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.received) == 1
	})
	h.mu.Lock()
	got := h.received[0]
	h.mu.Unlock()
	if got.ChatID != reqB.Chat || got.Chat != "机器人 cli_second" || got.ChatAvatar != "https://sf3-cn.feishucdn.com/cli_second.png" {
		t.Fatalf("private chat profile not isolated: %+v", got)
	}
	m.close()

	// An older host sees only the legacy slot and leaves the other binding alone.
	oldHost := startBotManager(t, h, factory, dir, false)
	result, err := managerCall(t, oldHost, "connector.status", nil)
	if err != nil || result.(status).Binding.ID != wantFirst {
		t.Fatalf("legacy status unavailable: %+v %v", result, err)
	}
	oldHost.close()

	m = startBotManager(t, h, factory, dir, true)
	defer m.close()
	if bots := listFixtureBots(t, m); len(bots) != 2 || bots[0].Binding.ID != wantFirst || bots[1].Binding.ID != b.Binding.ID {
		t.Fatalf("restart lost binding or order: %+v", bots)
	}
	if _, err := managerCall(t, m, "channel.send", reqB); err != nil || len(second.sends) != 1 {
		t.Fatalf("restart replay was not deduplicated: %v", err)
	}
	if rebound := managedFixturePair(t, m, "second", "cli_second", "ou_second", "oc_second", nil); rebound.Binding.ID != b.Binding.ID {
		t.Fatal("same verified app/owner reconnect changed the conversation ID")
	}
	if _, err := managerCall(t, m, "connector.bot.remove", botTarget{BotID: "second"}); err != nil {
		t.Fatal(err)
	}
	if bots := listFixtureBots(t, m); len(bots) != 1 || bots[0].Binding.ID != wantFirst {
		t.Fatalf("removal changed another binding: %+v", bots)
	}
	if _, err := managerCall(t, m, "channel.send", reqB); err == nil || err.Code != "not_signed_in" {
		t.Fatalf("removed app retained an outbound route: %v", err)
	}
	if _, err := managerCall(t, m, "channel.send", reqA); err != nil {
		t.Fatalf("first bot cannot send after removal of second: %v", err)
	}
}

func TestMultiBotRejectsDuplicateApplicationAndRestoreKeepsLoggedOutRow(t *testing.T) {
	dir := t.TempDir()
	h := &scopedFixtureHost{secrets: make(map[string]secretBlob)}
	factory := multiFixtureFactory{"cli_first": &fixturePlatform{}}
	config := &botConfig{AppID: "cli_first", LoginMethod: "manual"}
	m := startBotManager(t, h, factory, dir, true)
	if bots := listFixtureBots(t, m); bots == nil || len(bots) != 0 {
		t.Fatalf("empty list must be authoritative: %+v", bots)
	}
	managedFixturePair(t, m, "first", "cli_first", "ou_first", "oc_first", config)
	first, err := managerCall(t, m, "connector.login.step", loginParams{BotID: "duplicate", Config: config})
	if err != nil {
		t.Fatal(err)
	}
	_, err = managerCall(t, m, "connector.login.step", loginParams{BotID: "duplicate", Step: first.(loginStep).Step, Secret: fakeSecret})
	if err == nil || !strings.Contains(err.Message, "另一只机器人") {
		t.Fatalf("same application was allowed to open a second socket: %v", err)
	}
	if _, err := managerCall(t, m, "connector.logout", botTarget{BotID: "first"}); err != nil {
		t.Fatal(err)
	}
	m.close()

	m = startBotManager(t, h, factory, dir, true)
	defer m.close()
	bots := listFixtureBots(t, m)
	if len(bots) != 1 || bots[0].ID != "first" || bots[0].Binding != nil ||
		bots[0].AppID != "cli_first" || bots[0].State != "not_signed_in" {
		t.Fatalf("logout lost reconnect metadata or restored an inactive binding: %+v", bots)
	}
}

func TestMultiBotReportsSavedBindingOnCredentialLoadFailure(t *testing.T) {
	dir := t.TempDir()
	h := &scopedFixtureHost{secrets: make(map[string]secretBlob)}
	factory := multiFixtureFactory{"cli_first": &fixturePlatform{}, "cli_second": &fixturePlatform{}}
	m := startBotManager(t, h, factory, dir, true)
	managedFixturePair(t, m, defaultBotID, "cli_first", "ou_first", "oc_first", &botConfig{AppID: "cli_first", LoginMethod: "manual"})
	second := managedFixturePair(t, m, "second", "cli_second", "ou_second", "oc_second", &botConfig{AppID: "cli_second", LoginMethod: "manual"})
	m.close()

	h.failLoadID = extensionID + ":second"
	m = startBotManager(t, h, factory, dir, true)
	defer m.close()
	got, err := managerCall(t, m, "connector.status", nil)
	if err != nil {
		t.Fatal(err)
	}
	st := got.(multiStatus)
	if st.State != "ok" || len(st.Bots) != 2 || st.Bots[0].State != "ok" {
		t.Fatalf("first bot should still be available: %+v", st)
	}
	if b := st.Bots[1]; b.ID != "second" || b.State != "error" || b.Binding == nil || b.Binding.ID != second.Binding.ID {
		t.Fatalf("second bot lost its saved binding on credential load failure: %+v", b)
	}
}

func TestAbandonedDraftExpiresAfterPairingRecovery(t *testing.T) {
	dir := t.TempDir()
	h := &scopedFixtureHost{secrets: make(map[string]secretBlob)}
	m := startBotManager(t, h, &fixturePlatform{}, dir, true)
	defer m.close()
	const id = "draft"
	if _, err := managerCall(t, m, "connector.login.step", loginParams{BotID: id, Config: &botConfig{LoginMethod: "manual"}}); err != nil {
		t.Fatal(err)
	}
	b, err := m.find(id, false)
	if err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-time.Second)
	b.draftExpiry.Store(past.UnixNano())
	m.expireDrafts()
	if _, err := m.find(id, false); err != nil {
		t.Fatal("an active pairing was retired")
	}

	b.mu.Lock()
	b.pairing.expires = past
	b.pairing.registration = &registration{}
	b.mu.Unlock()
	b.expirePairing()
	m.expireDrafts()
	if _, err := m.find(id, false); err != nil {
		t.Fatal("a registration fallback was retired before its recovery deadline")
	}

	b.mu.Lock()
	b.pairing.expires = past
	b.mu.Unlock()
	b.expirePairing()
	m.expireDrafts()
	if _, err := m.find(id, false); err == nil {
		t.Fatal("an abandoned draft remained in the registry")
	}
	if _, err := os.Stat(filepath.Join(dir, "bots", id)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("abandoned state directory still exists: %v", err)
	}
}
