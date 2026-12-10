package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	larkevent "github.com/larksuite/oapi-sdk-go/v3/event"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

const fakeSecret = "fixture-secret-only"

type fixtureHost struct {
	mu         sync.Mutex
	blob       secretBlob
	failSave   bool
	receiveErr error
	received   []message
	decide     func(decisionResponse) (decisionReceipt, error)
	decisions  []decisionResponse
	notify     func(string) error
}

func (h *fixtureHost) Call(_ context.Context, method string, req, out any) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch method {
	case "connector.secrets.load":
		*out.(*secretBlob) = h.blob
	case "connector.secrets.save":
		if h.failSave {
			return errors.New("fixture save failed")
		}
		h.blob = req.(secretBlob)
	case "connector.secrets.delete":
		h.blob = secretBlob{}
	case "channel.receive":
		h.received = append(h.received, req.(receive).Message)
		return h.receiveErr
	case "channel.decision.respond":
		request := req.(decisionResponse)
		h.decisions = append(h.decisions, request)
		result, err := h.decide(request)
		*out.(*decisionReceipt) = result
		return err
	default:
		return errors.New("unexpected fixture method")
	}
	return nil
}

func (h *fixtureHost) Notify(scope string) error {
	if h.notify != nil {
		return h.notify(scope)
	}
	return nil
}

type sentPayload struct {
	chat  string
	reply string
	uuid  string
	payload
}

type fixturePlatform struct {
	uploads    []attachment
	mu         sync.Mutex
	sends      []sentPayload
	updates    []payload
	sendErr    func(int, payload) *rpcError
	beforeSend func(context.Context, payload)
	creator    string
	creatorErr error

	chatProfiles   map[string]chatProfile
	profilesByUser map[string]userProfile
	memberNames    map[string]map[string]string
	chatProfileErr error
	userProfileErr error
	memberNamesErr error
	chatCalls      []string
	userCalls      []string
	userBatchCalls [][]string
	memberCalls    []string
}

func (p *fixturePlatform) chatProfile(_ context.Context, chatID string) (chatProfile, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.chatCalls = append(p.chatCalls, chatID)
	if p.chatProfileErr != nil {
		return chatProfile{}, p.chatProfileErr
	}
	return p.chatProfiles[chatID], nil
}

func (p *fixturePlatform) userProfiles(_ context.Context, userIDs []string) (map[string]userProfile, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.userBatchCalls = append(p.userBatchCalls, append([]string(nil), userIDs...))
	p.userCalls = append(p.userCalls, userIDs...)
	if p.userProfileErr != nil {
		return nil, p.userProfileErr
	}
	profiles := make(map[string]userProfile, len(userIDs))
	for _, userID := range userIDs {
		profiles[userID] = p.profilesByUser[userID]
	}
	return profiles, nil
}

func (p *fixturePlatform) chatMemberNames(_ context.Context, chatID string) (map[string]string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.memberCalls = append(p.memberCalls, chatID)
	if p.memberNamesErr != nil {
		return nil, p.memberNamesErr
	}
	return p.memberNames[chatID], nil
}

func (p *fixturePlatform) applicationCreator(context.Context) (string, error) {
	return p.creator, p.creatorErr
}

func (*fixturePlatform) listen(ctx context.Context, _ func(*larkim.P2MessageReceiveV1) error,
	_ func(*callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error), online func(bool)) {
	online(true)
	<-ctx.Done()
	online(false)
}

func (p *fixturePlatform) send(ctx context.Context, chat, reply, uuid string, data payload) (string, *rpcError) {
	if p.beforeSend != nil {
		p.beforeSend(ctx, data)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sends = append(p.sends, sentPayload{chat, reply, uuid, data})
	if p.sendErr != nil {
		if err := p.sendErr(len(p.sends), data); err != nil {
			return "", err
		}
	}
	return "om_out_" + strconv.Itoa(len(p.sends)), nil
}

func (p *fixturePlatform) upload(_ context.Context, media attachment) (string, *rpcError) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.uploads = append(p.uploads, media)
	return media.kind + "_fixture", nil
}

func (p *fixturePlatform) update(_ context.Context, _ string, data payload) *rpcError {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.updates = append(p.updates, data)
	return nil
}

type fixtureFactory struct {
	platform
	app, secret string
}

func (p *fixturePlatform) open(app, secret string) platform {
	return fixtureFactory{platform: p, app: app, secret: secret}
}

func (f fixtureFactory) identity(_ context.Context) (string, error) {
	if !appIDPattern.MatchString(f.app) || f.secret != fakeSecret {
		return "", errors.New("sensitive detail " + f.secret)
	}
	return "ou_robot", nil
}

func (*fixturePlatform) identity(context.Context) (string, error) {
	return "", errors.New("fixture factory required")
}

func fixtureBot(t *testing.T, dir, appID string, caps []string, h *fixtureHost, p *fixturePlatform) *bot {
	t.Helper()
	b := newBot(h, p)
	b.inboxWake, b.clickWake = nil, nil
	initializeFixture(t, b, dir, appID, caps)
	return b
}

func initializeFixture(t *testing.T, b *bot, dir, appID string, caps []string) {
	t.Helper()
	var params initParams
	params.Protocol = 1
	params.Host.Capabilities = caps
	params.Extension.ID = extensionID
	params.Extension.DataDir = dir
	params.Config.AppID = appID
	params.Config.LoginMethod = "manual"
	if _, err := b.initialize(params); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		b.mu.RLock()
		defer b.mu.RUnlock()
		return !b.restoring
	})
}

func waitFor(t *testing.T, ok func() bool) {
	t.Helper()
	end := time.Now().Add(3 * time.Second)
	for time.Now().Before(end) {
		if ok() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("fixture condition timed out")
}

func pairStart(t *testing.T, b *bot, appID string) (loginParams, *endpoint) {
	t.Helper()
	ctx := context.Background()
	step, err := b.login(ctx, loginParams{})
	if err != nil {
		t.Fatal(err)
	}
	if step.Label == "App ID" {
		step, err = b.login(ctx, loginParams{Step: step.Step, Secret: appID})
		if err != nil {
			t.Fatal(err)
		}
	}
	if step.Label != "App Secret" {
		t.Fatalf("unexpected step: %+v", step)
	}
	step, err = b.login(ctx, loginParams{Step: step.Step, Secret: "wrong-fixture-secret"})
	if err != nil || step.Error == "" || strings.Contains(step.Error, "wrong-fixture-secret") {
		t.Fatalf("unexpected validation: %+v %v", step, err)
	}
	step, err = b.login(ctx, loginParams{Step: step.Step, Secret: fakeSecret})
	if err != nil || step.Error != "" || strings.Contains(step.Hint, fakeSecret) {
		t.Fatalf("unexpected challenge: %+v %v", step, err)
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.pairing == nil {
		t.Fatal("pairing challenge was not created")
	}
	return loginParams{Step: step.Step, Secret: b.pairing.code}, b.pairing.source
}

func pairFinish(t *testing.T, b *bot, proof loginParams, ep *endpoint, sender, chat string) *session {
	t.Helper()
	if err := b.onMessage(ep, imEvent(ep.appID, "p2p", chat, "om_pair", sender, pairPrefix+proof.Secret, time.Now())); err != nil {
		t.Fatal(err)
	}
	step, err := b.login(context.Background(), proof)
	if err != nil || !step.Done {
		t.Fatalf("pairing incomplete: %+v %v", step, err)
	}
	return b.current()
}

func imEvent(app, kind, chat, id, sender, text string, at time.Time) *larkim.P2MessageReceiveV1 {
	raw, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		panic(err)
	}
	value := string(raw)
	millis := strconv.FormatInt(at.UnixMilli(), 10)
	senderType, messageType, tenant := "user", "text", "tenant_fixture"
	return &larkim.P2MessageReceiveV1{
		EventV2Base: &larkevent.EventV2Base{Header: &larkevent.EventHeader{AppID: app, TenantKey: tenant, EventID: id}},
		Event: &larkim.P2MessageReceiveV1Data{
			Sender: &larkim.EventSender{SenderId: &larkim.UserId{OpenId: &sender}, SenderType: &senderType, TenantKey: &tenant},
			Message: &larkim.EventMessage{MessageId: &id, ChatId: &chat, ChatType: &kind,
				MessageType: &messageType, Content: &value, CreateTime: &millis},
		},
	}
}

func mention(key, id, name string) *larkim.MentionEvent {
	return &larkim.MentionEvent{Key: &key, Id: &larkim.UserId{OpenId: &id}, Name: &name}
}

func TestPairingIsProvenAndRebindingIsAtomic(t *testing.T) {
	dir := t.TempDir()
	h, p := &fixtureHost{}, &fixturePlatform{}
	b := fixtureBot(t, dir, "", nil, h, p)
	proof, ep := pairStart(t, b, "cli_fixture")
	if step, err := b.login(context.Background(), proof); err != nil || step.Error == "" || step.Done {
		t.Fatalf("bound without private-chat proof: %+v %v", step, err)
	}
	groupProof := imEvent(ep.appID, "group", "oc_group", "om_group_proof", "ou_stranger", pairPrefix+proof.Secret, time.Now())
	if err := b.onMessage(ep, groupProof); err != nil {
		t.Fatal(err)
	}
	if step, err := b.login(context.Background(), proof); err != nil || step.Done {
		t.Fatalf("group proof accepted: %+v %v", step, err)
	}
	first := pairFinish(t, b, proof, ep, "ou_owner", "oc_private")
	nextProof, nextEP := pairStart(t, b, "cli_next")
	if err := b.onMessage(nextEP, imEvent(nextEP.appID, "p2p", "oc_next", "om_next", "ou_next", pairPrefix+nextProof.Secret, time.Now())); err != nil {
		t.Fatal(err)
	}
	h.failSave = true
	if step, err := b.login(context.Background(), nextProof); err == nil || step.Done || b.current() != first {
		t.Fatalf("failed save replaced live binding: %+v %v", step, err)
	}
	h.failSave = false
	second := pairFinish(t, b, nextProof, nextEP, "ou_next", "oc_next")
	if second.Binding.ID == first.Binding.ID || second.Binding.Owner != "ou_next" || first.ctx.Err() == nil {
		t.Fatal("binding generation was not rotated")
	}
	st, _ := json.Marshal(b.status())
	db, err := os.ReadFile(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{string(st), string(db)} {
		if strings.Contains(raw, fakeSecret) || strings.Contains(raw, nextProof.Secret) {
			t.Fatal("credentials or challenge leaked outside secret RPC")
		}
	}
	b.close()
	b = fixtureBot(t, dir, "", nil, h, p)
	defer b.close()
	if b.current().Binding != second.Binding {
		t.Fatal("binding did not survive restart")
	}
	if err := b.logout(context.Background()); err != nil || b.current() != nil || h.blob.Data != "" {
		t.Fatalf("logout did not delete the binding: %v", err)
	}
}

func TestSameAppRebindingKeepsOldEndpointUntilCommit(t *testing.T) {
	h, p := &fixtureHost{}, &fixturePlatform{}
	b := fixtureBot(t, t.TempDir(), "", nil, h, p)
	defer b.close()
	proof, ep := pairStart(t, b, "cli_fixture")
	first := pairFinish(t, b, proof, ep, "ou_owner", "oc_private")
	waitFor(t, first.endpoint.online.Load)
	// Model a rotated secret with a disconnected old socket.
	b.mu.Lock()
	first.Secret = "old-fixture-secret"
	first.endpoint.online.Store(false)
	b.mu.Unlock()

	proof, ep = pairStart(t, b, first.AppID)
	if ep == first.endpoint || first.endpoint.ctx.Err() != nil {
		t.Fatal("re-pairing stopped the old endpoint before proof")
	}
	event := imEvent(ep.appID, "p2p", "oc_private", "om_next_proof", "ou_owner", pairPrefix+proof.Secret, time.Now())
	if err := b.onMessage(ep, event); err != nil {
		t.Fatal(err)
	}
	h.failSave = true
	step, err := b.login(t.Context(), proof)
	if err == nil || step.Done || first.endpoint.ctx.Err() != nil || b.current() != first {
		t.Fatalf("failed commit cancelled the old endpoint: %+v %v", step, err)
	}
	h.failSave = false
	second := pairFinish(t, b, proof, ep, "ou_owner", "oc_private")
	if second.endpoint != ep || first.endpoint.ctx.Err() == nil {
		t.Fatal("successful commit did not replace the old endpoint")
	}
}

func TestInboundReplayAndStructuredMentions(t *testing.T) {
	dir := t.TempDir()
	h, p := &fixtureHost{receiveErr: failure("hub_unavailable", "offline")}, &fixturePlatform{}
	b := fixtureBot(t, dir, "cli_fixture", []string{capDecision}, h, p)
	proof, ep := pairStart(t, b, "cli_fixture")
	active := pairFinish(t, b, proof, ep, "ou_owner", "oc_private")
	now := time.Now()
	thread := "omt_topic"
	group := imEvent(active.AppID, "group", "oc_group", "om_group", "ou_owner", "/ai @_user_1 @_user_10 @_all @机器人", now)
	group.Event.Message.ThreadId = &thread
	group.Event.Message.Mentions = []*larkim.MentionEvent{
		mention("@_user_1", "ou_robot", "机器人"),
		mention("@_user_10", "ou_other", "他人"),
		mention("@_all", "all", "所有人"),
	}
	if err := b.onMessage(active.endpoint, group); err != nil {
		t.Fatal(err)
	}
	dm := imEvent(active.AppID, "p2p", "oc_private", "om_private", "ou_owner", "@机器人", now.Add(time.Millisecond))
	if err := b.onMessage(active.endpoint, dm); err != nil {
		t.Fatal(err)
	}
	internal := imEvent(active.AppID, "group", "oc_group", "om_bot", "ou_robot", "loop", now)
	if err := b.onMessage(active.endpoint, internal); err != nil {
		t.Fatal(err)
	}
	spoof := imEvent(active.AppID, "p2p", "oc_private", "om_wrong", "ou_stranger", "spoof", now)
	if err := b.onMessage(active.endpoint, spoof); err != nil {
		t.Fatal(err)
	}
	b.deliverInbox()
	b.close()
	h.mu.Lock()
	if len(h.received) != 1 || h.received[0].ID != "om_group" {
		t.Fatalf("unexpected disconnected delivery: %+v", h.received)
	}
	h.receiveErr = nil
	h.mu.Unlock()

	b = fixtureBot(t, dir, "cli_fixture", []string{capDecision}, h, p)
	defer b.close()
	for _, event := range []*larkim.P2MessageReceiveV1{group, dm} {
		if err := b.onMessage(b.current().endpoint, event); err != nil {
			t.Fatal(err)
		}
	}
	b.deliverInbox()
	b.deliverInbox()
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.received) != 3 {
		t.Fatalf("replay counted %d host calls", len(h.received))
	}
	g, d := h.received[1], h.received[2]
	if g.ID != "om_group" || g.ChatID != active.Binding.ID+"/oc_group" || !g.Addressed ||
		g.OtherMention == nil || !*g.OtherMention || g.Thread != thread ||
		g.Text != "/ai  @他人 @所有人 @机器人" || g.At != now.UTC().Truncate(time.Millisecond).Format(time.RFC3339Nano) {
		t.Fatalf("unexpected group routing: %+v", g)
	}
	if d.ChatKind != "dm" || d.Thread != "" || d.Addressed || d.Owner == nil || !*d.Owner ||
		d.OtherMention == nil || *d.OtherMention || d.Text != "@机器人" {
		t.Fatalf("unexpected dm routing: %+v", d)
	}
}
