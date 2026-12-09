package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	larkevent "github.com/larksuite/oapi-sdk-go/v3/event"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
)

func pairedFixture(t *testing.T, dir string, h *fixtureHost, p *fixturePlatform) (*bot, sendRequest) {
	t.Helper()
	b := fixtureBot(t, dir, "cli_fixture", []string{capDecision}, h, p)
	proof, ep := pairStart(t, b, "cli_fixture")
	a := pairFinish(t, b, proof, ep, "ou_owner", "oc_private")
	if err := b.onMessage(a.endpoint, imEvent(a.AppID, "p2p", a.OwnerChat, "om_anchor", a.Binding.Owner, "请求", time.Now())); err != nil {
		t.Fatal(err)
	}
	return b, sendRequest{contribution: contribution{extensionID}, Ref: "o_reply", Chat: a.Binding.ID + "/" + a.OwnerChat,
		Text: "**完成**", Kind: "answer", ReplyTo: "om_anchor"}
}

func TestSendIdempotencyAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	h, p := &fixtureHost{}, &fixturePlatform{}
	b, req := pairedFixture(t, dir, h, p)
	ctx := context.Background()
	first, err := b.send(ctx, req)
	if err != nil || first.MessageID == "" {
		t.Fatalf("send failed: %+v %v", first, err)
	}
	b.close()
	b = fixtureBot(t, dir, "cli_fixture", []string{capDecision}, h, p)
	defer b.close()
	twice, err := b.send(ctx, req)
	if err != nil || twice != first || len(p.sends) != 1 {
		t.Fatalf("retry sent twice: %+v %v %d", twice, err, len(p.sends))
	}
	post := p.sends[0]
	var card struct {
		Schema string `json:"schema"`
	}
	if err := json.Unmarshal([]byte(post.content), &card); err != nil {
		t.Fatal(err)
	}
	if post.chat != "oc_private" || post.reply != "om_anchor" || post.kind != "interactive" || len(post.uuid) != 48 ||
		card.Schema != "2.0" || !strings.Contains(post.content, "**完成**") {
		t.Fatalf("unexpected Markdown payload: %+v", post)
	}
	req.Text = "different"
	if _, err := b.send(ctx, req); err == nil || err.Code != "invalid_params" {
		t.Fatal("different text was accepted for the same ref")
	}
	req.Ref, req.ReplyTo = "o_invalid", "om_unknown"
	if _, err := b.send(ctx, req); err == nil || err.Code != "cannot_send" || len(p.sends) != 1 {
		t.Fatal("unknown reply anchor reached platform")
	}
	req.Ref, req.ReplyTo = "o_push", ""
	if _, err := b.send(ctx, req); err != nil || len(p.sends) != 2 || p.sends[1].reply != "" {
		t.Fatalf("direct chat send failed: %v", err)
	}
}

func TestSendUncertainNeverReplays(t *testing.T) {
	dir := t.TempDir()
	h := &fixtureHost{}
	p := &fixturePlatform{sendErr: func(_ int, _ payload) *rpcError { return failure("uncertain", "no response") }}
	b, req := pairedFixture(t, dir, h, p)
	ctx := context.Background()
	if _, err := b.send(ctx, req); err == nil || err.Code != "uncertain" {
		t.Fatalf("uncertain send returned %v", err)
	}
	crash := req
	crash.Ref = "o_crash"
	hash, hashErr := sendDigest(crash)
	if hashErr != nil {
		t.Fatal(hashErr)
	}
	if err := b.store.put(bucketSends, crash.Ref, sendRecord{Digest: hash, InFlight: true}); err != nil {
		t.Fatal(err)
	}
	b.close()
	b = fixtureBot(t, dir, "cli_fixture", []string{capDecision}, h, p)
	defer b.close()
	for _, req := range []sendRequest{req, crash} {
		if _, err := b.send(ctx, req); err == nil || err.Code != "uncertain" {
			t.Fatalf("ambiguous retry returned %v", err)
		}
	}
	if len(p.sends) != 1 {
		t.Fatalf("uncertain replay sent %d times", len(p.sends))
	}
}

func TestTextFallbackResumesFromConfirmedPart(t *testing.T) {
	h := &fixtureHost{}
	p := &fixturePlatform{sendErr: func(call int, data payload) *rpcError {
		if call == 2 {
			return failure("not_ready", "rate limited")
		}
		return nil
	}}
	b, req := pairedFixture(t, t.TempDir(), h, p)
	defer b.close()
	req.Text = strings.Repeat("换行😊\n", 30000)
	ctx := context.Background()
	if _, err := b.send(ctx, req); err == nil || err.Code != "not_ready" {
		t.Fatalf("expected retryable failed part: %v", err)
	}
	if _, err := b.send(ctx, req); err != nil {
		t.Fatal(err)
	}
	if len(p.sends) < 3 || p.sends[0].uuid == p.sends[1].uuid || p.sends[1].uuid != p.sends[2].uuid {
		t.Fatal("part reservation retried a confirmed part or changed the failed part UUID")
	}
	var total strings.Builder
	for i, sent := range p.sends {
		if i == 1 {
			continue
		}
		if sent.kind != "text" || !payloadFits(sent.payload, maxTextBody) {
			t.Fatalf("unsafe fallback part %d", i)
		}
		var decoded map[string]string
		if err := json.Unmarshal([]byte(sent.content), &decoded); err != nil {
			t.Fatal(err)
		}
		total.WriteString(decoded["text"])
	}
	if total.String() != req.Text {
		t.Fatal("fallback lost or duplicated message content")
	}
}

func TestExplicitCardRejectionFallsBackToText(t *testing.T) {
	p := &fixturePlatform{sendErr: func(_ int, data payload) *rpcError {
		if data.kind == "interactive" {
			return failure("card_rejected", "fixture card error")
		}
		return nil
	}}
	b, req := pairedFixture(t, t.TempDir(), &fixtureHost{}, p)
	defer b.close()
	if _, err := b.send(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if len(p.sends) != 2 || p.sends[0].kind != "interactive" || p.sends[1].kind != "text" || p.sends[1].uuid == p.sends[0].uuid {
		t.Fatal("platform rejection did not fall back once")
	}
	var rejected struct {
		Schema string `json:"schema"`
	}
	if err := json.Unmarshal([]byte(p.sends[0].content), &rejected); err != nil {
		t.Fatal(err)
	}
	var fallback struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal([]byte(p.sends[1].content), &fallback); err != nil {
		t.Fatal(err)
	}
	if rejected.Schema != "2.0" || fallback.Text != req.Text || p.sends[0].reply != "om_anchor" || p.sends[1].reply != "om_anchor" {
		t.Fatalf("fallback changed the card version, text, or reply anchor: %+v", p.sends)
	}
}

func clickEvent(a *session, card cardRecord, option string) *callback.CardActionTriggerEvent {
	return &callback.CardActionTriggerEvent{
		EventV2Base: &larkevent.EventV2Base{Header: &larkevent.EventHeader{AppID: a.AppID, TenantKey: a.Tenant}},
		Event: &callback.CardActionTriggerRequest{
			Host:     "im_message",
			Operator: &callback.Operator{OpenID: a.Binding.Owner, TenantKey: &a.OwnerTenant},
			Context:  &callback.Context{OpenMessageID: card.MessageID, OpenChatID: a.OwnerChat},
			Action: &callback.CallBackAction{Tag: "button", Value: map[string]any{
				"ticket": signedTicket(a, card, option), "option": option,
			}},
		},
	}
}

func decisionFixture(t *testing.T, b *bot, req sendRequest, expiresAt time.Time) cardRecord {
	t.Helper()
	req.Ref, req.Kind = "d_fixture", "push"
	req.Decision = &decisionCard{ID: "fixture", Ticket: req.Ref, Options: []string{"同意", "拒绝"}, ExpiresAt: expiresAt,
		URL: "https://collie.example.org/#/d/fixture"}
	if _, err := b.send(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	card, found, err := getRecord[cardRecord](b.store, bucketCards, req.Ref)
	if err != nil || !found {
		t.Fatalf("decision card was not recorded: %v", err)
	}
	return card
}

func TestDecisionRejectsInvalidClicksAndPollsApplying(t *testing.T) {
	h := &fixtureHost{}
	h.decide = func(req decisionResponse) (decisionReceipt, error) {
		if len(h.decisions) == 1 {
			return decisionReceipt{State: "applying"}, nil
		}
		return decisionReceipt{State: "resolved", Option: req.Option}, nil
	}
	p := &fixturePlatform{}
	b, req := pairedFixture(t, t.TempDir(), h, p)
	defer b.close()
	a := b.current()
	card := decisionFixture(t, b, req, time.Now().Add(time.Minute))
	if !strings.Contains(p.sends[0].content, "同意") || !strings.Contains(p.sends[0].content, "拒绝") {
		t.Fatalf("buttons missing: %s", p.sends[0].content)
	}
	for _, mutate := range []func(*callback.CardActionTriggerEvent){
		func(e *callback.CardActionTriggerEvent) { e.EventV2Base.Header.AppID = "cli_wrong" },
		func(e *callback.CardActionTriggerEvent) { e.EventV2Base.Header.TenantKey = "wrong" },
		func(e *callback.CardActionTriggerEvent) { e.Event.Operator.OpenID = "ou_wrong" },
		func(e *callback.CardActionTriggerEvent) { e.Event.Context.OpenChatID = "oc_wrong" },
		func(e *callback.CardActionTriggerEvent) { e.Event.Context.OpenMessageID = "om_wrong" },
		func(e *callback.CardActionTriggerEvent) { e.Event.Action.Value["option"] = "1" },
	} {
		event := clickEvent(a, card, "2")
		mutate(event)
		if res, err := b.onClick(a.endpoint, event); err != nil || res.Toast.Type != "warning" {
			t.Fatalf("invalid callback accepted: %+v %v", res, err)
		}
	}
	click := clickEvent(a, card, "2")
	for i := 0; i < 4; i++ {
		if res, err := b.onClick(a.endpoint, click); err != nil || res.Toast.Content != decisionLabel("applying") {
			t.Fatalf("callback was not acknowledged: %+v %v", res, err)
		}
	}
	ref := card.Decision.Ticket
	if err := b.deliverDecision(a, ref); err != nil {
		t.Fatal(err)
	}
	if len(h.decisions) != 1 || len(p.updates) != 1 || !strings.Contains(p.updates[0].content, decisionLabel("applying")) {
		t.Fatal("applying state was not reflected in the card")
	}
	persisted, found, err := getRecord[cardRecord](b.store, bucketCards, ref)
	if err != nil || !found {
		t.Fatalf("could not read applying card: %v", err)
	}
	persisted.Decision.ExpiresAt = time.Now().Add(-time.Second)
	if err := b.store.put(bucketCards, ref, persisted); err != nil {
		t.Fatal(err)
	}
	if res, err := b.onClick(a.endpoint, click); err != nil || res.Toast.Content != decisionLabel("applying") {
		t.Fatalf("an accepted click appeared expired during settlement: %+v %v", res, err)
	}
	if err := b.store.put(bucketClicks, ref, clickJob{Option: 2, Next: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := b.deliverDecision(a, ref); err != nil {
		t.Fatal(err)
	}
	if len(h.decisions) != 2 || h.decisions[0] != h.decisions[1] || h.decisions[0].Option != 2 ||
		h.decisions[0].Chat != req.Chat || h.decisions[0].MessageID != card.MessageID {
		t.Fatalf("decision RPC was not stable: %+v", h.decisions)
	}
	if len(p.updates) != 2 || !strings.Contains(p.updates[1].content, decisionLabel("resolved")) ||
		strings.Contains(p.updates[1].content, "ticket") {
		t.Fatal("resolved card still offers an action or is missing its status")
	}
	if res, err := b.onClick(a.endpoint, click); err != nil || res.Toast.Content != decisionLabel("resolved") {
		t.Fatalf("duplicate click did not reuse receipt: %+v %v", res, err)
	}
	if err := b.deliverDecision(a, ref); err != nil || len(h.decisions) != 2 {
		t.Fatal("terminal click caused another decision RPC")
	}
}

func TestDecisionExpiredAndUncertain(t *testing.T) {
	for _, state := range []string{"expired", "uncertain"} {
		t.Run(state, func(t *testing.T) {
			h := &fixtureHost{decide: func(decisionResponse) (decisionReceipt, error) { return decisionReceipt{State: state}, nil }}
			p := &fixturePlatform{}
			b, req := pairedFixture(t, t.TempDir(), h, p)
			defer b.close()
			a := b.current()
			card := decisionFixture(t, b, req, time.Now().Add(time.Minute))
			if _, err := b.onClick(a.endpoint, clickEvent(a, card, "1")); err != nil {
				t.Fatal(err)
			}
			if err := b.deliverDecision(a, card.Decision.Ticket); err != nil {
				t.Fatal(err)
			}
			if len(p.updates) != 1 || !strings.Contains(p.updates[0].content, decisionLabel(state)) {
				t.Fatalf("card did not render %s", state)
			}
		})
	}
}

func TestDecisionClickSurvivesRestartAndHostDisconnect(t *testing.T) {
	dir := t.TempDir()
	h := &fixtureHost{decide: func(decisionResponse) (decisionReceipt, error) {
		return decisionReceipt{}, failure("hub_unavailable", "fixture offline")
	}}
	p := &fixturePlatform{}
	b, req := pairedFixture(t, dir, h, p)
	a := b.current()
	card := decisionFixture(t, b, req, time.Now().Add(time.Minute))
	ref := card.Decision.Ticket
	if _, err := b.onClick(a.endpoint, clickEvent(a, card, "1")); err != nil {
		t.Fatal(err)
	}
	if err := b.deliverDecision(a, ref); err != nil {
		t.Fatal(err)
	}
	if len(p.updates) != 0 {
		t.Fatal("card claimed a decision before the host acknowledged it")
	}
	b.close()

	h.decide = func(req decisionResponse) (decisionReceipt, error) {
		return decisionReceipt{State: "resolved", Option: req.Option}, nil
	}
	b = fixtureBot(t, dir, "cli_fixture", []string{capDecision}, h, p)
	defer b.close()
	job, found, err := getRecord[clickJob](b.store, bucketClicks, ref)
	if err != nil || !found || job.Option != 1 {
		t.Fatalf("click was lost on restart: %+v %v", job, err)
	}
	job.Next = time.Now()
	if err := b.store.put(bucketClicks, ref, job); err != nil {
		t.Fatal(err)
	}
	if err := b.deliverDecision(b.current(), ref); err != nil {
		t.Fatal(err)
	}
	if len(p.updates) != 1 || len(h.decisions) != 2 || h.decisions[0] != h.decisions[1] {
		t.Fatal("saved click was not replayed with the same authorization")
	}
}

func TestUnclickedCardExpiresWithoutDecisionRPC(t *testing.T) {
	h, p := &fixtureHost{}, &fixturePlatform{}
	b, req := pairedFixture(t, t.TempDir(), h, p)
	defer b.close()
	a := b.current()
	card := decisionFixture(t, b, req, time.Now().Add(time.Minute))
	ref := card.Decision.Ticket
	card.Decision.ExpiresAt = time.Now().Add(-time.Second)
	if err := b.store.put(bucketCards, ref, card); err != nil {
		t.Fatal(err)
	}
	if err := b.store.put(bucketClicks, ref, clickJob{Next: card.Decision.ExpiresAt}); err != nil {
		t.Fatal(err)
	}
	if ans, err := b.onClick(a.endpoint, clickEvent(a, card, "1")); err != nil || ans.Toast.Content != decisionLabel("expired") {
		t.Fatalf("expired click returned %+v %v", ans, err)
	}
	if err := b.deliverDecision(a, ref); err != nil {
		t.Fatal(err)
	}
	if len(h.decisions) != 0 || len(p.updates) != 1 || !strings.Contains(p.updates[0].content, decisionLabel("expired")) {
		t.Fatal("expired card reached the host or remained actionable")
	}
}
