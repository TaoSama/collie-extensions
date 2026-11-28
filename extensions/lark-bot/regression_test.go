package main

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func TestIndependentRefsDoNotWaitForControlOrAnEarlierSend(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started, release := make(chan struct{}), make(chan struct{})
	p := &fixturePlatform{beforeSend: func(ctx context.Context, data payload) {
		if strings.Contains(data.content, "slow") {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}}
	b, req := pairedFixture(t, t.TempDir(), &fixtureHost{}, p)
	defer b.close()
	req.Text = "slow"
	type outcome struct {
		result sendResult
		err    *rpcError
	}
	first := make(chan outcome, 1)
	go func() {
		res, err := b.send(ctx, req)
		first <- outcome{res, err}
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first send never reached platform")
	}
	twin := make(chan outcome, 1)
	go func() {
		res, err := b.send(ctx, req)
		twin <- outcome{res, err}
	}()
	waitCtx, cancelWait := context.WithCancel(ctx)
	cancelWait()
	if _, err := b.send(waitCtx, req); err == nil || err.Code != "not_ready" {
		t.Fatalf("cancelled waiter: %v", err)
	}
	b.control.Lock()
	next := req
	next.Ref, next.Text = "o_independent", "other"
	_, err := b.send(ctx, next)
	b.control.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	sent, replay := <-first, <-twin
	if sent.err != nil || replay.err != nil || sent.result != replay.result || len(p.sends) != 2 {
		t.Fatalf("different refs should send concurrently and equal refs should coalesce: %+v %+v", sent, replay)
	}
}

func TestOutboxNotificationRunsAfterControlUnlock(t *testing.T) {
	dir := t.TempDir()
	h, p := &fixtureHost{}, &fixturePlatform{}
	for _, restore := range []bool{false, true} {
		b := newBot(h, p)
		unlocked := make(chan bool, 2)
		h.notify = func(scope string) error {
			if scope == "outbox" {
				ok := b.control.TryLock()
				if ok {
					b.control.Unlock()
				}
				unlocked <- ok
			}
			return nil
		}
		initializeFixture(t, b, dir, "cli_fixture", nil)
		if !<-unlocked {
			t.Error("restore notified outbox while holding control")
		}
		if !restore {
			proof, ep := pairStart(t, b, "cli_fixture")
			pairFinish(t, b, proof, ep, "ou_owner", "oc_private")
			if !<-unlocked {
				t.Error("pairing notified outbox while holding control")
			}
		}
		b.close()
	}
}

func TestConfigurationMismatchRequiresPairing(t *testing.T) {
	dir := t.TempDir()
	h, p := &fixtureHost{}, &fixturePlatform{}
	b, _ := pairedFixture(t, dir, h, p)
	b.close()

	b = fixtureBot(t, dir, "cli_changed", nil, h, p)
	defer b.close()
	if st := b.status(); st.State != "not_signed_in" || st.Binding != nil || !strings.Contains(st.Error, "App ID") {
		t.Fatalf("mismatched config restored an old binding: %+v", st)
	}
	if step, err := b.login(context.Background(), loginParams{}); err != nil || step.Label != "App Secret" {
		t.Fatalf("new application login unavailable: %+v %v", step, err)
	}
}

func TestMediaSendsOnceAcrossRetryAndRestart(t *testing.T) {
	dir := t.TempDir()
	h := &fixtureHost{}
	p := &fixturePlatform{sendErr: func(n int, _ payload) *rpcError {
		if n == 2 {
			return failure("not_ready", "fixture rate limit")
		}
		return nil
	}}
	b, req := pairedFixture(t, dir, h, p)
	req.Text = ""
	req.Images = []blob{{Name: "image.png", Mime: "image/png", Data: "aW1hZ2U="}}
	req.Files = []blob{{Name: "../test.txt", Mime: "text/plain", Data: "ZmlsZQ=="}}
	ctx := context.Background()
	if _, err := b.send(ctx, req); err == nil || err.Code != "not_ready" {
		t.Fatalf("expected retry: %v", err)
	}
	b.close()
	b = fixtureBot(t, dir, "cli_fixture", []string{capDecision}, h, p)
	defer b.close()
	res, err := b.send(ctx, req)
	if err != nil || res.MessageID == "" {
		t.Fatalf("resumed send failed: %v", err)
	}
	if replay, err := b.send(ctx, req); err != nil || replay != res {
		t.Fatalf("replay did not return receipt: %+v %v", replay, err)
	}
	if len(p.uploads) != 2 || p.uploads[1].name != "test.txt" || len(p.sends) != 3 ||
		p.sends[0].kind != "image" || p.sends[2].kind != "file" || p.sends[1].uuid != p.sends[2].uuid ||
		p.sends[2].reply != "om_anchor" || p.sends[0].content != `{"image_key":"image_fixture"}` ||
		p.sends[2].content != `{"file_key":"file_fixture"}` {
		t.Fatal("media was re-uploaded, duplicated, or routed incorrectly")
	}

	a := b.current()
	group := req
	group.Ref, group.Chat, group.ReplyTo = "o_group", a.Binding.ID+"/oc_group", ""
	if err := b.onMessage(a.endpoint, imEvent(a.AppID, "group", "oc_group", "om_group", a.Binding.Owner, "群消息", time.Now())); err != nil {
		t.Fatal(err)
	}
	if _, err := b.send(ctx, group); err == nil || err.Code != "cannot_send" || len(p.uploads) != 2 {
		t.Fatal("group send bypassed the media guard")
	}

	invalid := req
	invalid.Ref, invalid.Text = "o_invalid_media", "不能先发送这段文字"
	invalid.Files = []blob{{Data: "%%%"}}
	if _, err := b.send(ctx, invalid); err == nil || err.Code != "invalid_params" || len(p.sends) != 3 {
		t.Fatal("invalid media did not fail before visible sends")
	}
}

func TestMediaPlatformSizeLimits(t *testing.T) {
	toBase64 := func(n int) string {
		// Zero bytes have identical base64 triples, so the fixture needs no scratch buffer.
		return strings.Repeat("AAAA", n/3) + base64.StdEncoding.EncodeToString(make([]byte, n%3))
	}
	req := sendRequest{Images: []blob{{Mime: "image/png", Data: toBase64(maxImageBytes + 1)}}}
	parts, err := mediaPlan(req)
	if err != nil || parts[0].kind != "file" {
		t.Fatalf("oversized image should use the file API: %v", err)
	}
	req.Images = nil
	req.Files = []blob{{Data: toBase64(maxFileBytes + 1)}}
	if _, err := mediaPlan(req); err == nil || !strings.Contains(err.Message, "30 MB") {
		t.Fatalf("file limit did not produce link guidance: %v", err)
	}
}

func TestBindingTransitionPurgesOldDataAndRejectsLateWrites(t *testing.T) {
	h, p := &fixtureHost{}, &fixturePlatform{}
	b, req := pairedFixture(t, t.TempDir(), h, p)
	defer b.close()
	old := b.current()
	decisionFixture(t, b, req, time.Now().Add(time.Minute))
	assertBuckets := func(wantEntries bool) {
		t.Helper()
		if err := b.store.db.View(func(tx *bolt.Tx) error {
			for _, name := range bindingBuckets {
				filled := tx.Bucket([]byte(name)).Stats().KeyN != 0
				if filled != wantEntries {
					t.Errorf("%s contents after transition: got %v, want %v", name, filled, wantEntries)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	assertBuckets(true)
	proof, ep := pairStart(t, b, "cli_fixture")
	fresh := pairFinish(t, b, proof, ep, "ou_new", "oc_new")
	assertBuckets(false)
	if err := b.bindingPut(old, bucketSends, req.Ref, sendRecord{Done: true}); err != context.Canceled {
		t.Fatalf("obsolete generation wrote after rotation: %v", err)
	}
	if err := b.onMessage(fresh.endpoint, imEvent(fresh.AppID, "p2p", fresh.OwnerChat, "om_fresh", fresh.Binding.Owner, "请求", time.Now())); err != nil {
		t.Fatal(err)
	}
	if err := b.logout(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertBuckets(false)
}

func TestPersistedEventsWakeBothWorkersWithoutWaitingForPoll(t *testing.T) {
	h, p := &fixtureHost{}, &fixturePlatform{}
	responded := make(chan struct{}, 1)
	h.decide = func(decisionResponse) (decisionReceipt, error) {
		responded <- struct{}{}
		return decisionReceipt{State: "resolved", Option: 1}, nil
	}
	b := newBot(h, p)
	initializeFixture(t, b, t.TempDir(), "cli_fixture", []string{capDecision})
	defer b.close()
	proof, ep := pairStart(t, b, "cli_fixture")
	a := pairFinish(t, b, proof, ep, "ou_owner", "oc_private")
	m := imEvent(a.AppID, "p2p", a.OwnerChat, "om_wake", a.Binding.Owner, "回复", time.Now())
	if err := b.onMessage(a.endpoint, m); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for {
		h.mu.Lock()
		received := len(h.received) > 0
		h.mu.Unlock()
		if received {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("inbound wake did not interrupt the polling interval")
		}
		time.Sleep(time.Millisecond)
	}
	req := sendRequest{Ref: "o_wake", Chat: a.Binding.ID + "/" + a.OwnerChat, ReplyTo: "om_wake", Text: "确认", Kind: "answer"}
	card := decisionFixture(t, b, req, time.Now().Add(time.Minute))
	if _, err := b.onClick(a.endpoint, clickEvent(a, card, "1")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-responded:
	case <-time.After(time.Second):
		t.Fatal("click wake did not interrupt the polling interval")
	}
}

func TestUpgradePreservesCurrentBindingReceipts(t *testing.T) {
	dir := t.TempDir()
	h, p := &fixtureHost{}, &fixturePlatform{}
	b, req := pairedFixture(t, dir, h, p)
	first, rpcErr := b.send(context.Background(), req)
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	// Earlier releases did not track the active generation in BoltDB.
	if err := b.store.remove(bucketMeta, "binding"); err != nil {
		t.Fatal(err)
	}
	b.close()

	b = fixtureBot(t, dir, "cli_fixture", []string{capDecision}, h, p)
	defer b.close()
	if replay, err := b.send(context.Background(), req); err != nil || replay != first || len(p.sends) != 1 {
		t.Fatalf("upgrade lost the current receipt: %+v %v", replay, err)
	}
}
