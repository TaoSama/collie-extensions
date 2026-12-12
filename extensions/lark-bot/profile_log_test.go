package main

import (
	"bytes"
	"context"
	"log"
	"net/http"
	"strings"
	"testing"
	"time"
)

func captureProfileLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(previous) })
	return &buf
}

func TestProfileFailureLogThrottledByChatAndCategory(t *testing.T) {
	logs := captureProfileLogs(t)
	now := time.Unix(1_700_000_000, 0)
	r, clock := newClockResolver(t, now)
	denied := profileCallError("http_error", http.StatusForbidden, intPtr(feishuPermissionDenied))
	malformed := profileCallError("invalid_response", http.StatusOK, nil)

	for i := 0; i < 3; i++ {
		r.logProfileFailure("oc_a", denied)
	}
	r.logProfileFailure("oc_b", denied)
	r.logProfileFailure("oc_a", malformed)
	r.logProfileFailure("oc_a", denied) // same key inside the window: suppressed

	out := logs.String()
	if got := strings.Count(out, "profile lookup failed: http_error"); got != 2 {
		t.Fatalf("same chat/category must log once per window and other chats independently: %d lines\n%s", got, out)
	}
	if got := strings.Count(out, "profile lookup failed: invalid_response"); got != 1 {
		t.Fatalf("different category must log independently: %d\n%s", got, out)
	}
	if !strings.Contains(out, "http 403, code 99991672") {
		t.Fatalf("diagnostic must carry the classified profileError: %s", out)
	}

	*clock = now.Add(profileNegativeTTL + time.Second)
	r.logProfileFailure("oc_a", denied)
	if got := strings.Count(logs.String(), "profile lookup failed: http_error"); got != 3 {
		t.Fatalf("throttle window must expire with negativeTTL: %d\n%s", got, logs.String())
	}
}

func TestProfileFailureLogThrottleSeparatesHTTPStatuses(t *testing.T) {
	logs := captureProfileLogs(t)
	r, _ := newClockResolver(t, time.Unix(1_700_000_000, 0))

	r.logProfileFailure("oc_a", profileCallError("http_error", http.StatusForbidden, nil))
	r.logProfileFailure("oc_a", profileCallError("http_error", http.StatusServiceUnavailable, nil))

	out := logs.String()
	if got := strings.Count(out, "profile lookup failed: http_error"); got != 2 {
		t.Fatalf("403 and 503 must not share a throttle key: %d lines\n%s", got, out)
	}
	for _, want := range []string{"http 403", "http 503"} {
		if !strings.Contains(out, want) {
			t.Fatalf("HTTP status %q missing from diagnostics: %s", want, out)
		}
	}
}

func TestProfileSenderBatchFailureThrottlesAcrossUsers(t *testing.T) {
	logs := captureProfileLogs(t)
	r, _ := newClockResolver(t, time.Unix(1_700_000_000, 0))
	api := &countProfileAPI{userErr: profileCallError("request_transport_failed", 0, nil)}
	ctx := context.Background()

	// Distinct users miss the per-user negative cache and trigger two batches.
	r.senders(ctx, api, "oc_g", false, []string{"ou_1"})
	r.senders(ctx, api, "oc_g", false, []string{"ou_2"})
	if api.batchCalls.Load() != 2 {
		t.Fatalf("two batches expected, got %d", api.batchCalls.Load())
	}
	if got := strings.Count(logs.String(), "request_transport_failed"); got != 1 {
		t.Fatalf("same chat/category must be throttled across batches: %d\n%s", got, logs.String())
	}

	// A different category for the same chat is counted separately.
	r.memberNames(ctx, &countProfileAPI{memberErr: profileCallError("invalid_response", http.StatusOK, nil)}, "oc_g")
	if got := strings.Count(logs.String(), "invalid_response"); got != 1 {
		t.Fatalf("member category must log independently: %d\n%s", got, logs.String())
	}
}

func TestProfileFailureLogNeverContainsRawBodyOrToken(t *testing.T) {
	logs := captureProfileLogs(t)
	const rawSecret = "SENTINEL_RAW_BODY_TOKEN_9f3k2"
	sdk, _ := newProfileTestSDK(t, func(w http.ResponseWriter, r *http.Request) {
		if profileTokenHandler(t, w, r) {
			return
		}
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"code":99991672,"msg":"` + rawSecret + `"}`))
	})
	r := newProfileResolver()
	if got := r.chat(context.Background(), sdk, "oc_secret"); got != (chatProfile{}) {
		t.Fatalf("resolver should degrade to zero profile, got %+v", got)
	}
	out := logs.String()
	for _, want := range []string{"http_error", "http 403", "code 99991672"} {
		if !strings.Contains(out, want) {
			t.Fatalf("safe classification missing %q in %s", want, out)
		}
	}
	for _, secret := range []string{rawSecret, "test-token", "Bearer"} {
		if strings.Contains(out, secret) {
			t.Fatalf("profile log leaked sensitive value %q: %s", secret, out)
		}
	}
}

func TestEnrichQueuedMessagesLogsRealSaveError(t *testing.T) {
	logs := captureProfileLogs(t)
	p := &fixturePlatform{chatProfiles: map[string]chatProfile{"oc_group": {Name: "真实项目群"}}}
	b, _, a := pairedProfileBot(t, p, []string{capDecision})
	msg := message{
		ID: "om_save_err", ChatID: a.Binding.ID + "/oc_group", ChatKind: "group",
		Chat: "飞书群聊", Sender: "ou_member", Text: "正文",
	}
	if err := b.store.enqueue(a.Binding.ID, msg, time.Now(), nil); err != nil {
		t.Fatal(err)
	}
	queued, err := records[inboundRecord](b.store, bucketInbox)
	if err != nil || len(queued) != 1 {
		t.Fatalf("queued record missing: len=%d err=%v", len(queued), err)
	}
	if err := b.store.db.Close(); err != nil {
		t.Fatal(err)
	}

	b.enrichQueuedMessages(a, b.profiles, queued)
	out := logs.String()
	if !strings.Contains(out, "无法保存补全后的飞书消息资料") {
		t.Fatalf("save failure category missing: %s", out)
	}
	if !strings.Contains(out, "database not open") {
		t.Fatalf("save log must carry the real store error: %s", out)
	}
}

func intPtr(v int) *int { return &v }
