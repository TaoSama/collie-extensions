package main

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

func pairedProfileBot(t *testing.T, p *fixturePlatform, caps []string) (*bot, *fixtureHost, *session) {
	t.Helper()
	h := &fixtureHost{}
	b := fixtureBot(t, t.TempDir(), "cli_fixture", caps, h, p)
	t.Cleanup(b.close)
	proof, ep := pairStart(t, b, "cli_fixture")
	a := pairFinish(t, b, proof, ep, "ou_owner", "oc_private")
	return b, h, a
}

func TestProfileResolverResetsOnRebind(t *testing.T) {
	p := &fixturePlatform{}
	h := &fixtureHost{}
	b := fixtureBot(t, t.TempDir(), "cli_fixture", []string{capDecision}, h, p)
	t.Cleanup(b.close)
	proof, ep := pairStart(t, b, "cli_fixture")
	pairFinish(t, b, proof, ep, "ou_owner", "oc_private")
	previous := b.profiles
	previous.blockContacts()
	proof, ep = pairStart(t, b, "cli_second")
	pairFinish(t, b, proof, ep, "ou_owner", "oc_private")
	if b.profiles == previous || b.profiles.contactBlocked() {
		t.Fatal("new application binding inherited the previous profile cache")
	}
}

func TestRealtimeGroupMessageCarriesRealProfiles(t *testing.T) {
	p := &fixturePlatform{
		chatProfiles:   map[string]chatProfile{"oc_group": {Name: "真实项目群", Avatar: "https://sf3-cn.feishucdn.com/group.png"}},
		profilesByUser: map[string]userProfile{"ou_member": {Name: "陈敏", Avatar: "https://sf3-cn.feishucdn.com/member.png"}},
	}
	b, h, a := pairedProfileBot(t, p, []string{capDecision})
	event := imEvent("cli_fixture", "group", "oc_group", "om_group_1", "ou_member", "你好", time.Now())
	if err := b.onMessage(a.endpoint, event); err != nil {
		t.Fatal(err)
	}
	b.deliverInbox()
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.received) != 1 {
		t.Fatalf("expected one delivered message, got %d", len(h.received))
	}
	got := h.received[0]
	if got.Chat != "真实项目群" || got.ChatAvatar != "https://sf3-cn.feishucdn.com/group.png" {
		t.Fatalf("group identity not filled: chat=%q avatar=%q", got.Chat, got.ChatAvatar)
	}
	if got.SenderName != "陈敏" || got.SenderAvatar != "https://sf3-cn.feishucdn.com/member.png" {
		t.Fatalf("sender identity not filled: name=%q avatar=%q", got.SenderName, got.SenderAvatar)
	}
	if got.ChatID != a.Binding.ID+"/oc_group" {
		t.Fatalf("chat id lost binding prefix: %q", got.ChatID)
	}
}

func TestRealtimeQueueDefersAndPersistsBatchedProfiles(t *testing.T) {
	p := &fixturePlatform{
		chatProfiles: map[string]chatProfile{"oc_group": {Name: "批量项目群", Avatar: "https://s1-imfile.feishucdn.com/group.png"}},
		profilesByUser: map[string]userProfile{
			"ou_one": {Name: "成员一", Avatar: "https://s1-imfile.feishucdn.com/one.png"},
			"ou_two": {Name: "成员二", Avatar: "https://s1-imfile.feishucdn.com/two.png"},
		},
	}
	b, h, a := pairedProfileBot(t, p, []string{capDecision})
	for i, sender := range []string{"ou_one", "ou_two"} {
		event := imEvent("cli_fixture", "group", "oc_group", "om_batch_"+string(rune('a'+i)), sender, "你好", time.Now().Add(time.Duration(i)*time.Millisecond))
		if err := b.onMessage(a.endpoint, event); err != nil {
			t.Fatal(err)
		}
	}
	p.mu.Lock()
	callsBeforeDelivery := len(p.chatCalls) + len(p.userBatchCalls) + len(p.memberCalls)
	p.mu.Unlock()
	if callsBeforeDelivery != 0 {
		t.Fatalf("event acknowledgement performed profile network calls: %d", callsBeforeDelivery)
	}

	h.mu.Lock()
	h.receiveErr = failure("hub_unavailable", "offline")
	h.mu.Unlock()
	b.deliverInbox()
	queued, err := records[inboundRecord](b.store, bucketInbox)
	if err != nil {
		t.Fatal(err)
	}
	if len(queued) != 2 {
		t.Fatalf("transient delivery must retain both messages: %+v", queued)
	}
	for _, item := range queued {
		m := item.value.Message
		if m.Chat != "批量项目群" || m.ChatAvatar == "" || m.SenderName == "" || m.SenderAvatar == "" {
			t.Fatalf("queue was not enriched before host delivery: %+v", m)
		}
	}
	p.mu.Lock()
	if len(p.chatCalls) != 1 || len(p.userBatchCalls) != 1 || len(p.userBatchCalls[0]) != 2 {
		t.Fatalf("profiles were not batched: chats=%v users=%v", p.chatCalls, p.userBatchCalls)
	}
	p.mu.Unlock()

	h.mu.Lock()
	h.receiveErr = nil
	h.mu.Unlock()
	b.deliverInbox()
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.chatCalls) != 1 || len(p.userBatchCalls) != 1 {
		t.Fatalf("persisted profiles should be reused on retry: chats=%v users=%v", p.chatCalls, p.userBatchCalls)
	}
}

func TestRealtimeProfileFailuresDegradeWithoutBlocking(t *testing.T) {
	p := &fixturePlatform{
		chatProfileErr: &profileError{reason: "platform_error", status: 403},
		userProfileErr: &profileError{reason: "platform_error", status: 403},
		memberNamesErr: &profileError{reason: "platform_error", status: 403},
	}
	b, h, a := pairedProfileBot(t, p, []string{capDecision})
	event := imEvent("cli_fixture", "group", "oc_group", "om_group_2", "ou_member", "在吗", time.Now())
	if err := b.onMessage(a.endpoint, event); err != nil {
		t.Fatalf("profile failure must not fail ingestion: %v", err)
	}
	b.deliverInbox()
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.received) != 1 {
		t.Fatalf("message missing after degraded lookup: %d", len(h.received))
	}
	got := h.received[0]
	if got.Chat != "飞书群聊" || got.ChatAvatar != "" {
		t.Fatalf("group fallback wrong: %+v", got)
	}
	if got.SenderName != "" || got.SenderAvatar != "" {
		t.Fatalf("sender must stay empty on total failure: %+v", got)
	}
}

func TestInboxRecentBackfillsKnownIdentitiesAndChat(t *testing.T) {
	p := &fixturePlatform{
		chatProfiles: map[string]chatProfile{"oc_group": {Name: "回填群", Avatar: "https://sf3-cn.feishucdn.com/back.png"}},
		profilesByUser: map[string]userProfile{
			"ou_a": {Name: "成员A", Avatar: "https://sf3-cn.feishucdn.com/a.png"},
			"ou_b": {Name: "成员B", Avatar: "https://sf3-cn.feishucdn.com/b.png"},
		},
	}
	b, _, a := pairedProfileBot(t, p, []string{capDecision})
	fullChat := a.Binding.ID + "/oc_group"
	if err := b.store.put(bucketChats, fullChat, route{Kind: "group"}); err != nil {
		t.Fatal(err)
	}
	req := inboxRecentRequest{
		ChatID: fullChat,
		Known: []inboxKnownID{
			{ID: "om_old_1", Sender: "ou_a"},
			{ID: "om_old_2", Sender: "ou_b"},
			{ID: "om_bad", Sender: "not-an-open-id"},
			{ID: "bad-id", Sender: "ou_a"},
		},
	}
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	out, rpcErr := b.handle(context.Background(), methodInboxRecent, raw)
	if rpcErr != nil {
		t.Fatalf("inbox recent rejected: %+v", rpcErr)
	}
	result := out.(inboxRecentResult)
	if result.Chat == nil || result.Chat.Name != "回填群" || result.Chat.Avatar != "https://sf3-cn.feishucdn.com/back.png" {
		t.Fatalf("chat profile missing: %+v", result.Chat)
	}
	if len(result.Messages) != 2 {
		t.Fatalf("only valid known ids may be echoed, got %d: %+v", len(result.Messages), result.Messages)
	}
	byID := map[string]message{}
	for _, m := range result.Messages {
		if m.ChatID != fullChat {
			t.Fatalf("response chat_id mismatch: %q", m.ChatID)
		}
		byID[m.ID] = m
	}
	if byID["om_old_1"].SenderName != "成员A" || byID["om_old_1"].SenderAvatar == "" {
		t.Fatalf("known 1 not enriched: %+v", byID["om_old_1"])
	}
	if byID["om_old_2"].SenderName != "成员B" {
		t.Fatalf("known 2 not enriched: %+v", byID["om_old_2"])
	}
}

func newProfileRaceBot(t *testing.T, h *fixtureHost, p *fixturePlatform) (*bot, *session) {
	t.Helper()
	b := newBot(h, p)
	store, err := openStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b.store = store
	ep := b.createEndpoint("cli_fixture", p)
	creds := credentials{AppID: "cli_fixture", Binding: binding{ID: "bind"}}
	b.mu.Lock()
	b.installLocked(creds, ep)
	a := b.active
	b.mu.Unlock()
	t.Cleanup(b.close)
	return b, a
}

func TestInboxRecentConcurrentRebinding(t *testing.T) {
	p := &fixturePlatform{chatProfiles: map[string]chatProfile{"oc_group": {Name: "并发群"}}}
	b, a := newProfileRaceBot(t, &fixtureHost{}, p)
	if err := b.store.put(bucketChats, "bind/oc_group", route{Kind: "group"}); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var writer sync.WaitGroup
	writer.Add(1)
	go func() {
		defer writer.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			b.mu.Lock()
			b.installLocked(a.credentials, a.endpoint)
			b.mu.Unlock()
		}
	}()
	defer func() {
		close(stop)
		writer.Wait()
	}()

	for i := 0; i < 100; i++ {
		if _, rpcErr := b.inboxRecent(context.Background(), inboxRecentRequest{ChatID: "bind/oc_group"}); rpcErr != nil {
			t.Fatalf("concurrent recent failed: %+v", rpcErr)
		}
	}
}

func TestDeliverInboxConcurrentProfileReplacement(t *testing.T) {
	h := &fixtureHost{receiveErr: failure("hub_unavailable", "offline")}
	b, a := newProfileRaceBot(t, h, &fixturePlatform{})
	msg := message{ID: "om_race", ChatID: "bind/oc_group", Chat: "飞书群聊", ChatKind: "group", Sender: "ou_member", Text: "正文"}
	if err := b.store.enqueue(a.Binding.ID, msg, time.Now(), nil); err != nil {
		t.Fatal(err)
	}

	// Keep the session alive while replacing the resolver exactly as
	// installLocked does; cancelling it would short-circuit profile enrichment.
	stop := make(chan struct{})
	var writer sync.WaitGroup
	writer.Add(1)
	go func() {
		defer writer.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			b.mu.Lock()
			b.profiles = newProfileResolver()
			b.mu.Unlock()
		}
	}()
	defer func() {
		close(stop)
		writer.Wait()
	}()

	for i := 0; i < 100; i++ {
		b.deliverInbox()
	}
}

func TestInboxRecentWireShapeMatchesContract(t *testing.T) {
	req := inboxRecentRequest{ChatID: "bind1/oc_g", Known: []inboxKnownID{{ID: "om_1", Sender: "ou_a"}}}
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	var reqMap map[string]any
	if err := json.Unmarshal(raw, &reqMap); err != nil {
		t.Fatal(err)
	}
	if reqMap["chat_id"] != "bind1/oc_g" {
		t.Fatalf("chat_id tag wrong: %s", raw)
	}
	known := reqMap["known"].([]any)
	if known[0].(map[string]any)["id"] != "om_1" || known[0].(map[string]any)["sender"] != "ou_a" {
		t.Fatalf("known item shape wrong: %s", raw)
	}
	result := inboxRecentResult{
		Messages: []message{{ID: "om_1", ChatID: "bind1/oc_g", Sender: "ou_a", SenderName: "甲", SenderAvatar: "https://sf3-cn.feishucdn.com/a.png"}},
		Chat:     &inboxChatInfo{Name: "群", Avatar: "https://sf3-cn.feishucdn.com/g.png"},
	}
	out, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var resMap map[string]any
	if err := json.Unmarshal(out, &resMap); err != nil {
		t.Fatal(err)
	}
	chat := resMap["chat"].(map[string]any)
	if chat["name"] != "群" || chat["avatar"] == "" {
		t.Fatalf("chat shape wrong: %s", out)
	}
	msg := resMap["messages"].([]any)[0].(map[string]any)
	for _, key := range []string{"id", "chat_id", "sender", "sender_name", "sender_avatar"} {
		if _, ok := msg[key]; !ok {
			t.Fatalf("message missing %s: %s", key, out)
		}
	}
}

func TestInboxRecentRejectsUnknownBinding(t *testing.T) {
	b, _, _ := pairedProfileBot(t, &fixturePlatform{}, []string{capDecision})
	req := inboxRecentRequest{ChatID: "deadbeef/oc_group", Known: []inboxKnownID{{ID: "om_x", Sender: "ou_a"}}}
	raw, _ := json.Marshal(req)
	if _, rpcErr := b.handle(context.Background(), methodInboxRecent, raw); rpcErr == nil || rpcErr.Code != "not_signed_in" {
		t.Fatalf("expected not_signed_in for foreign binding, got %+v", rpcErr)
	}
}

func TestInboxRecentMultiBotRoutesByBinding(t *testing.T) {
	h := &scopedFixtureHost{secrets: make(map[string]secretBlob)}
	first := &fixturePlatform{
		chatProfiles:   map[string]chatProfile{"oc_shared": {Name: "一群"}},
		profilesByUser: map[string]userProfile{"ou_member": {Name: "一群成员"}},
	}
	second := &fixturePlatform{
		chatProfiles:   map[string]chatProfile{"oc_shared": {Name: "二群", Avatar: "https://sf3-cn.feishucdn.com/two.png"}},
		profilesByUser: map[string]userProfile{"ou_member": {Name: "二群成员", Avatar: "https://sf3-cn.feishucdn.com/two-m.png"}},
	}
	factory := multiFixtureFactory{"cli_first": first, "cli_second": second}
	m := startBotManager(t, h, factory, t.TempDir(), true)
	defer m.close()
	s1 := managedFixturePair(t, m, "first", "cli_first", "ou_first", "oc_first", &botConfig{AppID: "cli_first", LoginMethod: "manual"})
	s2 := managedFixturePair(t, m, "second", "cli_second", "ou_second", "oc_second", &botConfig{AppID: "cli_second", LoginMethod: "manual"})

	// Mark the shared group as a group chat in the second bot's store.
	secondBot, err := m.find("second", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := secondBot.store.put(bucketChats, s2.Binding.ID+"/oc_shared", route{Kind: "group"}); err != nil {
		t.Fatal(err)
	}
	req := inboxRecentRequest{
		ChatID: s2.Binding.ID + "/oc_shared",
		Known:  []inboxKnownID{{ID: "om_shared", Sender: "ou_member"}},
	}
	out, rpcErr := managerCall(t, m, methodInboxRecent, req)
	if rpcErr != nil {
		t.Fatalf("manager inbox recent failed: %+v", rpcErr)
	}
	result := out.(inboxRecentResult)
	if result.Chat == nil || result.Chat.Name != "二群" {
		t.Fatalf("wrong bot chat profile selected: %+v", result.Chat)
	}
	if len(result.Messages) != 1 || result.Messages[0].SenderName != "二群成员" ||
		result.Messages[0].SenderAvatar != "https://sf3-cn.feishucdn.com/two-m.png" {
		t.Fatalf("wrong bot sender profile selected: %+v", result.Messages)
	}
	first.mu.Lock()
	firstChatCalls, firstUserCalls := len(first.chatCalls), len(first.userCalls)
	first.mu.Unlock()
	if firstChatCalls != 0 || firstUserCalls != 0 {
		t.Fatalf("first bot must not serve second binding: chat=%d user=%d", firstChatCalls, firstUserCalls)
	}
	// The same request against the first binding selects the first bot.
	req.ChatID = s1.Binding.ID + "/oc_shared"
	firstBot, err := m.find("first", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := firstBot.store.put(bucketChats, s1.Binding.ID+"/oc_shared", route{Kind: "group"}); err != nil {
		t.Fatal(err)
	}
	out, rpcErr = managerCall(t, m, methodInboxRecent, req)
	if rpcErr != nil {
		t.Fatalf("first binding failed: %+v", rpcErr)
	}
	result = out.(inboxRecentResult)
	if result.Chat == nil || result.Chat.Name != "一群" || result.Messages[0].SenderName != "一群成员" {
		t.Fatalf("first binding mismatch: %+v %+v", result.Chat, result.Messages)
	}
}
