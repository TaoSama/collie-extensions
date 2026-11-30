package main

import (
	"testing"
	"time"
)

func TestMultiBotUsesDistinctBindingsForSameGroupAndTopic(t *testing.T) {
	h := &scopedFixtureHost{secrets: make(map[string]secretBlob)}
	first, second := &fixturePlatform{}, &fixturePlatform{}
	m := startBotManager(t, h, multiFixtureFactory{"cli_first": first, "cli_second": second}, t.TempDir(), true)
	defer m.close()
	const chat, message = "oc_shared", "om_shared"
	topic := "omt_shared"
	bindings := make(map[string]string)
	for _, id := range []string{"first", "second"} {
		app, owner := "cli_"+id, "ou_"+id
		session := managedFixturePair(t, m, id, app, owner, "oc_"+id, &botConfig{AppID: app, LoginMethod: "manual"})
		event := imEvent(app, "group", chat, message, owner, "本群请求", time.Now())
		event.Event.Message.ThreadId = &topic
		bot, err := m.find(id, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := bot.onMessage(session.endpoint, event); err != nil {
			t.Fatal(err)
		}
		bindings[session.Binding.ID+"/"+chat] = owner
	}
	waitFor(t, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.received) == 2
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, got := range h.received {
		owner, ok := bindings[got.ChatID]
		if !ok || got.Thread != topic || got.ID != message || got.Sender != owner || got.Owner == nil || !*got.Owner {
			t.Errorf("unexpected route: %+v", got)
			continue
		}
		delete(bindings, got.ChatID)
	}
	if len(bindings) != 0 {
		t.Fatalf("missing routes: %v", bindings)
	}
}
