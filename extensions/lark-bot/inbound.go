package main

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	bolt "go.etcd.io/bbolt"
)

const maxInboundText = 32 << 10

var (
	mentionKey      = regexp.MustCompile(`@_user_[0-9]+|@_all`)
	validMentionKey = regexp.MustCompile(`^(@_user_[0-9]+|@_all)$`)
)

type incoming struct {
	appID        string
	tenant       string
	senderTenant string
	message
	at   time.Time
	chat string
}

type route struct {
	Kind string `json:"kind"`
}

type inboundRecord struct {
	BindingID string  `json:"binding_id"`
	Message   message `json:"message"`
}

type inboundReceipt struct {
	Route string `json:"route"`
}

func get(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func parseMessage(event *larkim.P2MessageReceiveV1) (incoming, bool) {
	if event == nil || event.EventV2Base == nil || event.EventV2Base.Header == nil ||
		event.Event == nil || event.Event.Message == nil || event.Event.Sender == nil {
		return incoming{}, false
	}
	m, s := event.Event.Message, event.Event.Sender
	if s.SenderId == nil || get(s.SenderType) != "user" || !platformID(get(s.SenderId.OpenId), "ou_") ||
		!platformID(get(m.MessageId), "om_") || !platformID(get(m.ChatId), "oc_") || event.EventV2Base.Header.TenantKey == "" {
		return incoming{}, false
	}
	var kind string
	switch get(m.ChatType) {
	case "p2p":
		kind = "dm"
	case "group":
		kind = "group"
	default:
		return incoming{}, false
	}
	millis, err := strconv.ParseInt(get(m.CreateTime), 10, 64)
	if err != nil || millis <= 0 {
		return incoming{}, false
	}
	at := time.UnixMilli(millis).UTC()
	if at.After(time.Now().Add(2 * time.Minute)) {
		return incoming{}, false
	}
	out := message{ID: get(m.MessageId), ChatKind: kind, Sender: get(s.SenderId.OpenId), At: at.Format(time.RFC3339Nano)}
	if thread := get(m.ThreadId); kind == "group" && safeID(thread) {
		out.Thread = thread
	}
	if get(m.MessageType) == "text" {
		var body struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal([]byte(get(m.Content)), &body); err != nil {
			return incoming{}, false
		}
		out.Text = body.Text
	} else {
		out.Unsupported = []string{"此消息类型暂不支持"}
	}
	return incoming{appID: event.EventV2Base.Header.AppID, tenant: event.EventV2Base.Header.TenantKey,
		senderTenant: get(s.TenantKey), message: out, at: at, chat: get(m.ChatId)}, true
}

func applyMentions(m *message, mentions []*larkim.MentionEvent, botID string) {
	byKey := make(map[string]*larkim.MentionEvent, len(mentions))
	other := false
	for _, mention := range mentions {
		if mention == nil || mention.Id == nil || !validMentionKey.MatchString(get(mention.Key)) {
			other = true
			continue
		}
		key := get(mention.Key)
		if _, duplicate := byKey[key]; duplicate {
			byKey[key] = nil
			other = true
			continue
		}
		byKey[key] = mention
	}
	m.Text = mentionKey.ReplaceAllStringFunc(m.Text, func(key string) string {
		mention := byKey[key]
		if mention == nil {
			return key
		}
		delete(byKey, key)
		if get(mention.Id.OpenId) == botID && key != "@_all" {
			m.Addressed = true
			return ""
		}
		other = true
		if name := get(mention.Name); name != "" {
			return "@" + name
		}
		return key
	})
	m.OtherMention = new(bool)
	*m.OtherMention = other || len(byKey) > 0
	m.Text = strings.TrimSpace(m.Text)
}

func (b *bot) onMessage(ep *endpoint, event *larkim.P2MessageReceiveV1) error {
	in, valid := parseMessage(event)
	if !valid || in.appID != ep.appID || in.ChatKind == "group" && !b.decisions {
		return nil
	}
	if strings.HasPrefix(strings.TrimSpace(in.Text), pairPrefix) {
		b.mu.Lock()
		defer b.mu.Unlock()
		if in.ChatKind == "dm" {
			b.provePairingLocked(ep, in)
		}
		return nil
	}
	b.mu.Lock()
	learned := false
	defer func() {
		b.mu.Unlock()
		if learned {
			b.notify("status")
		}
	}()
	a, owner, firstRoute, ok := gateInbound(b.active, ep, &in)
	if !ok {
		return nil
	}
	in.ChatID = a.Binding.ID + "/" + in.chat
	in.Chat = "飞书群聊"
	if in.ChatKind == "dm" {
		in.Chat = "飞书私聊"
		if b.metadata.Name != "" {
			in.Chat = b.metadata.Name
		}
		in.ChatAvatar = b.metadata.AvatarURL
	}
	human := true
	in.Owner, in.HumanSender = &owner, &human
	applyMentions(&in.message, event.Event.Message.Mentions, a.BotID)
	if len(in.Text) > maxInboundText {
		end := maxInboundText
		for !utf8.RuneStart(in.Text[end]) {
			end--
		}
		in.Text = in.Text[:end] + "…"
	}
	if err := b.store.enqueue(a.Binding.ID, in.message, in.at, firstRoute); err != nil {
		logFailure("无法持久保存飞书入站消息")
		return errInboundWrite
	}
	if firstRoute != nil {
		b.active = a
		learned = true
	}
	signal(b.inboxWake)
	return nil
}

// gateInbound applies the active-session, endpoint, pairing-time, owner,
// tenant and DM-route rules. For the first authenticated owner DM it returns
// a session copy carrying the established route and a firstRoute record.
func gateInbound(active *session, ep *endpoint, in *incoming) (*session, bool, *ownerRoute, bool) {
	if active == nil || active.endpoint != ep || in.Sender == active.BotID || in.at.Before(active.PairedAt) {
		return nil, false, nil, false
	}
	owner := in.Sender == active.Binding.Owner
	eff := active
	var firstRoute *ownerRoute
	if active.RegisteredOwner && active.OwnerChat == "" {
		if !owner || in.ChatKind != "dm" {
			return nil, false, nil, false
		}
		firstRoute = &ownerRoute{Chat: in.chat, Tenant: in.tenant, OwnerTenant: in.senderTenant}
		updated := *active
		firstRoute.apply(&updated.credentials)
		eff = &updated
	}
	if eff.Tenant != in.tenant {
		return nil, false, nil, false
	}
	if owner && in.senderTenant != "" && eff.OwnerTenant != "" && in.senderTenant != eff.OwnerTenant {
		return nil, false, nil, false
	}
	if in.ChatKind == "dm" && (!owner || eff.OwnerChat != in.chat) {
		return nil, false, nil, false
	}
	return eff, owner, firstRoute, true
}

func (b *bot) provePairingLocked(ep *endpoint, in incoming) {
	p := b.pairing
	if p == nil || p.source != ep || !time.Now().Before(p.expires) || in.at.Before(p.started.Truncate(time.Millisecond)) ||
		p.creds.Binding.Owner != "" || p.attempts >= pairAttempts || in.Sender == p.creds.BotID {
		return
	}
	code := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(in.Text), pairPrefix))
	if !sameCode(code, p.code) {
		p.attempts++
		return
	}
	p.creds.Binding.Owner = in.Sender
	p.creds.Tenant = in.tenant
	p.creds.OwnerTenant = in.senderTenant
	p.creds.OwnerChat = in.chat
}

func (s *store) enqueue(bindingID string, m message, at time.Time, firstRoute *ownerRoute) error {
	key := bindingID + "/" + m.ID
	return s.db.Update(func(tx *bolt.Tx) error {
		seen := tx.Bucket([]byte(bucketSeen))
		if seen.Get([]byte(key)) != nil {
			return nil
		}
		inbox := tx.Bucket([]byte(bucketInbox))
		if inbox.Stats().KeyN >= maxInbox {
			return errQueueFull
		}
		if firstRoute != nil {
			if err := putRecord(tx, bucketMeta, ownerRouteKey, firstRoute); err != nil {
				return err
			}
		}
		if err := putRecord(tx, bucketChats, m.ChatID, route{Kind: m.ChatKind}); err != nil {
			return err
		}
		if err := putRecord(tx, bucketSeen, key, inboundReceipt{Route: m.ChatID}); err != nil {
			return err
		}
		// The timestamp prefix preserves conversation order on replay.
		return putRecord(tx, bucketInbox, strconv.FormatInt(at.UnixMilli(), 10)+":"+key, inboundRecord{bindingID, m})
	})
}

type inboxProfileGroup struct {
	chatID    string
	kind      string
	indexes   []int
	senderIDs []string
	needChat  bool
}

// enrichQueuedMessages runs after the event has been acknowledged and saved.
// It resolves one chat profile and batches sender profiles per chat, then
// writes enriched queue records before delivery. Any failure leaves the
// original message eligible for delivery and retry.
func (b *bot) enrichQueuedMessages(a *session, resolver *profileResolver, queued []entry[inboundRecord]) {
	if a.endpoint == nil {
		return
	}
	ctx, cancel := context.WithTimeout(a.ctx, inboundProfileBudget)
	defer cancel()
	groups := make(map[string]*inboxProfileGroup)
	ordered := make([]*inboxProfileGroup, 0)
	for i := range queued {
		record := &queued[i].value
		if record.BindingID != a.Binding.ID {
			continue
		}
		m := &record.Message
		_, rawChat, ok := splitChatRef(m.ChatID)
		if !ok {
			continue
		}
		needChat := m.ChatKind == "group" && (m.Chat == "" || m.Chat == "飞书群聊" || m.ChatAvatar == "")
		needSender := platformID(m.Sender, "ou_") && (m.SenderName == "" || m.SenderAvatar == "")
		if !needChat && !needSender {
			continue
		}
		group := groups[m.ChatID]
		if group == nil {
			group = &inboxProfileGroup{chatID: rawChat, kind: m.ChatKind, needChat: needChat}
			groups[m.ChatID] = group
			ordered = append(ordered, group)
		}
		group.needChat = group.needChat || needChat
		group.indexes = append(group.indexes, i)
		if needSender {
			group.senderIDs = append(group.senderIDs, m.Sender)
		}
	}
	for _, group := range ordered {
		if ctx.Err() != nil {
			return
		}
		chat := chatProfile{}
		if group.needChat {
			chat = resolver.chat(ctx, a.endpoint.api, group.chatID)
		}
		profiles := resolver.senders(ctx, a.endpoint.api, group.chatID, group.kind == "group", group.senderIDs)
		updates := make(map[string]message)
		for _, index := range group.indexes {
			record := &queued[index].value
			m := &record.Message
			changed := false
			if group.kind == "group" {
				if (m.Chat == "" || m.Chat == "飞书群聊") && chat.Name != "" {
					m.Chat = chat.Name
					changed = true
				}
				if m.ChatAvatar == "" && chat.Avatar != "" {
					m.ChatAvatar = chat.Avatar
					changed = true
				}
			}
			profile := profiles[m.Sender]
			if m.SenderName == "" && profile.Name != "" {
				m.SenderName = profile.Name
				changed = true
			}
			if m.SenderAvatar == "" && profile.Avatar != "" {
				m.SenderAvatar = profile.Avatar
				changed = true
			}
			if changed {
				updates[queued[index].key] = *m
			}
		}
		if len(updates) > 0 {
			if err := b.updateQueuedMessages(a, updates); err != nil && !errors.Is(err, context.Canceled) && a.ctx.Err() == nil {
				resolver.logThrottled(group.chatID, "persist",
					"无法保存补全后的飞书消息资料 chat="+group.chatID+" err="+err.Error())
			}
		}
	}
}

// updateQueuedMessages commits one chat's profile-only changes in a single
// Bolt transaction. The binding and message identity guard against an
// active-session switch while directory requests were in flight.
func (b *bot) updateQueuedMessages(a *session, updates map[string]message) error {
	return b.bindingWrite(a, func(tx *bolt.Tx) error {
		for key, enriched := range updates {
			record, found, err := readRecord[inboundRecord](tx, bucketInbox, key)
			if err != nil {
				return err
			}
			if !found || record.BindingID != a.Binding.ID || record.Message.ID != enriched.ID || record.Message.ChatID != enriched.ChatID {
				continue
			}
			record.Message = enriched
			if err := putRecord(tx, bucketInbox, key, record); err != nil {
				return err
			}
		}
		return nil
	})
}

func (b *bot) deliverInbox() {
	a, resolver := b.currentWithProfiles()
	if a == nil {
		return
	}
	queued, err := records[inboundRecord](b.store, bucketInbox)
	if err != nil {
		logFailure("无法读取入站队列")
		return
	}
	b.enrichQueuedMessages(a, resolver, queued)
	for _, entry := range queued {
		if a.ctx.Err() != nil {
			return
		}
		if entry.value.BindingID == a.Binding.ID {
			err := b.hostCall(a.ctx, "channel.receive", receive{contribution{extensionID}, entry.value.Message}, nil)
			if err != nil {
				if transient(err) {
					return
				}
				logFailure("宿主拒绝入站消息")
			}
		}
		if err := b.store.remove(bucketInbox, entry.key); err != nil {
			logFailure("无法清理入站队列")
			return
		}
	}
}
