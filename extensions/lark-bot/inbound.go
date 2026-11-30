package main

import (
	"encoding/json"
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
	var learned bool
	b.mu.Lock()
	defer func() {
		b.mu.Unlock()
		if learned {
			b.notify("status")
		}
	}()
	if strings.HasPrefix(strings.TrimSpace(in.Text), pairPrefix) {
		if in.ChatKind == "dm" {
			b.provePairingLocked(ep, in)
		}
		return nil
	}
	a := b.active
	if a == nil || a.endpoint != ep || in.Sender == a.BotID || in.at.Before(a.PairedAt) {
		return nil
	}
	owner := in.Sender == a.Binding.Owner
	var firstRoute *ownerRoute
	if a.RegisteredOwner && a.OwnerChat == "" {
		if !owner || in.ChatKind != "dm" {
			return nil
		}
		firstRoute = &ownerRoute{Chat: in.chat, Tenant: in.tenant, OwnerTenant: in.senderTenant}
		updated := *a
		firstRoute.apply(&updated.credentials)
		a = &updated
	}
	if a.Tenant != in.tenant {
		return nil
	}
	if owner && in.senderTenant != "" && a.OwnerTenant != "" && in.senderTenant != a.OwnerTenant {
		return nil
	}
	if in.ChatKind == "dm" && (!owner || a.OwnerChat != in.chat) {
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

func (b *bot) deliverInbox() {
	a := b.current()
	if a == nil {
		return
	}
	queued, err := records[inboundRecord](b.store, bucketInbox)
	if err != nil {
		logFailure("无法读取入站队列")
		return
	}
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
