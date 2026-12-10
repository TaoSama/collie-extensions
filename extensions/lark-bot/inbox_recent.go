package main

import (
	"context"
	"encoding/json"
	"strings"
)

type inboxKnownID struct {
	ID     string `json:"id"`
	Sender string `json:"sender"`
}

type inboxRecentRequest struct {
	ChatID string         `json:"chat_id"`
	Before string         `json:"before,omitempty"`
	Known  []inboxKnownID `json:"known,omitempty"`
}

type inboxChatInfo struct {
	Name   string `json:"name,omitempty"`
	Avatar string `json:"avatar,omitempty"`
}

type inboxRecentResult struct {
	Messages []message      `json:"messages"`
	Chat     *inboxChatInfo `json:"chat,omitempty"`
}

// splitChatRef separates the binding prefix stored in every lark-bot chat
// address ("<bindingID>/<oc_chat_id>") from the native Feishu chat ID.
func splitChatRef(ref string) (bindingID, chatID string, ok bool) {
	bindingID, chatID, found := strings.Cut(ref, "/")
	if !found || bindingID == "" || chatID == "" {
		return "", "", false
	}
	return bindingID, chatID, true
}

func (b *bot) chatKind(fullChatID string) string {
	record, found, err := getRecord[route](b.store, bucketChats, fullChatID)
	if err != nil || !found {
		return ""
	}
	return record.Kind
}

// inboxRecent answers the host's optional known-message backfill. It never
// reads message history: only the identities the host already saved are
// enriched with directory names and avatars.
func (b *bot) inboxRecent(ctx context.Context, req inboxRecentRequest) (inboxRecentResult, *rpcError) {
	bindingID, rawChat, ok := splitChatRef(req.ChatID)
	if !ok || !safeID(bindingID) || !platformID(rawChat, "oc_") {
		return inboxRecentResult{}, failure("invalid_params", "缺少有效的会话标识")
	}
	b.mu.RLock()
	a := b.active
	meta := b.metadata
	resolver := b.profiles
	b.mu.RUnlock()
	if a == nil || a.Binding.ID != bindingID {
		return inboxRecentResult{}, missingBot()
	}
	api := a.endpoint.api

	ctx, cancel := context.WithTimeout(ctx, recentProfileBudget)
	defer cancel()

	result := inboxRecentResult{Messages: []message{}}
	kind := b.chatKind(req.ChatID)
	switch kind {
	case "dm":
		name := cleanProfileName(meta.Name)
		avatar := cleanProfileAvatar(meta.AvatarURL)
		if name != "" || avatar != "" {
			result.Chat = &inboxChatInfo{Name: name, Avatar: avatar}
		}
	default:
		chat := resolver.chat(ctx, api, rawChat)
		if chat.Name != "" || chat.Avatar != "" {
			result.Chat = &inboxChatInfo{Name: chat.Name, Avatar: chat.Avatar}
		}
	}

	valid := make([]inboxKnownID, 0, len(req.Known))
	senderIDs := make([]string, 0, len(req.Known))
	for _, known := range req.Known {
		// Only echo IDs the host explicitly supplied; never invent messages
		// or accept arbitrary IDs as a backfill target.
		if platformID(known.ID, "om_") && platformID(known.Sender, "ou_") {
			valid = append(valid, known)
			senderIDs = append(senderIDs, known.Sender)
		}
	}
	profiles := resolver.senders(ctx, api, rawChat, kind != "dm", senderIDs)
	for _, known := range valid {
		profile := profiles[known.Sender]
		result.Messages = append(result.Messages, message{
			ID:           known.ID,
			ChatID:       req.ChatID,
			Sender:       known.Sender,
			SenderName:   profile.Name,
			SenderAvatar: profile.Avatar,
		})
	}
	return result, nil
}

// inboxRecent routes the host's backfill request to the managed bot whose
// binding owns the chat prefix. The request carries no bot_id, so ChatID is
// the authoritative selector in multi-bot deployments.
func (m *botManager) inboxRecent(ctx context.Context, raw json.RawMessage) (any, *rpcError) {
	var req inboxRecentRequest
	if rpcErr := decodeParams(raw, &req); rpcErr != nil {
		return nil, rpcErr
	}
	bindingID, _, ok := splitChatRef(req.ChatID)
	if !ok || !safeID(bindingID) {
		return nil, failure("invalid_params", "缺少有效的会话标识")
	}
	var target *managedBot
	for _, b := range m.snapshot() {
		b.mu.RLock()
		a := b.active
		matched := a != nil && a.Binding.ID == bindingID
		b.mu.RUnlock()
		if matched {
			target = b
			break
		}
	}
	if target == nil {
		return nil, missingBot()
	}
	target.life.RLock()
	defer target.life.RUnlock()
	if target.removed {
		return nil, missingBot()
	}
	return target.handle(ctx, methodInboxRecent, raw)
}
