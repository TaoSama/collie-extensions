package main

import (
	"context"
	"net/url"
	"strings"
)

const metadataKey = "bot-profile"

type botMetadata struct {
	AppID       string `json:"app_id,omitempty"`
	Name        string `json:"name,omitempty"`
	AvatarURL   string `json:"avatar_url,omitempty"`
	LoginMethod string `json:"login_method,omitempty"`
}

func (c credentials) metadata() botMetadata {
	method := "manual"
	if c.RegisteredApp || c.RegisteredOwner {
		method = "create"
	}
	return botMetadata{AppID: c.AppID, Name: c.Name, AvatarURL: c.AvatarURL, LoginMethod: method}
}

type botInfo struct {
	OpenID    string `json:"open_id"`
	Name      string `json:"app_name"`
	AvatarURL string `json:"avatar_url"`
}

type botInfoReader interface {
	botInfo(context.Context) (botInfo, error)
}

func validBotAvatar(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Port() != "" || !validAvatarURL(raw) {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return strings.HasSuffix(host, ".feishucdn.com") || strings.HasSuffix(host, ".feishu.cn") || strings.HasSuffix(host, ".feishu.net")
}

func (b *bot) rememberMetadata(info botMetadata) {
	if b.metadata == info {
		return
	}
	if err := b.store.put(bucketMeta, metadataKey, info); err != nil {
		logFailure("无法保存机器人资料缓存")
	}
	b.metadata = info
}

func (b *bot) connectionChanged(ep *endpoint, online bool) {
	b.mu.Lock()
	current := b.active
	changed := ep.online.Swap(online) != online && current != nil && current.endpoint == ep
	if changed && online {
		if !current.metadataVerified {
			b.startMetadataRefreshLocked(current)
		}
		current.metadataVerified = false
	}
	b.mu.Unlock()
	if changed {
		b.notify("status")
	}
}

func (b *bot) startMetadataRefreshLocked(a *session) {
	b.metadataRevision++
	revision := b.metadataRevision
	b.run(func() { b.refreshMetadata(a, revision) })
}

func (b *bot) refreshMetadata(a *session, revision uint64) {
	reader, ok := a.endpoint.api.(botInfoReader)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(a.ctx, apiTimeout)
	defer cancel()
	info, err := reader.botInfo(ctx)
	if err != nil || info.OpenID != a.BotID {
		return
	}
	b.mu.Lock()
	current := b.active
	if current == nil || current.ctx != a.ctx || b.metadataRevision != revision {
		b.mu.Unlock()
		return
	}
	data := current.metadata()
	data.Name, data.AvatarURL = info.Name, info.AvatarURL
	changed := b.metadata != data
	b.rememberMetadata(data)
	b.mu.Unlock()
	if changed {
		b.notify("status")
	}
}
