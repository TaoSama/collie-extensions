package main

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	pairTTL      = 10 * time.Minute
	pairAttempts = 5
	pairPrefix   = "配对 "
)

type pairing struct {
	step         string
	appID        string
	code         string
	expires      time.Time
	started      time.Time
	attempts     int
	creds        credentials
	source       *endpoint
	target       *endpoint
	registration *registration
	fallback     string
}

func (b *bot) restore() {
	b.control.Lock()
	defer func() {
		b.mu.Lock()
		b.restoring = false
		b.control.Unlock()
		b.mu.Unlock()
		b.notify("status", "outbox")
	}()
	info, _, err := getRecord[botMetadata](b.store, bucketMeta, metadataKey)
	if err != nil {
		logFailure("无法读取机器人资料缓存")
		info = botMetadata{}
	}
	id, err := b.store.bindingID()
	if err != nil {
		b.setStartupError("无法读取已保存的机器人绑定")
		return
	}
	b.mu.Lock()
	b.metadata, b.savedBinding = info, binding{ID: id}
	b.mu.Unlock()
	creds, found, err := b.loadCredentials(b.ctx)
	if err != nil {
		b.setStartupError("无法读取机器人绑定，请重新配对")
		return
	}
	if err := b.store.retainBinding(creds.Binding.ID, found); err != nil {
		b.setStartupError("无法整理机器人绑定数据")
		return
	}
	b.mu.Lock()
	b.savedBinding = creds.Binding
	b.mu.Unlock()
	if !found {
		if b.reserveApp != nil && info.AppID != "" && !b.reserveApp(info.AppID) {
			b.setStartupError("此飞书应用已用于另一只机器人")
		}
		return
	}
	if b.reserveApp != nil && !b.reserveApp(creds.AppID) {
		b.setStartupError("此飞书应用已用于另一只机器人")
		return
	}
	if creds.RegisteredOwner {
		route, exists, err := getRecord[ownerRoute](b.store, bucketMeta, ownerRouteKey)
		if err != nil || exists && !route.valid() {
			b.setStartupError("无法恢复主人私聊路由，请重新登录")
			return
		}
		if exists {
			route.apply(&creds)
		}
	}
	if !b.multi && b.appID != "" && b.appID != creds.AppID {
		b.mu.Lock()
		b.pairingHint = "App ID 已变更，请重新登录并配对"
		b.mu.Unlock()
		return
	}
	// The saved binding came from a verified pairing. OpenAPI and the socket
	// authenticate independently, so restarting offline keeps the binding.
	ep := b.createEndpoint(creds.AppID, b.factory.open(creds.AppID, creds.Secret))
	b.mu.Lock()
	if info.AppID != creds.AppID {
		info = creds.metadata()
	}
	b.rememberMetadata(info)
	b.installLocked(creds, ep)
	b.mu.Unlock()
	b.listen(ep)
	signal(b.inboxWake)
	signal(b.clickWake)
}

func (b *bot) loadCredentials(ctx context.Context) (credentials, bool, error) {
	var blob secretBlob
	err := b.hostCall(ctx, "connector.secrets.load", contribution{b.secretKey}, &blob)
	if err != nil || blob.Data == "" {
		return credentials{}, false, err
	}
	raw, err := base64.StdEncoding.DecodeString(blob.Data)
	if err != nil {
		return credentials{}, false, err
	}
	var creds credentials
	err = json.Unmarshal(raw, &creds)
	if err != nil || !appIDPattern.MatchString(creds.AppID) || creds.Secret == "" ||
		!platformID(creds.BotID, "ou_") || !platformID(creds.Binding.Owner, "ou_") ||
		creds.Binding.Owner == creds.BotID || !safeID(creds.Binding.ID) || !creds.validOwnerRoute() ||
		creds.PairedAt.IsZero() || len(creds.CardKey) != 64 {
		return credentials{}, false, errors.New("机器人绑定数据无效")
	}
	return creds, true, nil
}

func (b *bot) setStartupError(message string) {
	b.mu.Lock()
	b.startError = message
	b.mu.Unlock()
	logFailure(message)
}

func (b *bot) clearPairingLocked() {
	if p := b.pairing; p != nil {
		if p.target != nil && (b.active == nil || p.target != b.active.endpoint) {
			p.target.cancel()
		}
		if b.releaseApp != nil && p.appID != "" && p.appID != b.metadata.AppID {
			b.releaseApp(p.appID)
		}
		b.pairing = nil
	}
}

func (b *bot) expirePairing() {
	if !b.control.TryLock() {
		return
	}
	defer b.control.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	if p := b.pairing; p != nil && !time.Now().Before(p.expires) {
		if p.registration != nil {
			p.registrationFallbackLocked("扫码步骤已过期")
			return
		}
		b.clearPairingLocked()
	}
}

func (b *bot) login(ctx context.Context, req loginParams) (loginStep, *rpcError) {
	if !b.control.TryLock() {
		return loginStep{}, failure("not_ready", "接入操作进行中")
	}
	var committed, attempted bool
	defer func() {
		b.control.Unlock()
		if committed {
			b.notify("status", "outbox")
		} else if attempted {
			b.notify("status")
		}
	}()
	b.mu.Lock()
	p := b.pairing
	if req.Config != nil && req.Step != "" {
		b.mu.Unlock()
		return loginStep{}, failure("invalid_params", "配置只能在开始登录时提交")
	}
	if req.AvatarURL != "" && req.Step != "" {
		b.mu.Unlock()
		return loginStep{}, failure("invalid_params", "头像只能在开始登录时提交")
	}
	if req.Step == "" {
		if req.Config != nil {
			config := *req.Config
			config.AppID = strings.TrimSpace(config.AppID)
			if config.AppID != "" && !appIDPattern.MatchString(config.AppID) ||
				config.LoginMethod != "" && config.LoginMethod != "create" && config.LoginMethod != "manual" {
				b.mu.Unlock()
				return loginStep{}, failure("invalid_params", "应用 App ID 或登录方式无效")
			}
			if b.metadata.AppID != "" && config.AppID != "" && config.AppID != b.metadata.AppID {
				b.mu.Unlock()
				return loginStep{}, failure("invalid_params", "请通过新增机器人接入其他应用")
			}
			b.appID = config.AppID
			b.createApp = config.LoginMethod != "manual" && config.AppID == ""
			b.signupName = strings.TrimSpace(config.SignupName)
			b.signupAvatar = strings.TrimSpace(config.SignupAvatar)
		}
		appID := b.appID
		if b.multi && b.metadata.AppID != "" {
			appID = b.metadata.AppID
		} else if b.createApp && appID == "" && b.active != nil {
			appID = b.active.AppID
		}
		create := b.createApp && appID == "" && b.active == nil
		avatar := req.AvatarURL
		if avatar == "" {
			avatar = b.signupAvatar
		}
		if create {
			if !validBotName(b.signupName) {
				b.mu.Unlock()
				return loginStep{}, failure("invalid_params", "请在设置中将创建时的机器人名称改为 64 字以内，且不含控制字符")
			}
			if avatar != "" && !validAvatarURL(avatar) {
				b.mu.Unlock()
				return loginStep{}, failure("invalid_params", "请在设置中填写有效的 HTTPS 头像链接，最多 512 字节")
			}
		}
		b.clearPairingLocked()
		step, err := randomHex(16)
		if err != nil {
			b.mu.Unlock()
			return loginStep{}, internalError("无法开始配对")
		}
		p = &pairing{step: step, appID: appID, expires: time.Now().Add(pairTTL)}
		b.pairing = p
		out := p.prompt("")
		b.mu.Unlock()
		if create {
			return b.startRegistration(ctx, p, avatar, req.AvatarURL != ""), nil
		}
		return out, nil
	}
	if p == nil || p.step != req.Step {
		b.mu.Unlock()
		return loginStep{}, failure("invalid_params", "配对步骤已过期，请重新打开登录")
	}
	if !time.Now().Before(p.expires) {
		if p.registration != nil {
			out := p.registrationFallbackLocked("扫码步骤已过期")
			b.mu.Unlock()
			return out, nil
		}
		b.mu.Unlock()
		return loginStep{}, failure("invalid_params", "配对步骤已过期，请重新打开登录")
	}
	if p.registration != nil {
		b.mu.Unlock()
		step, err := b.pollRegistration(ctx, p)
		committed = step.Done
		return step, err
	}
	if p.fallback != "" && req.Secret == "" {
		out := p.prompt(p.fallback)
		b.mu.Unlock()
		return out, nil
	}
	if p.appID == "" {
		id := strings.TrimSpace(req.Secret)
		if !appIDPattern.MatchString(id) {
			out := p.prompt("App ID 格式无效")
			b.mu.Unlock()
			return out, nil
		}
		p.appID = id
		out := p.prompt("")
		b.mu.Unlock()
		return out, nil
	}
	if p.target == nil {
		if !appIDPattern.MatchString(p.appID) || len(strings.TrimSpace(req.Secret)) < 8 || len(req.Secret) > 512 {
			out := p.prompt("请检查 App ID 和 App Secret")
			b.mu.Unlock()
			return out, nil
		}
		b.mu.Unlock()
		return b.preparePairing(ctx, p, strings.TrimSpace(req.Secret), "")
	}
	if !sameCode(strings.TrimSpace(req.Secret), p.code) || p.creds.Binding.Owner == "" {
		out := p.prompt("请从飞书私聊发送配对消息，然后在这里输入同一验证码")
		b.mu.Unlock()
		return out, nil
	}
	creds := p.creds
	creds.PairedAt = time.Now().UTC().Truncate(time.Millisecond)
	b.mu.Unlock()
	attempted = true
	step, err := b.commitPairing(ctx, p, creds)
	committed = step.Done
	return step, err
}

func (p *pairing) prompt(message string) loginStep {
	out := loginStep{Step: p.step, Kind: "secret", Error: message}
	switch {
	case p.appID == "":
		out.Label = "App ID"
		out.Hint = "输入飞书自建应用的 App ID。"
	case p.target == nil:
		out.Label = "App Secret"
		out.Hint = "输入飞书自建应用的 App Secret。"
	default:
		out.Label = "一次性配对验证码"
		out.Hint = "用主人账号在机器人私聊中发送「" + pairPrefix + p.code + "」，再在这里输入该验证码。验证码十分钟有效。"
	}
	return out
}

func (b *bot) preparePairing(ctx context.Context, p *pairing, secret, creator string) (loginStep, *rpcError) {
	api := b.factory.open(p.appID, secret)
	identityCtx, cancelIdentity := context.WithTimeout(ctx, apiTimeout)
	var info botInfo
	var err error
	if reader, ok := api.(botInfoReader); ok {
		info, err = reader.botInfo(identityCtx)
	} else {
		info.OpenID, err = api.identity(identityCtx)
	}
	botID := info.OpenID
	cancelIdentity()
	verifiedOwner := ""
	if err == nil && platformID(botID, "ou_") && p.registration != nil {
		switch {
		case creator == "":
			logFailure("飞书注册回退私聊配对 reason=missing_registration_owner platform_code=unavailable")
		case creator == botID || !platformID(creator, "ou_"):
			logFailure("飞书注册回退私聊配对 reason=invalid_registration_owner platform_code=unavailable")
		default:
			creatorCtx, cancelCreator := context.WithTimeout(ctx, apiTimeout)
			appCreator, checkErr := api.applicationCreator(creatorCtx)
			cancelCreator()
			switch {
			case checkErr != nil:
				var lookupErr creatorLookupError
				if errors.As(checkErr, &lookupErr) {
					logFailure(fmt.Sprintf("飞书注册回退私聊配对 %v", lookupErr))
				} else {
					logFailure("飞书注册回退私聊配对 reason=lookup_failed platform_code=unavailable")
				}
			case appCreator != creator:
				logFailure("飞书注册回退私聊配对 reason=creator_mismatch platform_code=0")
			default:
				verifiedOwner = creator
			}
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.pairing != p {
		return loginStep{}, failure("invalid_params", "配对已过期")
	}
	if err != nil || !platformID(botID, "ou_") {
		return p.prompt("无法验证应用凭证或获取机器人身份，请检查应用设置"), nil
	}
	if b.reserveApp != nil && !b.reserveApp(p.appID) {
		return loginStep{}, failure("invalid_params", "此飞书应用已用于另一只机器人")
	}
	code := ""
	if verifiedOwner == "" {
		var err error
		code, err = randomHex(12)
		if err != nil {
			return loginStep{}, internalError("无法生成配对验证码")
		}
	}
	id, err := randomHex(16)
	if err != nil {
		return loginStep{}, internalError("无法生成绑定标识")
	}
	key, err := randomHex(32)
	if err != nil {
		return loginStep{}, internalError("无法生成卡片校验密钥")
	}
	p.target = b.createEndpoint(p.appID, api)
	p.creds = credentials{
		AppID: p.appID, Secret: secret, BotID: botID, Name: info.Name, AvatarURL: info.AvatarURL,
		Binding: binding{ID: id, Owner: verifiedOwner}, CardKey: key,
		RegisteredApp:   p.registration != nil || b.multi && b.metadata.LoginMethod == "create",
		RegisteredOwner: verifiedOwner != "",
	}
	p.code, p.started = code, time.Now()
	p.expires = p.started.Add(pairTTL)
	if p.creds.RegisteredOwner {
		// Keep the socket offline until the verified binding has been saved.
		return loginStep{}, nil
	}
	p.source = p.target
	// Reuse the existing socket for proof when it can receive the code.
	// Otherwise try the new credentials while keeping the old socket intact.
	if old := b.active; old != nil && old.AppID == p.appID && old.endpoint.ctx.Err() == nil {
		switch {
		case old.BotID == botID && old.Secret == secret:
			p.target.cancel()
			p.source, p.target = old.endpoint, old.endpoint
		case old.BotID == botID && old.endpoint.online.Load():
			p.source = old.endpoint
		default:
			b.listen(p.target)
		}
	} else {
		b.listen(p.target)
	}
	return p.prompt(""), nil
}

func (b *bot) commitPairing(ctx context.Context, p *pairing, creds credentials) (loginStep, *rpcError) {
	if old := b.current(); b.multi && old != nil && old.AppID == creds.AppID && old.BotID == creds.BotID &&
		old.Binding.Owner == creds.Binding.Owner && old.Tenant == creds.Tenant &&
		old.OwnerTenant == creds.OwnerTenant && old.OwnerChat == creds.OwnerChat {
		creds.Binding.ID, creds.CardKey, creds.PairedAt = old.Binding.ID, old.CardKey, old.PairedAt
		// Preserve the existing first-route metadata for QR-created bots.
		creds.RegisteredOwner = old.RegisteredOwner
	}
	raw, err := json.Marshal(creds)
	if err != nil {
		return loginStep{}, internalError("无法编码机器人绑定")
	}
	blob := secretBlob{contribution{b.secretKey}, base64.StdEncoding.EncodeToString(raw)}
	if err := b.hostCall(ctx, "connector.secrets.save", blob, nil); err != nil {
		saved, found, readErr := b.loadCredentials(b.ctx)
		if readErr != nil {
			b.blockBinding()
			return loginStep{}, failure("internal", "绑定保存结果未知，请重新配对")
		}
		if !found || saved != creds {
			return loginStep{}, failure("internal", "无法保存机器人绑定，请重试")
		}
	}
	b.mu.Lock()
	if err := b.store.retainBinding(creds.Binding.ID, false); err != nil {
		b.disableLocked()
		b.startError, b.pairingHint = "绑定已保存，请重启扩展以恢复", ""
		b.mu.Unlock()
		return loginStep{}, internalError("无法整理旧绑定数据")
	}
	b.rememberMetadata(creds.metadata())
	b.installLocked(creds, p.target)
	b.pairing = nil
	b.mu.Unlock()
	if p.target != p.source {
		b.listen(p.target)
	}
	signal(b.inboxWake)
	signal(b.clickWake)
	return loginStep{Done: true, Account: "飞书机器人"}, nil
}

func (b *bot) logout(ctx context.Context) *rpcError {
	if !b.control.TryLock() {
		return failure("not_ready", "接入操作进行中")
	}
	defer func() {
		b.control.Unlock()
		b.notify("status")
	}()
	if err := b.hostCall(ctx, "connector.secrets.delete", contribution{b.secretKey}, nil); err != nil {
		_, found, readErr := b.loadCredentials(b.ctx)
		if readErr != nil {
			b.blockBinding()
			return failure("internal", "退出登录结果未知，请重试")
		}
		if found {
			return failure("internal", "无法删除机器人绑定，请重试")
		}
	}
	b.mu.Lock()
	b.disableLocked()
	b.savedBinding = binding{}
	b.startError, b.pairingHint = "", ""
	err := b.store.retainBinding("", false)
	b.mu.Unlock()
	if err != nil {
		return internalError("已退出登录，旧绑定数据待重启清理")
	}
	return nil
}

func (b *bot) blockBinding() {
	b.mu.Lock()
	b.disableLocked()
	b.startError, b.pairingHint = "绑定存储状态未知，请重新配对或退出登录", ""
	b.mu.Unlock()
}

func (b *bot) disableLocked() {
	b.clearPairingLocked()
	if old := b.active; old != nil {
		old.cancel()
		old.endpoint.cancel()
		b.active = nil
	}
}

func sameCode(got, expected string) bool {
	return subtle.ConstantTimeCompare([]byte(got), []byte(expected)) == 1
}
