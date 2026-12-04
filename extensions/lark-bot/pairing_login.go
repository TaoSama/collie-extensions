package main

import (
	"context"
	"strings"
	"time"
)

func (b *bot) login(ctx context.Context, req loginParams) (loginStep, *rpcError) {
	if !b.control.TryLock() {
		return loginStep{}, failure("not_ready", "接入操作进行中")
	}
	if req.Step == "" {
		defer b.control.Unlock()
		return b.startLogin(ctx, req)
	}
	return b.continueLogin(ctx, req)
}

func (b *bot) configureLoginLocked(config botConfig) {
	b.appID = strings.TrimSpace(config.AppID)
	b.createApp = config.LoginMethod != "manual" && b.appID == ""
	b.signupName = strings.TrimSpace(config.SignupName)
	b.signupAvatar = strings.TrimSpace(config.SignupAvatar)
}

func (b *bot) startLogin(ctx context.Context, req loginParams) (loginStep, *rpcError) {
	b.mu.Lock()
	if req.Config != nil {
		config := *req.Config
		appID := strings.TrimSpace(config.AppID)
		if appID != "" && !appIDPattern.MatchString(appID) ||
			config.LoginMethod != "" && config.LoginMethod != "create" && config.LoginMethod != "manual" {
			b.mu.Unlock()
			return loginStep{}, failure("invalid_params", "应用 App ID 或登录方式无效")
		}
		if b.metadata.AppID != "" && appID != "" && appID != b.metadata.AppID {
			b.mu.Unlock()
			return loginStep{}, failure("invalid_params", "请通过新增机器人接入其他应用")
		}
		b.configureLoginLocked(config)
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
	p := &pairing{step: step, appID: appID, expires: time.Now().Add(pairTTL)}
	b.setPairingLocked(p)
	out := p.prompt("")
	b.mu.Unlock()
	if create {
		return b.startRegistration(ctx, p, avatar, req.AvatarURL != ""), nil
	}
	return out, nil
}

// continueLogin releases control before sending any status notifications.
func (b *bot) continueLogin(ctx context.Context, req loginParams) (loginStep, *rpcError) {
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
	if req.Config != nil {
		b.mu.Unlock()
		return loginStep{}, failure("invalid_params", "配置只能在开始登录时提交")
	}
	if req.AvatarURL != "" {
		b.mu.Unlock()
		return loginStep{}, failure("invalid_params", "头像只能在开始登录时提交")
	}
	if p == nil || p.step != req.Step {
		b.mu.Unlock()
		return loginStep{}, failure("invalid_params", "配对步骤已过期，请重新打开登录")
	}
	if !time.Now().Before(p.expires) {
		if p.registration != nil {
			out := b.registrationFallbackLocked(p, "扫码步骤已过期")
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
