package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	registrationEndpoint = "https://accounts.feishu.net/oauth/v1/app/registration"
	registrationPage     = "https://open.feishu.cn/page/cli"
	defaultPollSeconds   = 5
	maxPollSeconds       = 60
	maxRegistrationBody  = 64 << 10
)

type appRegistrar struct {
	endpoint string
	client   *http.Client
}

var feishuRegistrar = appRegistrar{
	endpoint: registrationEndpoint,
	client: &http.Client{
		Timeout: apiTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	},
}

type registrationResponse struct {
	DeviceCode string `json:"device_code"`
	UserCode   string `json:"user_code"`
	Interval   int    `json:"interval"`
	ExpireIn   int    `json:"expire_in"`
	ExpiresIn  int    `json:"expires_in"`
	AppID      string `json:"client_id"`
	Secret     string `json:"client_secret"`
	Error      string `json:"error"`
	UserInfo   struct {
		Brand string `json:"tenant_brand"`
	} `json:"user_info"`
}

type registration struct {
	deviceCode string
	url        string
	interval   int
	nextPoll   time.Time
	secret     string
}

func (r appRegistrar) exchange(ctx context.Context, form url.Values) (registrationResponse, error) {
	var data registrationResponse
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return data, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := r.client.Do(req)
	if err != nil {
		return data, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxRegistrationBody+1))
	if err != nil {
		return data, err
	}
	if len(body) > maxRegistrationBody {
		return data, errors.New("应用注册响应过大")
	}
	if err := json.Unmarshal(body, &data); err != nil {
		return data, err
	}
	// Poll errors such as authorization_pending may come with HTTP 400.
	if resp.StatusCode >= 500 || (resp.StatusCode != http.StatusOK && data.Error == "") {
		return registrationResponse{}, errors.New("飞书应用注册请求失败")
	}
	return data, nil
}

func (b *bot) startRegistration(ctx context.Context, p *pairing) loginStep {
	data, err := b.registrar.exchange(ctx, url.Values{
		"action":            {"begin"},
		"archetype":         {"PersonalAgent"},
		"auth_method":       {"client_secret"},
		"request_user_info": {"open_id tenant_brand"},
	})
	if err != nil || data.Error != "" || data.DeviceCode == "" || data.UserCode == "" {
		return p.prompt("无法开始扫码创建，请重试或输入已有应用的 App ID")
	}
	interval := data.Interval
	if interval <= 0 {
		interval = defaultPollSeconds
	}
	interval = min(interval, maxPollSeconds)
	seconds := data.ExpireIn
	if seconds <= 0 {
		seconds = data.ExpiresIn
	}
	expiry := pairTTL
	if seconds > 0 && seconds < int(pairTTL/time.Second) {
		expiry = time.Duration(seconds) * time.Second
	}
	now := time.Now()
	b.mu.Lock()
	p.expires = now.Add(expiry)
	p.registration = &registration{
		deviceCode: data.DeviceCode,
		url:        registrationPage + "?" + url.Values{"user_code": {data.UserCode}}.Encode(),
		interval:   interval,
		nextPoll:   now.Add(time.Duration(interval) * time.Second),
	}
	b.mu.Unlock()
	return p.registrationPrompt("")
}

func (p *pairing) registrationPrompt(message string) loginStep {
	return loginStep{
		Step: p.step, Kind: "qr", URL: p.registration.url, Interval: p.registration.interval, Error: message,
		Label: "扫码创建飞书应用", Hint: "在飞书确认创建，完成后继续绑定机器人私聊。",
	}
}

// login holds control across each transition. Device codes and credentials stay
// in memory until the existing private-chat proof saves the binding.
func (b *bot) pollRegistration(ctx context.Context, p *pairing) (loginStep, *rpcError) {
	r := p.registration
	if time.Now().Before(r.nextPoll) {
		return p.registrationPrompt(""), nil
	}
	ctx, cancel := context.WithDeadline(ctx, p.expires)
	defer cancel()
	defer func() { r.nextPoll = time.Now().Add(time.Duration(r.interval) * time.Second) }()
	if r.secret == "" {
		data, err := b.registrar.exchange(ctx, url.Values{"action": {"poll"}, "device_code": {r.deviceCode}})
		if err != nil {
			r.interval = min(r.interval+1, maxPollSeconds)
			return p.registrationPrompt("暂时无法查询创建结果，稍后自动重试"), nil
		}
		switch {
		case data.UserInfo.Brand != "" && data.UserInfo.Brand != "feishu":
			return b.registrationFallback(p, "请使用飞书账号创建，或输入已有应用的 App ID"), nil
		case data.Error == "slow_down":
			r.interval = min(r.interval+5, maxPollSeconds)
			return p.registrationPrompt(""), nil
		case data.Error == "authorization_pending":
			return p.registrationPrompt(""), nil
		case data.Error == "expired_token" || data.Error == "invalid_grant":
			return b.registrationFallback(p, "二维码已过期，请重新登录扫码或输入已有应用的 App ID"), nil
		case data.Error == "access_denied":
			return b.registrationFallback(p, "已取消创建，可输入已有应用的 App ID"), nil
		case data.Error != "":
			return b.registrationFallback(p, "飞书未能创建应用，请重试或输入已有应用的 App ID"), nil
		case data.AppID == "" || data.Secret == "":
			return p.registrationPrompt(""), nil
		case !appIDPattern.MatchString(data.AppID) || strings.TrimSpace(data.Secret) == "" || len(data.Secret) > 512:
			return b.registrationFallback(p, "飞书返回的应用凭证无效，请重试或输入已有应用的 App ID"), nil
		}
		b.mu.Lock()
		p.appID = data.AppID
		r.secret = data.Secret
		b.mu.Unlock()
	}
	step, err := b.validatePairing(ctx, p, r.secret)
	if err != nil {
		return step, err
	}
	if step.Error != "" {
		return p.registrationPrompt("应用已创建，等待机器人身份可用。若持续等待，请在飞书开放平台检查应用状态"), nil
	}
	b.mu.Lock()
	p.registration = nil
	b.mu.Unlock()
	return step, nil
}

func (b *bot) registrationFallback(p *pairing, message string) loginStep {
	b.mu.Lock()
	defer b.mu.Unlock()
	p.registration = nil
	p.appID = ""
	p.expires = time.Now().Add(pairTTL)
	return p.prompt(message)
}
