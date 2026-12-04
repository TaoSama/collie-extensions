package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"syscall"
	"time"
)

const (
	registrationEndpoint = "https://accounts.feishu.net/oauth/v1/app/registration"
	registrationPage     = "https://open.feishu.cn/page/launcher"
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
	DeviceCode      string `json:"device_code"`
	UserCode        string `json:"user_code"`
	VerificationURL string `json:"verification_uri_complete"`
	Interval        int    `json:"interval"`
	ExpireIn        int    `json:"expire_in"`
	ExpiresIn       int    `json:"expires_in"`
	AppID           string `json:"client_id"`
	Secret          string `json:"client_secret"`
	Error           string `json:"error"`
	UserInfo        struct {
		Brand  string `json:"tenant_brand"`
		OpenID string `json:"open_id"`
	} `json:"user_info"`
}

type registration struct {
	deviceCode   string
	url          string
	interval     int
	nextPoll     time.Time
	secret       string
	creator      string
	hostedAvatar bool
}

// Transport errors can quote an untrusted redirect or response. Keep only
// structured diagnostics that cannot contain a request or response value.
func registrationTransportError(err error) error {
	var dns *net.DNSError
	var errno syscall.Errno
	var network net.Error
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &network) && network.Timeout():
		return context.DeadlineExceeded
	case errors.As(err, &dns):
		return errors.New("DNS lookup failed")
	case errors.As(err, &errno):
		return errno
	}
	var request *url.Error
	if errors.As(err, &request) {
		err = request.Err
	}
	return fmt.Errorf("transport error (%T)", err)
}

var registrationErrorCode = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

func logRegistrationFailure(stage string, data registrationResponse, err error) {
	code := data.Error
	if code != "" && (!registrationErrorCode.MatchString(code) || code == data.Secret ||
		code == data.DeviceCode || code == data.UserCode || code == data.AppID || code == data.UserInfo.OpenID) {
		code = "invalid_error_code"
	}
	logFailure(fmt.Sprintf("飞书应用注册 %s 失败 code=%q err=%v", stage, code, err))
}

func (r appRegistrar) exchange(ctx context.Context, form url.Values) (registrationResponse, error) {
	var data registrationResponse
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return data, registrationTransportError(err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := r.client.Do(req)
	if err != nil {
		return data, registrationTransportError(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxRegistrationBody+1))
	if err != nil {
		return data, registrationTransportError(err)
	}
	if len(body) > maxRegistrationBody {
		return data, errors.New("应用注册响应过大")
	}
	if err := json.Unmarshal(body, &data); err != nil {
		return registrationResponse{}, fmt.Errorf("invalid registration JSON (%T)", err)
	}
	// Poll errors such as authorization_pending may come with HTTP 400.
	if resp.StatusCode >= 500 || (resp.StatusCode != http.StatusOK && data.Error == "") {
		return data, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return data, nil
}

func (b *bot) startRegistration(ctx context.Context, p *pairing, avatar string, hostedAvatar bool) loginStep {
	data, err := b.registrar.exchange(ctx, url.Values{
		"action":            {"begin"},
		"archetype":         {"PersonalAgent"},
		"auth_method":       {"client_secret"},
		"request_user_info": {"open_id tenant_brand"},
	})
	if err == nil && data.Error == "" && (data.DeviceCode == "" || data.UserCode == "") {
		err = errors.New("registration response missing device_code or user_code")
	}
	if err != nil || data.Error != "" {
		logRegistrationFailure("begin", data, err)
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
	link, err := registrationLink(data.VerificationURL, data.UserCode, b.signupName, avatar)
	if err != nil {
		logRegistrationFailure("begin", data, err)
		return p.prompt("无法生成飞书扫码链接，请重试或输入已有应用的 App ID")
	}
	now := time.Now()
	b.mu.Lock()
	b.setPairingExpiryLocked(p, now.Add(expiry))
	p.registration = &registration{
		deviceCode:   data.DeviceCode,
		url:          link,
		interval:     interval,
		nextPoll:     now.Add(time.Duration(interval) * time.Second),
		hostedAvatar: hostedAvatar,
	}
	b.mu.Unlock()
	return p.registrationPrompt("")
}

func (p *pairing) registrationPrompt(message string) loginStep {
	r := p.registration
	if r.secret != "" && r.hostedAvatar {
		return loginStep{Step: p.step, Kind: "qr", Interval: r.interval, Error: message,
			Hint: "正在核对机器人身份并绑定", RegistrationComplete: true}
	}
	return loginStep{
		Step: p.step, Kind: "qr", URL: r.url, Interval: r.interval, Error: message,
		Label: "扫码创建飞书应用", Hint: "在飞书确认创建，完成后继续绑定机器人私聊。",
		RegistrationComplete: r.secret != "",
		RegistrationTTL:      max(1, int(time.Until(p.expires).Seconds()+1)),
	}
}

type registrationPollResult struct {
	appID    string
	secret   string
	creator  string
	backoff  int
	retry    string
	fallback string
}

func (r appRegistrar) poll(ctx context.Context, deviceCode string) registrationPollResult {
	data, err := r.exchange(ctx, url.Values{"action": {"poll"}, "device_code": {deviceCode}})
	// A malformed response may echo the submitted device code in error.
	if data.Error == deviceCode {
		data.Error = "invalid_error_code"
	}
	if err != nil {
		logRegistrationFailure("poll", data, err)
		return registrationPollResult{backoff: 1, retry: "暂时无法查询创建结果，稍后自动重试"}
	}
	switch {
	case data.UserInfo.Brand != "" && data.UserInfo.Brand != "feishu":
		return registrationPollResult{fallback: "请使用飞书账号创建"}
	case data.Error == "slow_down":
		return registrationPollResult{backoff: 5}
	case data.Error == "authorization_pending":
		return registrationPollResult{}
	case data.Error == "expired_token" || data.Error == "invalid_grant":
		return registrationPollResult{fallback: "二维码已过期"}
	case data.Error == "access_denied":
		return registrationPollResult{fallback: "已取消创建"}
	case data.Error != "":
		logRegistrationFailure("poll", data, nil)
		return registrationPollResult{fallback: "飞书未能创建应用"}
	}
	var result registrationPollResult
	if appIDPattern.MatchString(data.AppID) {
		result.appID = data.AppID
	}
	if data.AppID == "" || data.Secret == "" {
		return result
	}
	if result.appID == "" || strings.TrimSpace(data.Secret) == "" || len(data.Secret) > 512 {
		logRegistrationFailure("poll", data, errors.New("invalid application credentials"))
		result.fallback = "飞书返回的应用凭证无效"
		return result
	}
	result.secret, result.creator = data.Secret, data.UserInfo.OpenID
	return result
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
	nextInterval := 0
	defer func() {
		if nextInterval == 0 {
			nextInterval = r.interval
		}
		r.nextPoll = time.Now().Add(time.Duration(nextInterval) * time.Second)
	}()
	if r.secret == "" {
		result := b.registrar.poll(ctx, r.deviceCode)
		if result.appID != "" {
			b.mu.Lock()
			p.appID = result.appID
			b.mu.Unlock()
		}
		if result.fallback != "" {
			return b.registrationFallback(p, result.fallback), nil
		}
		if result.secret == "" {
			r.interval = min(r.interval+result.backoff, maxPollSeconds)
			return p.registrationPrompt(result.retry), nil
		}
		r.secret, r.creator = result.secret, result.creator
		if r.hostedAvatar {
			// Release the public link before waiting on bot identity or binding.
			r.url = ""
			nextInterval = 1
			created := p.registrationPrompt("")
			created.Interval = nextInterval
			return created, nil
		}
	}
	if p.target == nil {
		step, err := b.preparePairing(ctx, p, r.secret, r.creator)
		if err != nil {
			return step, err
		}
		if step.Error != "" {
			return p.registrationPrompt("应用已创建，等待机器人身份可用。若持续等待，请在飞书开放平台检查应用状态"), nil
		}
		if !p.creds.RegisteredOwner {
			b.mu.Lock()
			p.registration = nil
			b.mu.Unlock()
			return step, nil
		}
	}

	creds := p.creds
	creds.PairedAt = time.Now().UTC().Truncate(time.Millisecond)
	step, err := b.commitPairing(ctx, p, creds)
	if err != nil {
		b.mu.RLock()
		retry := b.pairing == p
		b.mu.RUnlock()
		if retry {
			return p.registrationPrompt("暂时无法保存登录，请稍后重试"), nil
		}
	}
	return step, err
}

func (b *bot) registrationFallback(p *pairing, message string) loginStep {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.registrationFallbackLocked(p, message)
}

func (b *bot) registrationFallbackLocked(p *pairing, message string) loginStep {
	if p.target != nil {
		// A save failure can leave an unused endpoint attached to this step.
		p.target.cancel()
		p.target, p.source = nil, nil
		p.creds = credentials{}
	}
	p.registration = nil
	b.setPairingExpiryLocked(p, time.Now().Add(pairTTL))
	if p.appID == "" {
		p.fallback = message + "。可输入已有应用的 App ID，或关闭后重新扫码。"
	} else {
		p.fallback = message + "。请在飞书开放平台查看该应用的 App Secret，填入后继续配对。"
	}
	return p.prompt(p.fallback)
}
