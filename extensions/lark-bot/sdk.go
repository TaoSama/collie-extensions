package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

const feishu = "https://open.feishu.cn"

var errCredential = errors.New("无法验证飞书应用凭证")

type sdkFactory struct {
	baseURL string
	client  *http.Client
}

type sdkBot struct {
	config      *larkcore.Config
	im          *larkim.V1
	authMu      sync.Mutex
	token       string
	tokenExpiry time.Time
}

// SDK log messages may include packet content and credential-bearing URLs.
type quietLogger struct{}

func (quietLogger) Debug(context.Context, ...any) {}
func (quietLogger) Info(context.Context, ...any)  {}
func (quietLogger) Warn(context.Context, ...any)  {}
func (quietLogger) Error(context.Context, ...any) {}

func (factory sdkFactory) open(appID, secret string) platform {
	base := factory.baseURL
	if base == "" {
		base = feishu
	}
	client := factory.client
	if client == nil {
		client = &http.Client{
			Timeout:       apiTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	config := &larkcore.Config{BaseUrl: base, AppId: appID, AppSecret: secret,
		AppType: larkcore.AppTypeSelfBuilt, HttpClient: client, Logger: quietLogger{}}
	larkcore.NewSerialization(config)
	return &sdkBot{config: config, im: larkim.New(config)}
}

func (sdk *sdkBot) identity(ctx context.Context) (string, error) {
	token, err := sdk.tenantToken(ctx)
	if err != nil {
		return "", errCredential
	}
	resp, err := larkcore.Request(ctx, &larkcore.ApiReq{
		HttpMethod: http.MethodGet, ApiPath: "/open-apis/bot/v3/info",
		SupportedAccessTokenTypes: []larkcore.AccessTokenType{larkcore.AccessTokenTypeTenant},
	}, sdk.config, larkcore.WithTenantAccessToken(token))
	var body struct {
		Code *int `json:"code"`
		Bot  struct {
			OpenID string `json:"open_id"`
		} `json:"bot"`
	}
	if err != nil || resp.StatusCode != http.StatusOK || json.Unmarshal(resp.RawBody, &body) != nil ||
		body.Code == nil || *body.Code != 0 || !platformID(body.Bot.OpenID, "ou_") {
		return "", errCredential
	}
	return body.Bot.OpenID, nil
}

func (sdk *sdkBot) tenantToken(ctx context.Context) (string, error) {
	sdk.authMu.Lock()
	defer sdk.authMu.Unlock()
	if sdk.token != "" && time.Now().Before(sdk.tokenExpiry) {
		return sdk.token, nil
	}
	resp, err := larkcore.Request(ctx, &larkcore.ApiReq{
		HttpMethod: http.MethodPost, ApiPath: "/open-apis/auth/v3/tenant_access_token/internal",
		Body: map[string]string{"app_id": sdk.config.AppId, "app_secret": sdk.config.AppSecret},
	}, sdk.config)
	var body struct {
		Code   *int   `json:"code"`
		Token  string `json:"tenant_access_token"`
		Expire int    `json:"expire"`
	}
	if err != nil || resp.StatusCode != http.StatusOK || json.Unmarshal(resp.RawBody, &body) != nil ||
		body.Code == nil || *body.Code != 0 || body.Token == "" || body.Expire <= 0 {
		return "", errCredential
	}
	sdk.token = body.Token
	sdk.tokenExpiry = time.Now().Add(time.Duration(max(0, body.Expire-60)) * time.Second)
	return sdk.token, nil
}

func (sdk *sdkBot) invalidateToken(token string) {
	sdk.authMu.Lock()
	defer sdk.authMu.Unlock()
	if sdk.token == token {
		sdk.token = ""
	}
}

func (sdk *sdkBot) listen(ctx context.Context, messageHandler func(*larkim.P2MessageReceiveV1) error,
	clickHandler func(*callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error), online func(bool)) {
	events := dispatcher.NewEventDispatcher("", "")
	events.Config.Logger = quietLogger{}
	events.OnP2MessageReceiveV1(func(_ context.Context, event *larkim.P2MessageReceiveV1) error { return messageHandler(event) })
	events.OnP2CardActionTrigger(func(_ context.Context, event *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
		return clickHandler(event)
	})
	wait := 2 * time.Second
	for ctx.Err() == nil {
		client := larkws.NewClient(sdk.config.AppId, sdk.config.AppSecret, larkws.WithDomain(sdk.config.BaseUrl),
			larkws.WithLogger(quietLogger{}), larkws.WithEventHandler(events), larkws.WithHttpClient(sdk.config.HttpClient),
			larkws.WithOnReady(func() { online(true) }), larkws.WithOnReconnected(func() { online(true) }),
			larkws.WithOnDisconnected(func() { online(false) }), larkws.WithOnReconnecting(func() { online(false) }))
		err := client.Start(ctx)
		online(false)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			logFailure("飞书长连接失败，稍后重试")
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
			wait = min(wait*2, time.Minute)
		}
	}
}

func (sdk *sdkBot) send(ctx context.Context, chat, replyTo, uuid string, p payload) (string, *rpcError) {
	token, err := sdk.tenantToken(ctx)
	if err != nil {
		return "", failure("not_ready", "飞书凭证暂不可用")
	}
	opt := larkcore.WithTenantAccessToken(token)
	if replyTo != "" {
		body := larkim.NewReplyMessageReqBodyBuilder().MsgType(p.kind).Content(p.content).Uuid(uuid).Build()
		resp, err := sdk.im.Message.Reply(ctx, larkim.NewReplyMessageReqBuilder().MessageId(replyTo).Body(body).Build(), opt)
		if err != nil {
			return "", failure("uncertain", "飞书回复结果不明")
		}
		id := ""
		if resp.Data != nil {
			id = get(resp.Data.MessageId)
		}
		return sdk.sendOutcome(token, resp.StatusCode, resp.Code, id)
	}
	body := larkim.NewCreateMessageReqBodyBuilder().ReceiveId(chat).MsgType(p.kind).Content(p.content).Uuid(uuid).Build()
	resp, err := sdk.im.Message.Create(ctx, larkim.NewCreateMessageReqBuilder().ReceiveIdType("chat_id").Body(body).Build(), opt)
	if err != nil {
		return "", failure("uncertain", "飞书发信结果不明")
	}
	id := ""
	if resp.Data != nil {
		id = get(resp.Data.MessageId)
	}
	return sdk.sendOutcome(token, resp.StatusCode, resp.Code, id)
}

func (sdk *sdkBot) sendOutcome(token string, httpStatus, code int, id string) (string, *rpcError) {
	switch {
	case httpStatus >= 200 && httpStatus < 300 && code == 0 && platformID(id, "om_"):
		return id, nil
	case code == 99991661 || code == 99991663 || code == 99991664:
		sdk.invalidateToken(token)
		return "", failure("not_ready", "飞书凭证需刷新")
	case httpStatus == http.StatusTooManyRequests || code == 230020:
		return "", failure("not_ready", "飞书发信限频")
	case httpStatus >= 500 || httpStatus < 200 || httpStatus >= 300 && httpStatus < 400 || code == 0 || code == 230049:
		return "", failure("uncertain", "飞书发信结果不明")
	case code == 230025 || code == 230099 || code == 230054:
		return "", failure("card_rejected", "飞书未接受卡片内容")
	default:
		return "", failure("cannot_send", "飞书拒绝发信，请检查应用权限和会话")
	}
}

func (sdk *sdkBot) update(ctx context.Context, messageID string, p payload) *rpcError {
	token, err := sdk.tenantToken(ctx)
	if err != nil {
		return failure("not_ready", "更新卡片时飞书凭证暂不可用")
	}
	req := larkim.NewPatchMessageReqBuilder().MessageId(messageID).
		Body(larkim.NewPatchMessageReqBodyBuilder().Content(p.content).Build()).Build()
	resp, err := sdk.im.Message.Patch(ctx, req, larkcore.WithTenantAccessToken(token))
	if err != nil {
		return failure("not_ready", "无法更新飞书卡片")
	}
	if resp.Code == 99991661 || resp.Code == 99991663 || resp.Code == 99991664 {
		sdk.invalidateToken(token)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || resp.Code != 0 {
		return failure("not_ready", "飞书拒绝更新卡片")
	}
	return nil
}
