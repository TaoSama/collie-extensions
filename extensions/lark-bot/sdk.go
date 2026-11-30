package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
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
	info, err := sdk.botInfo(ctx)
	return info.OpenID, err
}

func (sdk *sdkBot) botInfo(ctx context.Context) (botInfo, error) {
	token, err := sdk.tenantToken(ctx)
	if err != nil {
		return botInfo{}, errCredential
	}
	resp, err := larkcore.Request(ctx, &larkcore.ApiReq{
		HttpMethod: http.MethodGet, ApiPath: "/open-apis/bot/v3/info",
		SupportedAccessTokenTypes: []larkcore.AccessTokenType{larkcore.AccessTokenTypeTenant},
	}, sdk.config, larkcore.WithTenantAccessToken(token))
	var body struct {
		Code *int    `json:"code"`
		Bot  botInfo `json:"bot"`
	}
	if err != nil || resp == nil || resp.StatusCode != http.StatusOK || json.Unmarshal(resp.RawBody, &body) != nil ||
		body.Code == nil || *body.Code != 0 || !platformID(body.Bot.OpenID, "ou_") {
		return botInfo{}, errCredential
	}
	body.Bot.Name = strings.TrimSpace(body.Bot.Name)
	if !validBotName(body.Bot.Name) {
		body.Bot.Name = ""
	}
	if !validBotAvatar(body.Bot.AvatarURL) {
		body.Bot.AvatarURL = ""
	}
	return body.Bot, nil
}

// creatorLookupError contains only diagnostics safe to report to the host.
type creatorLookupError struct {
	reason string
	status int
	code   *int
}

func (e creatorLookupError) Error() string {
	if e.code == nil {
		return fmt.Sprintf("reason=%s http_status=%d platform_code=unavailable", e.reason, e.status)
	}
	return fmt.Sprintf("reason=%s http_status=%d platform_code=%d", e.reason, e.status, *e.code)
}

func (sdk *sdkBot) applicationCreator(ctx context.Context) (string, error) {
	token, err := sdk.tenantToken(ctx)
	if err != nil {
		return "", creatorLookupError{reason: "tenant_token_unavailable"}
	}
	query := larkcore.QueryParams{}
	query.Set("user_id_type", "open_id")
	query.Set("lang", "zh_cn")
	resp, err := larkcore.Request(ctx, &larkcore.ApiReq{
		HttpMethod: http.MethodGet, ApiPath: "/open-apis/application/v6/applications/:app_id",
		PathParams: larkcore.PathParams{"app_id": sdk.config.AppId}, QueryParams: query,
		SupportedAccessTokenTypes: []larkcore.AccessTokenType{larkcore.AccessTokenTypeTenant},
	}, sdk.config, larkcore.WithTenantAccessToken(token))
	if err != nil {
		return "", creatorLookupError{reason: "request_failed"}
	}
	var body struct {
		Code *int `json:"code"`
		Data struct {
			App struct {
				ID      string `json:"app_id"`
				Creator string `json:"creator_id"`
			} `json:"app"`
		} `json:"data"`
	}
	decodeErr := json.Unmarshal(resp.RawBody, &body)
	failure := creatorLookupError{status: resp.StatusCode, code: body.Code}
	switch {
	case resp.StatusCode != http.StatusOK:
		failure.reason = "http_error"
	case decodeErr != nil || body.Code == nil:
		failure.reason = "invalid_response"
	case *body.Code != 0:
		failure.reason = "platform_error"
	case body.Data.App.ID != sdk.config.AppId:
		failure.reason = "unexpected_application"
	case !platformID(body.Data.App.Creator, "ou_"):
		failure.reason = "invalid_creator"
	default:
		return body.Data.App.Creator, nil
	}
	return "", failure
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
	if err != nil {
		return "", fmt.Errorf("%w: %v", errCredential, registrationTransportError(err))
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%w: HTTP %d", errCredential, resp.StatusCode)
	}
	if err := json.Unmarshal(resp.RawBody, &body); err != nil {
		return "", fmt.Errorf("%w: invalid token response (%T)", errCredential, err)
	}
	if body.Code == nil {
		return "", fmt.Errorf("%w: missing platform code", errCredential)
	}
	if *body.Code != 0 || body.Token == "" || body.Expire <= 0 {
		return "", fmt.Errorf("%w: platform code %d", errCredential, *body.Code)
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
	wait := wsRetryStart
	for ctx.Err() == nil {
		var connected atomic.Bool
		ready := func() {
			connected.Store(true)
			online(true)
		}
		client := larkws.NewClient(sdk.config.AppId, sdk.config.AppSecret, larkws.WithDomain(sdk.config.BaseUrl),
			larkws.WithLogger(quietLogger{}), larkws.WithEventHandler(events), larkws.WithHttpClient(sdk.config.HttpClient),
			larkws.WithOnReady(ready), larkws.WithOnReconnected(ready),
			larkws.WithOnDisconnected(func() { online(false) }), larkws.WithOnReconnecting(func() { online(false) }))
		err := client.Start(ctx)
		online(false)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			logFailure("飞书长连接失败，稍后重试")
		}
		delay, next := wsBackoff(wait, connected.Load())
		wait = next
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

const wsRetryStart = 2 * time.Second

func wsBackoff(wait time.Duration, connected bool) (delay, next time.Duration) {
	if connected {
		wait = wsRetryStart
	}
	return wait, min(wait*2, time.Minute)
}

func expiredToken(code int) bool {
	return code == 99991661 || code == 99991663 || code == 99991664
}

func (sdk *sdkBot) withTenant(ctx context.Context, call func(string) (string, *rpcError)) (string, *rpcError) {
	for attempt := 0; attempt < 2; attempt++ {
		token, err := sdk.tenantToken(ctx)
		if err != nil {
			return "", failure("not_ready", "飞书凭证暂不可用")
		}
		id, rpcErr := call(token)
		if rpcErr == nil || rpcErr.Code != "token_expired" {
			return id, rpcErr
		}
		sdk.invalidateToken(token)
	}
	return "", failure("not_ready", "飞书凭证暂不可用")
}

func (sdk *sdkBot) send(ctx context.Context, chat, replyTo, uuid string, p payload) (string, *rpcError) {
	return sdk.withTenant(ctx, func(token string) (string, *rpcError) {
		return sdk.sendWithToken(ctx, token, chat, replyTo, uuid, p)
	})
}

func (sdk *sdkBot) sendWithToken(ctx context.Context, token, chat, replyTo, uuid string, p payload) (string, *rpcError) {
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
		return sendOutcome(resp.StatusCode, resp.Code, id)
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
	return sendOutcome(resp.StatusCode, resp.Code, id)
}

func sendOutcome(httpStatus, code int, id string) (string, *rpcError) {
	switch {
	case httpStatus >= 200 && httpStatus < 300 && code == 0 && platformID(id, "om_"):
		return id, nil
	case httpStatus >= 200 && httpStatus < 500 && expiredToken(code):
		return "", failure("token_expired", "飞书凭证需刷新")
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
	if expiredToken(resp.Code) {
		sdk.invalidateToken(token)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || resp.Code != 0 {
		return failure("not_ready", "飞书拒绝更新卡片")
	}
	return nil
}

func (sdk *sdkBot) upload(ctx context.Context, media attachment) (string, *rpcError) {
	return sdk.withTenant(ctx, func(token string) (string, *rpcError) {
		opt := larkcore.WithTenantAccessToken(token)
		if media.kind == "image" {
			body := larkim.NewCreateImageReqBodyBuilder().ImageType("message").Image(media.reader()).Build()
			resp, err := sdk.im.Image.Create(ctx, larkim.NewCreateImageReqBuilder().Body(body).Build(), opt)
			if err != nil {
				return "", failure("not_ready", "暂时无法上传飞书图片")
			}
			var key string
			if resp.Data != nil {
				key = get(resp.Data.ImageKey)
			}
			return uploadOutcome(resp.StatusCode, resp.Code, key)
		}
		body := larkim.NewCreateFileReqBodyBuilder().FileType("stream").FileName(media.name).File(media.reader()).Build()
		resp, err := sdk.im.File.Create(ctx, larkim.NewCreateFileReqBuilder().Body(body).Build(), opt)
		if err != nil {
			return "", failure("not_ready", "暂时无法上传飞书文件")
		}
		var key string
		if resp.Data != nil {
			key = get(resp.Data.FileKey)
		}
		return uploadOutcome(resp.StatusCode, resp.Code, key)
	})
}

func uploadOutcome(status, code int, key string) (string, *rpcError) {
	switch {
	case status >= 200 && status < 300 && code == 0 && key != "":
		return key, nil
	case status >= 200 && status < 500 && expiredToken(code):
		return "", failure("token_expired", "飞书凭证需刷新")
	case status >= 500 || status == http.StatusTooManyRequests || code == 0:
		return "", failure("not_ready", "飞书附件上传暂不可用")
	default:
		return "", failure("cannot_send", "飞书拒绝上传附件，请检查文件格式及应用权限")
	}
}
