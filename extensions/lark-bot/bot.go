package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

const (
	rpcTimeout     = 8 * time.Second
	apiTimeout     = 10 * time.Second
	sendTimeout    = 25 * time.Second
	workerInterval = 2 * time.Second
)

var appIDPattern = regexp.MustCompile(`^cli_[a-zA-Z0-9]{1,80}$`)

type host interface {
	Call(context.Context, string, any, any) error
	Notify(string) error
}

type platformFactory interface {
	open(string, string) platform
}

type platform interface {
	identity(context.Context) (string, error)
	applicationCreator(context.Context) (string, error)
	listen(context.Context, func(*larkim.P2MessageReceiveV1) error, func(*callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error), func(bool))
	send(context.Context, string, string, string, payload) (string, *rpcError)
	update(context.Context, string, payload) *rpcError
	upload(context.Context, attachment) (string, *rpcError)
}

type credentials struct {
	AppID           string    `json:"app_id"`
	Secret          string    `json:"app_secret"`
	BotID           string    `json:"bot_id"`
	Tenant          string    `json:"tenant"`
	OwnerTenant     string    `json:"owner_tenant,omitempty"`
	Binding         binding   `json:"binding"`
	OwnerChat       string    `json:"owner_chat"`
	Name            string    `json:"name,omitempty"`
	AvatarURL       string    `json:"avatar_url,omitempty"`
	RegisteredApp   bool      `json:"registered_app,omitempty"`
	RegisteredOwner bool      `json:"registered_owner,omitempty"`
	PairedAt        time.Time `json:"paired_at"`
	CardKey         string    `json:"card_key"`
}

type endpoint struct {
	appID  string
	api    platform
	ctx    context.Context
	cancel context.CancelFunc
	online atomic.Bool
}

type session struct {
	credentials
	endpoint *endpoint
	ctx      context.Context
	cancel   context.CancelFunc
}

type bot struct {
	host       host
	factory    platformFactory
	registrar  appRegistrar
	secretKey  string
	multi      bool
	reserveApp func(string) bool
	releaseApp func(string)
	ctx        context.Context
	cancel     context.CancelFunc
	bg         sync.WaitGroup

	// Control operations can call out. Status and event handlers only take mu.
	control      sync.Mutex
	sends        sync.Map
	inboxWake    chan struct{}
	clickWake    chan struct{}
	mu           sync.RWMutex
	initialized  bool
	restoring    bool
	startError   string
	pairingHint  string
	savedBinding binding
	store        *store
	metadata     botMetadata
	appID        string
	createApp    bool
	signupName   string
	signupAvatar string
	decisions    bool
	active       *session
	pairing      *pairing
}

func newBot(host host, factory platformFactory) *bot {
	ctx, cancel := context.WithCancel(context.Background())
	return &bot{host: host, factory: factory, registrar: feishuRegistrar, secretKey: extensionID, ctx: ctx, cancel: cancel, inboxWake: make(chan struct{}, 1), clickWake: make(chan struct{}, 1)}
}

func (b *bot) close() {
	b.cancel()
	b.bg.Wait()
	if b.store != nil {
		if err := b.store.db.Close(); err != nil {
			logFailure("无法关闭扩展数据")
		}
	}
}

func (b *bot) run(fn func()) {
	b.bg.Add(1)
	go func() {
		defer b.bg.Done()
		fn()
	}()
}

func (b *bot) handle(ctx context.Context, method string, raw json.RawMessage) (any, *rpcError) {
	if method == "initialize" {
		var params initParams
		if err := decodeParams(raw, &params); err != nil {
			return nil, err
		}
		return b.initialize(params)
	}
	b.mu.RLock()
	initialized := b.initialized
	b.mu.RUnlock()
	if !initialized {
		return nil, failure("not_initialized", "扩展尚未初始化")
	}
	if method == "ping" {
		return struct{}{}, nil
	}
	var c contribution
	var update botProfileUpdate
	var profileErr *rpcError
	if method == "connector.bot_profile.update" {
		var profile struct {
			contribution
			botProfileUpdate
		}
		profileErr = decodeParams(raw, &profile)
		if profileErr == nil {
			c, update = profile.contribution, profile.botProfileUpdate
		}
	}
	// Keep contribution errors ahead of malformed profile fields.
	if method != "connector.bot_profile.update" || profileErr != nil {
		if err := decodeParams(raw, &c); err != nil {
			return nil, err
		}
	}
	if c.Contribution != "" && c.Contribution != extensionID {
		return nil, failure("no_contribution", "未知扩展接入项")
	}
	switch method {
	case "connector.status":
		return b.status(), nil
	case "connector.login.step":
		var req loginParams
		if err := decodeParams(raw, &req); err != nil {
			return nil, err
		}
		return b.login(ctx, req)
	case "connector.bot_profile.update":
		if profileErr != nil {
			return nil, profileErr
		}
		return struct{}{}, b.updateBotProfile(ctx, update)
	case "connector.logout":
		return struct{}{}, b.logout(ctx)
	case "channel.send":
		var req sendRequest
		if err := decodeParams(raw, &req); err != nil {
			return nil, err
		}
		return b.send(ctx, req)
	default:
		return nil, failure("unknown_method", "未知 RPC 方法")
	}
}

func (b *bot) initialize(p initParams) (any, *rpcError) {
	return b.initializeState(p, true)
}

func (b *bot) initializeState(p initParams, restore bool) (any, *rpcError) {
	if p.Protocol != 1 {
		return nil, failure("wrong_protocol", "需要 Collie 扩展协议 v1")
	}
	if p.Extension.ID != extensionID || !filepath.IsAbs(p.Extension.DataDir) {
		return nil, failure("invalid_params", "扩展标识或数据目录无效")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.initialized {
		return nil, failure("invalid_params", "扩展已初始化")
	}
	s, err := openStore(p.Extension.DataDir)
	if err != nil {
		return nil, internalError("无法打开扩展数据")
	}
	b.store = s
	b.appID = strings.TrimSpace(p.Config.AppID)
	b.createApp = p.Config.LoginMethod != "manual" && b.appID == ""
	b.signupName = strings.TrimSpace(p.Config.SignupName)
	b.signupAvatar = strings.TrimSpace(p.Config.SignupAvatar)
	b.decisions = slices.Contains(p.Host.Capabilities, capDecision)
	b.initialized, b.restoring = true, restore
	if restore {
		b.run(b.restore)
	}
	b.run(func() { b.work(b.inboxWake, b.deliverInbox) })
	b.run(func() { b.work(b.clickWake, b.deliverDecisions) })
	b.run(func() { b.work(nil, b.expirePairing) })
	return initResult{1, extensionID, version}, nil
}

func (b *bot) work(wake <-chan struct{}, tick func()) {
	timer := time.NewTicker(workerInterval)
	defer timer.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-timer.C:
			tick()
		case <-wake:
			tick()
		}
	}
}

func signal(wake chan<- struct{}) {
	select {
	case wake <- struct{}{}:
	default:
	}
}

func (b *bot) current() *session {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.active
}

func (b *bot) status() status {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.statusLocked()
}

func (b *bot) statusLocked() status {
	if b.restoring {
		return status{State: "not_signed_in", Detail: map[string]any{"phase": "正在恢复应用凭证"}}
	}
	if b.active == nil {
		st := status{State: "not_signed_in"}
		if saved := b.savedBinding; b.multi && saved.ID != "" {
			st.Binding = &saved
		}
		if b.pairingHint != "" {
			st.Error, st.Detail = b.pairingHint, map[string]any{"phase": b.pairingHint}
		} else if b.startError != "" {
			st.State, st.Error = "error", b.startError
		}
		return st
	}
	active := b.active
	phase := "长连接未就绪"
	online := active.endpoint.online.Load()
	if online {
		phase = "长连接已建立"
		if active.RegisteredOwner && active.OwnerChat == "" {
			phase += " · 等待主人首条私聊"
		}
	}
	return status{State: "ok", Account: "飞书机器人", AccountID: active.BotID,
		Binding: &active.Binding, Detail: map[string]any{"phase": phase, "profile_editable": active.profileEditable(), "connected": online}}
}

func (b *bot) notify(scopes ...string) {
	for _, scope := range scopes {
		if err := b.host.Notify(scope); err != nil {
			logFailure("无法通知宿主状态变化")
		}
	}
}

func (b *bot) hostCall(ctx context.Context, method string, req, result any) error {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	return b.host.Call(ctx, method, req, result)
}

func (b *bot) createEndpoint(appID string, api platform) *endpoint {
	ctx, cancel := context.WithCancel(b.ctx)
	return &endpoint{appID: appID, api: api, ctx: ctx, cancel: cancel}
}

func (b *bot) listen(ep *endpoint) {
	b.run(func() {
		ep.api.listen(ep.ctx,
			func(event *larkim.P2MessageReceiveV1) error { return b.onMessage(ep, event) },
			func(event *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
				return b.onClick(ep, event)
			},
			func(online bool) {
				changed := ep.online.Swap(online) != online
				if current := b.current(); changed && current != nil && current.endpoint == ep {
					b.notify("status")
					if online {
						b.run(func() { b.refreshMetadata(current) })
					}
				}
			})
	})
}

func (b *bot) installLocked(creds credentials, ep *endpoint) {
	ctx, cancel := context.WithCancel(b.ctx)
	if old := b.active; old != nil {
		old.cancel()
		if old.endpoint != ep {
			old.endpoint.cancel()
		}
	}
	b.active = &session{credentials: creds, endpoint: ep, ctx: ctx, cancel: cancel}
	b.savedBinding = creds.Binding
	b.startError, b.pairingHint = "", ""
}

func randomHex(size int) (string, error) {
	raw := make([]byte, size)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}

func safeID(s string) bool {
	if len(s) == 0 || len(s) > 180 {
		return false
	}
	for _, c := range s {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func platformID(s, prefix string) bool {
	return strings.HasPrefix(s, prefix) && len(s) > len(prefix) && safeID(s)
}

func transient(err error) bool {
	var rpc *rpcError
	if errors.As(err, &rpc) {
		return rpc.Code != "invalid_params" && rpc.Code != "no_contribution" && rpc.Code != "unknown_method"
	}
	return true
}
