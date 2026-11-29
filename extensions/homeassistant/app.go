package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type hostPeer interface {
	notifyStatus() error
	call(context.Context, string, any, any) error
}

type app struct {
	ctx         context.Context
	cancel      context.CancelFunc
	host        hostPeer
	logError    func(...any)
	initialized atomic.Bool
	config      config
	configError bool
	loadError   atomic.Bool
	credentials sync.Mutex
	session     atomic.Pointer[session]
	generation  uint64
	operations  map[string]*operation
	sessions    sync.WaitGroup

	waitForReadback func(context.Context) bool
}

type secrets struct {
	Contribution string `json:"contribution,omitempty"`
	Data         string `json:"data,omitempty"`
}

type authorization struct {
	Origin string `json:"origin"`
	Token  string `json:"token"`
}

type loginStep struct {
	Step  string `json:"step,omitempty"`
	Kind  string `json:"kind,omitempty"`
	Note  string `json:"hint,omitempty"`
	Error string `json:"error,omitempty"`
	Label string `json:"label,omitempty"`
	Done  bool   `json:"done,omitempty"`
}

type connectorStatus struct {
	State    string `json:"state"`
	Error    string `json:"error,omitempty"`
	LastSync string `json:"last_sync,omitempty"`
}

func newApp(ctx context.Context, host hostPeer, logger func(...any)) *app {
	ctx, cancel := context.WithCancel(ctx)
	return &app{ctx: ctx, cancel: cancel, host: host, logError: logger,
		operations: make(map[string]*operation), waitForReadback: waitForReadback}
}

func (a *app) close() {
	a.cancel()
	a.sessions.Wait()
	if s := a.session.Load(); s != nil {
		s.close()
	}
}

func (a *app) handle(ctx context.Context, method string, raw json.RawMessage) (any, *rpcError) {
	if method == "initialize" {
		return a.initialize(raw)
	}
	if !a.initialized.Load() {
		return nil, failure("not_initialized", "扩展尚未初始化")
	}
	switch method {
	case "ping":
		return struct{}{}, nil
	case "connector.status", "connector.login.step", "connector.logout":
		return a.connector(ctx, method, raw)
	case "workbench.render", "workbench.read":
		var req struct {
			View    string `json:"view"`
			Purpose string `json:"purpose"`
		}
		if json.Unmarshal(raw, &req) != nil || req.View != viewID {
			return nil, invalidParams()
		}
		s := a.session.Load()
		if method == "workbench.render" {
			if s == nil {
				return panel(a.inactive()), nil
			}
			return s.render(), nil
		}
		if req.Purpose != "agent" && req.Purpose != "human" && req.Purpose != "snapshot" {
			return nil, invalidParams()
		}
		if s == nil {
			if req.Purpose == "snapshot" {
				return nil, failure("not_signed_in", string(a.inactive()))
			}
			return readResult{Markdown: "连接状态：" + string(a.inactive())}, nil
		}
		return s.read(req.Purpose)
	case "workbench.action":
		var req actionRequest
		if !decodeAction(raw, &req) {
			return nil, invalidParams()
		}
		return a.action(ctx, req)
	default:
		return nil, failure("unknown_method", "扩展未提供此方法")
	}
}

func (a *app) initialize(raw json.RawMessage) (any, *rpcError) {
	var in struct {
		Protocol  int `json:"protocol"`
		Extension struct {
			ID string `json:"id"`
		} `json:"extension"`
		Config json.RawMessage `json:"config"`
	}
	if a.initialized.Load() || json.Unmarshal(raw, &in) != nil || in.Extension.ID != extensionID {
		return nil, invalidParams()
	}
	if in.Protocol != protocolVersion {
		return nil, failure("wrong_protocol", "扩展协议版本不兼容")
	}
	c, err := parseConfig(in.Config)
	a.config, a.configError = c, err != nil
	a.initialized.Store(true)
	if !a.configError {
		// Claim the lock before the asynchronous load so login cannot race restoration.
		a.credentials.Lock()
		a.sessions.Add(1)
		go func() {
			defer a.sessions.Done()
			defer a.notifyStatus()
			defer a.credentials.Unlock()
			ctx, cancel := context.WithTimeout(a.ctx, requestTimeout)
			defer cancel()
			a.restore(ctx)
		}()
	}
	return struct {
		Protocol int    `json:"protocol"`
		ID       string `json:"id"`
		Version  string `json:"version"`
	}{protocolVersion, extensionID, version}, nil
}

func (a *app) restore(ctx context.Context) {
	var saved secrets
	if err := a.host.call(ctx, "connector.secrets.load", secrets{Contribution: extensionID}, &saved); err != nil {
		a.loadError.Store(true)
		return
	}
	if saved.Data == "" {
		return
	}
	var auth authorization
	raw, err := base64.StdEncoding.DecodeString(saved.Data)
	if err != nil || json.Unmarshal(raw, &auth) != nil || !validToken(auth.Token) {
		a.loadError.Store(true)
		return
	}
	if auth.Origin == a.config.base.String() && a.ctx.Err() == nil {
		a.setSession(auth.Token)
	}
}

func (a *app) setSession(token string) {
	var next *session
	if token != "" {
		next = newSession(a.ctx, a.config, token)
		next.notifyStatus = func() {
			if a.session.Load() == next {
				a.notifyStatus()
			}
		}
	}
	if previous := a.session.Swap(next); previous != nil {
		previous.close()
	}
	// Receipts are bound to the authorization generation. Keep the operation
	// IDs until expiry so requests using an old authorization cannot replay.
	a.generation++
	a.loadError.Store(false)
	if next != nil {
		a.sessions.Add(1)
		go func() {
			defer a.sessions.Done()
			next.run()
		}()
	}
}

func (a *app) notifyStatus() {
	if a.ctx.Err() == nil {
		if err := a.host.notifyStatus(); err != nil {
			a.logError("接入状态通知发送失败")
		}
	}
}

func (a *app) inactive() connection {
	if a.configError {
		return connection(errConfig.Error())
	}
	if a.loadError.Load() {
		return "授权记录暂时无法读取，请在「接入」重新授权"
	}
	return needsAuth
}

func (s *session) connectionLocked() (connection, bool) {
	ready := s.readyLocked()
	if s.status == restReady && !ready {
		return disconnected, ready
	}
	return s.status, ready
}

func (a *app) status() connectorStatus {
	s := a.session.Load()
	if s == nil {
		state := "not_signed_in"
		if a.configError {
			state = "error"
		}
		return connectorStatus{State: state, Error: string(a.inactive())}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	state, ready := s.connectionLocked()
	if ready {
		return connectorStatus{State: "ok", LastSync: s.updated.UTC().Format(time.RFC3339)}
	}
	if state == needsAuth {
		return connectorStatus{State: "not_signed_in", Error: string(needsAuth)}
	}
	return connectorStatus{State: "error", Error: string(state)}
}

func (a *app) connector(ctx context.Context, method string, raw json.RawMessage) (any, *rpcError) {
	var req struct {
		Contribution string `json:"contribution"`
		Step         string `json:"step"`
		Secret       string `json:"secret"`
	}
	if len(raw) != 0 && json.Unmarshal(raw, &req) != nil {
		return nil, invalidParams()
	}
	if req.Contribution != "" && req.Contribution != extensionID {
		return nil, failure("no_contribution", "未知的接入项")
	}
	if method == "connector.status" {
		return a.status(), nil
	}
	if method == "connector.login.step" && a.configError {
		return nil, failure("invalid_params", errConfig.Error())
	}
	if method == "connector.login.step" && req.Step == "" && req.Secret == "" {
		return loginStep{Step: "token", Kind: "secret", Label: "Long-Lived Access Token",
			Note: "在 Home Assistant 用户资料页创建长期访问令牌。"}, nil
	}
	if !a.credentials.TryLock() {
		return nil, failure("not_ready", "正在更新授权或执行操作，请稍后重试")
	}
	defer a.credentials.Unlock()
	if method == "connector.logout" {
		if err := a.host.call(ctx, "connector.secrets.delete", secrets{Contribution: extensionID}, nil); err != nil {
			return nil, failure("internal", "授权记录未能删除，请重试")
		}
		a.setSession("")
		a.notifyStatus()
		return struct{}{}, nil
	}
	if req.Step != "token" || !validToken(req.Secret) {
		return loginStep{Step: "token", Kind: "secret", Label: "Long-Lived Access Token", Error: "请输入有效的长期访问令牌"}, nil
	}
	return a.authorize(ctx, req.Secret)
}

func validToken(token string) bool {
	return token != "" && len(token) <= 4096 &&
		strings.IndexFunc(token, func(r rune) bool { return r <= ' ' || r >= 127 }) == -1
}

func (a *app) authorize(ctx context.Context, token string) (loginStep, *rpcError) {
	h := newHA(a.config.base, token)
	defer h.http.CloseIdleConnections()
	retry := loginStep{Step: "token", Kind: "secret", Label: "Long-Lived Access Token"}
	if err := h.request(ctx, http.MethodGet, "/api/", nil, nil); err != nil {
		retry.Error = err.Error()
		return retry, nil
	}
	raw, err := json.Marshal(authorization{Origin: a.config.base.String(), Token: token})
	if err != nil {
		return loginStep{}, failure("internal", "授权记录无法编码")
	}
	if err := a.host.call(ctx, "connector.secrets.save",
		secrets{Contribution: extensionID, Data: base64.StdEncoding.EncodeToString(raw)}, nil); err != nil {
		return loginStep{}, failure("internal", "授权记录未能保存，请重试")
	}
	a.setSession(token)
	a.notifyStatus()
	return loginStep{Done: true}, nil
}
