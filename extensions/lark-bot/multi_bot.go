package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultBotID = "default"
	botIndexKey  = "bot-index"
)

type managedBot struct {
	*bot
	id          string
	life        sync.RWMutex
	removed     bool
	draftExpiry atomic.Int64
}

type botEntry struct {
	status
	botMetadata
	ID string `json:"id"`
}

type multiStatus struct {
	status
	Bots []botEntry `json:"bots"`
}

type botManager struct {
	host    host
	factory platformFactory

	mu     sync.Mutex
	params initParams
	multi  bool
	ready  bool
	order  []string
	bots   map[string]*managedBot
	apps   map[string]string
}

func newBotManager(host host, factory platformFactory) *botManager {
	return &botManager{host: host, factory: factory}
}

func validBotID(id string) bool { return len(id) <= 64 && safeID(id) }

func (m *botManager) botDir(id string) string {
	if id == defaultBotID {
		return m.params.Extension.DataDir
	}
	return filepath.Join(m.params.Extension.DataDir, "bots", id)
}

func (m *botManager) open(id string, restore bool) (*managedBot, *rpcError) {
	child := &managedBot{bot: newBot(m.host, m.factory), id: id}
	child.touchDraft()
	p := m.params
	p.Extension.DataDir = m.botDir(id)
	if id != defaultBotID {
		child.secretKey = extensionID + ":" + id
		p.Config = botConfig{}
	}
	if m.multi {
		child.multi = true
		child.reserveApp = func(app string) bool {
			m.mu.Lock()
			defer m.mu.Unlock()
			if owner := m.apps[app]; owner != "" && owner != id {
				return false
			}
			m.apps[app] = id
			return true
		}
		child.releaseApp = func(app string) {
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.apps[app] == id {
				delete(m.apps, app)
			}
		}
	}
	if _, err := child.initializeState(p, restore); err != nil {
		return nil, err
	}
	return child, nil
}

func (m *botManager) initialize(p initParams) (*initResult, *rpcError) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.bots != nil {
		return nil, failure("invalid_params", "扩展已初始化")
	}
	m.params = p
	m.multi = slices.Contains(p.Host.Capabilities, capMultiBot)
	m.apps = make(map[string]string)
	first, err := m.open(defaultBotID, true)
	if err != nil {
		return nil, err
	}
	m.bots = map[string]*managedBot{defaultBotID: first}
	m.order = []string{defaultBotID}
	if !m.multi {
		m.ready = true
		return &initResult{1, extensionID, version}, nil
	}
	ids, _, readErr := getRecord[[]string](first.store, bucketMeta, botIndexKey)
	if readErr != nil {
		return nil, internalError("无法读取机器人列表")
	}
	for _, id := range ids {
		if id == defaultBotID {
			continue
		}
		if !validBotID(id) || m.bots[id] != nil {
			return nil, internalError("机器人列表包含无效标识")
		}
		b, err := m.open(id, true)
		if err != nil {
			return nil, err
		}
		m.bots[id] = b
		m.order = append(m.order, id)
	}
	first.run(func() { first.work(nil, m.expireDrafts) })
	m.ready = true
	return &initResult{1, extensionID, version}, nil
}

func (m *botManager) snapshot() ([]*managedBot, bool, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	list := make([]*managedBot, 0, len(m.order))
	for _, id := range m.order {
		list = append(list, m.bots[id])
	}
	return list, m.multi, m.ready
}

func (m *botManager) close() {
	list, _, _ := m.snapshot()
	if len(list) == 0 {
		return
	}
	for _, b := range list {
		b.cancel()
	}
	// The first bot runs draft expiry, which can close other bots.
	list[0].close()
	list, _, _ = m.snapshot()
	for _, b := range list[1:] {
		b.close()
	}
}

func (m *botManager) status(list []*managedBot, multi bool) any {
	summary := list[0].status()
	if !multi {
		return summary
	}
	entries := make([]botEntry, 0, len(list))
	restoring := false
	for _, b := range list {
		b.mu.RLock()
		st, meta := b.statusLocked(), b.metadata
		restoring = restoring || b.restoring
		b.mu.RUnlock()
		if meta.AppID == "" && st.Binding == nil && st.Error == "" {
			continue
		}
		if summary.State != "ok" && st.State == "ok" {
			summary = st
		}
		entries = append(entries, botEntry{status: st, botMetadata: meta, ID: b.id})
	}
	if restoring {
		summary = status{State: "not_ready", Detail: map[string]any{"phase": "正在恢复应用凭证"}}
	}
	return multiStatus{status: summary, Bots: entries}
}

func (m *botManager) handle(ctx context.Context, method string, raw json.RawMessage) (any, *rpcError) {
	if method == "initialize" {
		var p initParams
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		return m.initialize(p)
	}
	list, multi, ready := m.snapshot()
	if !ready {
		return nil, failure("not_initialized", "扩展尚未初始化")
	}
	if !multi || method == "ping" {
		return list[0].handle(ctx, method, raw)
	}
	var target botTarget
	var update botProfileUpdate
	var profileErr *rpcError
	if method == "connector.bot_profile.update" {
		var profile struct {
			botTarget
			botProfileUpdate
		}
		profileErr = decodeParams(raw, &profile)
		if profileErr == nil {
			target, update = profile.botTarget, profile.botProfileUpdate
		}
	}
	// Keep target errors ahead of malformed profile fields.
	if method != "connector.bot_profile.update" || profileErr != nil {
		if err := decodeParams(raw, &target); err != nil {
			return nil, err
		}
	}
	if target.Contribution != "" && target.Contribution != extensionID {
		return nil, failure("no_contribution", "未知扩展接入项")
	}
	if target.BotID == "" {
		if method == "connector.bot.remove" {
			return nil, failure("invalid_params", "请指定要移除的机器人")
		}
		target.BotID = defaultBotID
	} else if !validBotID(target.BotID) {
		return nil, failure("invalid_params", "无效的机器人标识")
	}
	switch method {
	case "connector.status":
		return m.status(list, multi), nil
	case "channel.send":
		var req sendRequest
		if err := decodeParams(raw, &req); err != nil {
			return nil, err
		}
		return m.send(ctx, list, req)
	case "connector.login.step":
		var req loginParams
		if err := decodeParams(raw, &req); err != nil {
			return nil, err
		}
		b, err := m.find(target.BotID, req.Step == "" && req.Config != nil)
		if err != nil {
			return nil, err
		}
		b.life.RLock()
		defer b.life.RUnlock()
		if b.removed {
			return nil, missingBot()
		}
		b.touchDraft()
		return b.login(ctx, req)
	case "connector.logout", "connector.bot_profile.update", "connector.bot.remove":
		b, err := m.find(target.BotID, false)
		if err != nil {
			return nil, err
		}
		if method == "connector.bot.remove" {
			return struct{}{}, m.remove(ctx, b)
		}
		b.life.RLock()
		defer b.life.RUnlock()
		if b.removed {
			return nil, missingBot()
		}
		if method == "connector.bot_profile.update" {
			if profileErr != nil {
				return nil, profileErr
			}
			return struct{}{}, b.updateBotProfile(ctx, update)
		}
		return b.handle(ctx, method, raw)
	default:
		return nil, failure("unknown_method", "未知 RPC 方法")
	}
}

func missingBot() *rpcError {
	return failure("not_signed_in", "该机器人已移除或未完成接入")
}

func (m *botManager) find(id string, create bool) (*managedBot, *rpcError) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if b := m.bots[id]; b != nil {
		return b, nil
	}
	if !create {
		return nil, missingBot()
	}
	order := append(slices.Clone(m.order), id)
	if err := m.bots[defaultBotID].store.put(bucketMeta, botIndexKey, order); err != nil {
		return nil, internalError("无法保存机器人列表")
	}
	b, err := m.open(id, false)
	if err != nil {
		if rollback := m.bots[defaultBotID].store.put(bucketMeta, botIndexKey, m.order); rollback != nil {
			logFailure("无法回滚机器人列表")
		}
		return nil, err
	}
	m.bots[id], m.order = b, order
	return b, nil
}

func (m *botManager) send(ctx context.Context, list []*managedBot, req sendRequest) (sendResult, *rpcError) {
	id, _, valid := strings.Cut(req.Chat, "/")
	if !valid || id == "" {
		return sendResult{}, failure("invalid_params", "发信需要指定已绑定的机器人会话")
	}
	restoring := false
	for _, b := range list {
		b.mu.RLock()
		a, starting := b.active, b.restoring
		b.mu.RUnlock()
		restoring = restoring || starting
		if a == nil || a.Binding.ID != id {
			continue
		}
		if !b.life.TryRLock() {
			return sendResult{}, failure("not_ready", "机器人正在移除")
		}
		defer b.life.RUnlock()
		if b.removed {
			return sendResult{}, missingBot()
		}
		return b.send(ctx, req)
	}
	if restoring {
		return sendResult{}, failure("not_ready", "机器人正在恢复")
	}
	return sendResult{}, missingBot()
}

func (m *botManager) remove(ctx context.Context, b *managedBot) *rpcError {
	if !b.life.TryLock() {
		return failure("not_ready", "机器人正在处理请求")
	}
	defer b.life.Unlock()
	if b.removed {
		return nil
	}
	if err := b.logout(ctx); err != nil {
		return err
	}
	b.mu.Lock()
	meta := b.metadata
	if err := b.store.remove(bucketMeta, metadataKey); err != nil {
		b.mu.Unlock()
		return internalError("无法删除机器人资料")
	}
	b.metadata = botMetadata{}
	b.mu.Unlock()
	b.releaseApp(meta.AppID)
	if b.id != defaultBotID {
		if err := m.retire(b); err != nil {
			return err
		}
	}
	b.notify("status", "outbox")
	return nil
}

func (b *managedBot) touchDraft() { b.draftExpiry.Store(time.Now().Add(pairTTL).UnixNano()) }

func (m *botManager) expireDrafts() {
	list, _, _ := m.snapshot()
	now := time.Now().UnixNano()
	for _, b := range list {
		if b.id == defaultBotID || b.draftExpiry.Load() > now || b.current() != nil || !b.life.TryLock() {
			continue
		}
		b.mu.RLock()
		// Keep registered apps with a recovery step and any bot whose storage
		// outcome is uncertain. A finished login persists metadata before use.
		expired := !b.removed && b.draftExpiry.Load() <= now && b.active == nil &&
			b.pairing == nil && b.metadata.AppID == "" && b.startError == "" && !b.restoring
		b.mu.RUnlock()
		if expired {
			if err := m.retire(b); err != nil {
				logFailure(err.Message)
			}
		}
		b.life.Unlock()
	}
}

// retire drops a non-default slot. Its caller holds the slot's lifecycle lock.
func (m *botManager) retire(b *managedBot) *rpcError {
	m.mu.Lock()
	order := slices.DeleteFunc(slices.Clone(m.order), func(id string) bool { return id == b.id })
	err := m.bots[defaultBotID].store.put(bucketMeta, botIndexKey, order)
	if err != nil {
		m.mu.Unlock()
		return internalError("无法保存机器人列表")
	}
	b.removed = true
	m.order = order
	dir := m.botDir(b.id)
	m.mu.Unlock()
	b.close()
	if err := os.RemoveAll(dir); err != nil {
		logFailure("机器人已移除，无法清理本地队列目录")
	}
	m.mu.Lock()
	delete(m.bots, b.id)
	m.mu.Unlock()
	return nil
}
