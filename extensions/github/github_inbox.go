package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	githubSyncEvery   = 5 * time.Minute
	githubSyncTimeout = 2 * time.Minute
)

type githubDone struct {
	Item githubItem `json:"item"`
	At   time.Time  `json:"at"`
}

type githubSnapshot struct {
	Read   map[string]githubRead `json:"read,omitempty"`
	Login  string                `json:"login"`
	Source string                `json:"source"`
	At     time.Time             `json:"at"`
	Issues map[string]githubItem `json:"webhook_issues,omitempty"`
	Items  []githubItem          `json:"items"`
	Done   map[string]githubDone `json:"done"`
}

type githubInbox struct {
	hooks             *githubHooks
	hookWake          chan struct{}
	rate              githubRateLimit
	path              string
	settings          githubOptions
	client            func(context.Context) (*githubClient, error)
	mu                sync.Mutex
	readBackMu        sync.Mutex
	readBatch         uint64
	accountGeneration uint64
	snapshot          githubSnapshot
	attempted         time.Time
	problem           error
	unlinked          bool
	syncing           bool
	hookAccount       string
	hookRefresh       bool
	hookLogin         string
	hookProblem       error
}

func newGitHubInbox(dir string, settings githubOptions) (*githubInbox, error) {
	g := &githubInbox{
		path: filepath.Join(dir, "inbox.json"), settings: settings, client: hubGitHubClient,
		hookWake: make(chan struct{}, 1),
	}
	raw, err := os.ReadFile(g.path)
	switch {
	case err == nil:
		if err := g.loadSnapshot(raw); err != nil {
			return nil, err
		}
	case !errors.Is(err, os.ErrNotExist):
		return nil, err
	}
	if g.snapshot.Done == nil {
		g.snapshot.Done = make(map[string]githubDone)
	}
	return g, nil
}

func (g *githubInbox) save(snapshot githubSnapshot) error {
	return writeGitHubState(g.path, snapshot)
}

func writeGitHubState(path string, data any) error {
	b, err := json.Marshal(data)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".github-*")
	if err != nil {
		return err
	}
	defer func() {
		if err := os.Remove(f.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("清理 GitHub 临时文件：%v", err)
		}
	}()
	_, writeErr := f.Write(b)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func (g *githubInbox) run(ctx context.Context) {
	ticker := time.NewTicker(githubSyncEvery)
	defer ticker.Stop()
	for {
		if err := g.sync(ctx); err != nil && !errors.Is(err, errGitHubLogin) && ctx.Err() == nil {
			log.Printf("GitHub inbox: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (g *githubInbox) sync(parent context.Context) (err error) {
	g.mu.Lock()
	if g.syncing {
		g.mu.Unlock()
		return nil
	}
	g.syncing = true
	previous := g.snapshot
	stamp := g.accountStamp()
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.syncing = false
		if stamp.generation != g.accountGeneration {
			return
		}
		g.attempted = time.Now().UTC()
		g.unlinked = errors.Is(err, errGitHubLogin) || errors.Is(err, githubHTTPError(http.StatusUnauthorized))
		g.problem = err
	}()

	ctx, cancel := context.WithTimeout(parent, githubSyncTimeout)
	defer cancel()
	client, err := g.connect(ctx)
	if err != nil {
		return err
	}
	user, err := githubAccount(ctx, client)
	if err != nil {
		return err
	}
	g.mu.Lock()
	if !stamp.accepts(g, user.Login) {
		g.mu.Unlock()
		return nil
	}
	g.observeHookAccount(user.Login)
	g.mu.Unlock()
	if !strings.EqualFold(user.Login, previous.Login) {
		previous = githubSnapshot{}
	}
	now := time.Now().UTC()
	items, err := githubReadItems(ctx, client, user.Login, g.settings, previous.Items, now)
	if err != nil {
		return err
	}
	g.mu.Lock()
	if !stamp.accepts(g, user.Login) {
		g.mu.Unlock()
		return nil
	}
	err = g.saveSync(githubSnapshot{Login: user.Login, Source: client.source, At: now, Items: items})
	stamp = g.accountStamp()
	g.mu.Unlock()
	if err != nil {
		return fmt.Errorf("保存 GitHub 收件箱：%w", err)
	}
	return nil
}

func (g *githubInbox) loadSnapshot(raw []byte) error {
	var stored struct {
		githubSnapshot
		LegacyRouter json.RawMessage `json:"router"`
	}
	if err := json.Unmarshal(raw, &stored); err != nil {
		return err
	}
	g.snapshot = stored.githubSnapshot
	if len(stored.LegacyRouter) == 0 {
		return nil
	}
	// Remove the old poller's queue and cached issue rows on upgrade, even offline.
	g.snapshot.Items = slices.DeleteFunc(g.snapshot.Items, func(item githubItem) bool { return item.Kind == "new_issue" })
	for id, done := range g.snapshot.Done {
		if done.Item.Kind == "new_issue" {
			delete(g.snapshot.Done, id)
		}
	}
	return g.save(g.snapshot)
}

type githubAccountStamp struct {
	login      string
	generation uint64
}

func (g *githubInbox) accountStamp() githubAccountStamp {
	return githubAccountStamp{g.snapshot.Login, g.accountGeneration}
}

func (s githubAccountStamp) accepts(g *githubInbox, login string) bool {
	return s.generation == g.accountGeneration ||
		s.login == "" && s.generation+1 == g.accountGeneration && strings.EqualFold(login, g.snapshot.Login)
}

// saveSync requires g.mu.
func (g *githubInbox) saveSync(next githubSnapshot) error {
	next.Done = make(map[string]githubDone)
	next.Read = make(map[string]githubRead)
	if strings.EqualFold(next.Login, g.snapshot.Login) {
		next.Issues = retainedGitHubIssues(g.snapshot.Issues, next.At)
		items := g.inboxItems(next, next.At)
		versions := make(map[string]string, len(items))
		for _, item := range items {
			versions[item.ID] = item.Version
		}
		for id, read := range g.snapshot.Read {
			if _, present := versions[id]; present || next.At.Sub(read.At) <= githubRetention {
				next.Read[id] = read
			}
		}
		for id, done := range g.snapshot.Done {
			version, present := versions[id]
			if next.At.Sub(done.At) <= githubRetention && (!present || version == done.Item.Version) {
				next.Done[id] = done
			}
		}
	}
	return g.saveAccountSnapshot(next)
}

func (g *githubInbox) saveAccountSnapshot(next githubSnapshot) error {
	if err := g.save(next); err != nil {
		return err
	}
	if !strings.EqualFold(g.snapshot.Login, next.Login) {
		g.accountGeneration++
	}
	g.snapshot = next
	return nil
}

func (g *githubInbox) connect(ctx context.Context) (*githubClient, error) {
	if err := g.rate.blocked(time.Now()); err != nil {
		return nil, err
	}
	client, err := g.client(ctx)
	if err != nil {
		return nil, err
	}
	withLimit := *client
	withLimit.rate = &g.rate
	return &withLimit, nil
}

func githubAccount(ctx context.Context, client *githubClient) (githubUser, error) {
	var user githubUser
	err := client.get(ctx, "/user", &user)
	if err == nil && user.Login == "" {
		err = errGitHubLogin
	}
	return user, err
}

type githubItemView struct {
	githubItem
	Notice         *githubNotice `json:"notice,omitempty"` // Shadow snapshot metadata.
	ReadGeneration string        `json:"read_generation,omitempty"`
	CanReadBack    bool          `json:"can_read_back,omitempty"`
	DoneAt         *time.Time    `json:"done_at,omitempty"`
}

type githubInboxView struct {
	On        bool             `json:"on"`
	Login     string           `json:"login"`
	Source    string           `json:"source"`
	At        *time.Time       `json:"at,omitempty"`
	Attempted *time.Time       `json:"attempted,omitempty"`
	Error     string           `json:"error,omitempty"`
	Unlinked  bool             `json:"unlinked"`
	Syncing   bool             `json:"syncing"`
	Count     int              `json:"count"`
	Items     []githubItemView `json:"items"`
	Settings  githubOptions    `json:"settings"`
}

func (g *githubInbox) view() githubInboxView {
	if g == nil {
		return githubInboxView{Unlinked: true}
	}
	opts := g.settings
	g.mu.Lock()
	defer g.mu.Unlock()
	v := githubInboxView{
		On: true, Login: g.snapshot.Login, Source: g.snapshot.Source,
		Unlinked: g.unlinked, Syncing: g.syncing, Settings: opts,
	}
	problem := g.problem
	if !g.unlinked && (g.hookAccount == "" || g.hookLogin == "" || strings.EqualFold(g.hookAccount, g.hookLogin)) {
		problem = errors.Join(problem, g.hookProblem)
	}
	if problem != nil {
		v.Error = problem.Error()
	}
	if !g.snapshot.At.IsZero() {
		at := g.snapshot.At
		v.At = &at
	}
	if !g.attempted.IsZero() {
		at := g.attempted
		v.Attempted = &at
	}
	now := time.Now()
	items := g.inboxItems(g.snapshot, now)
	seen := make(map[string]bool, len(items))
	for _, item := range items {
		seen[item.ID] = true
		if !opts.includes(item.Repo) {
			continue
		}
		item.NeedsMe = item.NeedsMe && opts.needs(item.Kind)
		item.Unread = item.Unread && !g.snapshot.Read[item.ID].covers(item)
		row := githubItemView{githubItem: item, ReadGeneration: item.Notice.readGeneration(), CanReadBack: item.Notice.canReadBack()}
		if done, ok := g.snapshot.Done[item.ID]; ok && done.Item.Version == item.Version && now.Sub(done.At) <= githubRetention {
			row.DoneAt = &done.At
		} else if item.NeedsMe {
			v.Count++
		}
		v.Items = append(v.Items, row)
	}
	for id, done := range g.snapshot.Done {
		if !seen[id] && opts.includes(done.Item.Repo) && now.Sub(done.At) <= githubRetention {
			v.Items = append(v.Items, githubItemView{githubItem: done.Item, DoneAt: &done.At})
		}
	}
	return v
}

func (g *githubInbox) itemLocked(id string) (githubItem, bool) {
	for _, item := range g.inboxItems(g.snapshot, time.Now()) {
		if item.ID == id {
			return item, true
		}
	}
	done, ok := g.snapshot.Done[id]
	return done.Item, ok
}

func (g *githubInbox) mark(id, login, version string, done bool) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	it, ok := g.itemLocked(id)
	if !ok || login != g.snapshot.Login {
		return errors.New("找不到这条 GitHub 事项")
	}
	if version != "" && version != it.Version {
		if !done {
			return nil
		}
		return errors.New("这条 GitHub 事项已更新，请刷新后再处理")
	}
	prior, marked := g.snapshot.Done[id]
	now := time.Now().UTC()
	if done {
		if marked && prior.Item.Version == it.Version && now.Sub(prior.At) <= githubRetention {
			return nil
		}
	} else if !marked {
		return nil
	}

	next := g.snapshot
	next.Done = maps.Clone(g.snapshot.Done)
	if done {
		next.Done[id] = githubDone{Item: it, At: now}
	} else {
		delete(next.Done, id)
	}
	if err := g.save(next); err != nil {
		log.Printf("save GitHub inbox state: %v", err)
		return errors.New("无法保存处理状态")
	}
	g.snapshot = next
	return nil
}

func (g *githubInbox) itemClient(ctx context.Context, id, expectedLogin string) (githubItem, *githubClient, string, error) {
	g.mu.Lock()
	it, ok := g.itemLocked(id)
	login := g.snapshot.Login
	g.mu.Unlock()
	if !ok || expectedLogin != login || !g.settings.includes(it.Repo) {
		return it, nil, "", errors.New("找不到这条 GitHub 事项")
	}
	client, err := g.connect(ctx)
	if err == nil {
		var account githubUser
		account, err = githubAccount(ctx, client)
		if err == nil && !strings.EqualFold(login, account.Login) {
			err = errGitHubAccountChanged
		}
	}
	return it, client, login, err
}
