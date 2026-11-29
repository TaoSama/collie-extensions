package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	githubSyncEvery = 5 * time.Minute
)

type githubDone struct {
	Item githubItem `json:"item"`
	At   time.Time  `json:"at"`
}

type githubSnapshot struct {
	Login  string                `json:"login"`
	Source string                `json:"source"`
	At     time.Time             `json:"at"`
	Items  []githubItem          `json:"items"`
	Done   map[string]githubDone `json:"done"`
	Router githubRouterState     `json:"router"`
}

type githubInbox struct {
	rate      githubRateLimit
	path      string
	settings  githubOptions
	client    func(context.Context) (*githubClient, error)
	mu        sync.Mutex
	snapshot  githubSnapshot
	attempted time.Time
	problem   string
	unlinked  bool
	syncing   bool
	started   time.Time
}

func newGitHubInbox(dir string, settings githubOptions) (*githubInbox, error) {
	g := &githubInbox{path: filepath.Join(dir, "inbox.json"), settings: settings, client: hubGitHubClient, started: time.Now().UTC().Truncate(time.Second)}
	raw, err := os.ReadFile(g.path)
	switch {
	case err == nil:
		if err := json.Unmarshal(raw, &g.snapshot); err != nil {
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
	b, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(g.path), ".inbox-*")
	if err != nil {
		return err
	}
	defer func() {
		if err := os.Remove(f.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("清理临时收件箱文件：%v", err)
		}
	}()
	_, writeErr := f.Write(b)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), g.path)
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
	g.mu.Unlock()
	var warning error
	defer func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.syncing = false
		g.attempted = time.Now().UTC()
		g.unlinked = errors.Is(err, errGitHubLogin) || errors.Is(err, githubHTTPError(http.StatusUnauthorized))
		g.problem = ""
		if problem := errors.Join(err, warning); problem != nil {
			g.problem = problem.Error()
		}
	}()

	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	client, err := g.connect(ctx)
	if err != nil {
		return err
	}
	user, err := githubAccount(ctx, client)
	if err != nil {
		return err
	}
	if !strings.EqualFold(user.Login, previous.Login) {
		if count := len(previous.Router.Pending); count > 0 {
			warning = fmt.Errorf("GitHub 账号已变更，已清除前一账号的 %d 条待投递事件", count)
			log.Printf("GitHub inbox: %v", warning)
		}
		previous = githubSnapshot{}
	}

	now := time.Now().UTC()
	result, err := githubReadItems(ctx, client, user.Login, g.settings, previous.Items, now)
	warning = errors.Join(warning, result.warning)
	state := previous.Router
	var endpoint *url.URL
	var routerErr error
	if g.settings.routerWebhook != "" {
		endpoint, routerErr = githubRouterEndpoint(g.settings.routerWebhook)
	}
	if err != nil {
		if endpoint != nil {
			return errors.Join(err, g.deliverRouterEvents(ctx, endpoint, state.Pending))
		}
		return errors.Join(err, routerErr)
	}
	if g.settings.NewIssues && endpoint != nil {
		if state.IssueSince.IsZero() {
			state.IssueSince = g.started
		}
	} else {
		state.IssueSince = time.Time{}
	}
	if endpoint != nil {
		state, routerErr = githubStageEvents(ctx, client, state, result.candidates, user.Login, now)
	}
	if err := g.saveSync(githubSnapshot{Login: user.Login, Source: client.source, At: time.Now().UTC(), Items: result.items, Router: state}); err != nil {
		log.Printf("save GitHub inbox: %v", err)
		return errors.Join(routerErr, errors.New("无法保存 GitHub 收件箱"))
	}
	if endpoint != nil {
		return errors.Join(routerErr, g.deliverRouterEvents(ctx, endpoint, state.Pending))
	}
	return routerErr
}

func (g *githubInbox) saveSync(next githubSnapshot) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	next.Done = make(map[string]githubDone)
	if strings.EqualFold(next.Login, g.snapshot.Login) {
		versions := make(map[string]string, len(next.Items))
		for _, item := range next.Items {
			versions[item.ID] = item.Version
		}
		for id, done := range g.snapshot.Done {
			version, present := versions[id]
			if next.At.Sub(done.At) <= githubRetention && (!present || version == done.Item.Version) {
				next.Done[id] = done
			}
		}
	}
	if err := g.save(next); err != nil {
		return err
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
	DoneAt *time.Time `json:"done_at,omitempty"`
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
		Error: g.problem, Unlinked: g.unlinked, Syncing: g.syncing, Settings: opts,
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
	seen := make(map[string]bool, len(g.snapshot.Items))
	for _, item := range g.snapshot.Items {
		seen[item.ID] = true
		if !opts.includes(item.Repo) {
			continue
		}
		item.NeedsMe = item.NeedsMe && opts.needs(item.Kind)
		row := githubItemView{githubItem: item}
		if done, ok := g.snapshot.Done[item.ID]; ok && done.Item.Version == item.Version && now.Sub(done.At) <= githubRetention {
			row.DoneAt = &done.At
		} else if item.NeedsMe {
			v.Count++
		}
		v.Items = append(v.Items, row)
	}
	for id, done := range g.snapshot.Done {
		if !seen[id] && opts.includes(done.Item.Repo) && now.Sub(done.At) <= githubRetention {
			v.Items = append(v.Items, githubItemView{done.Item, &done.At})
		}
	}
	return v
}

func (g *githubInbox) itemLocked(id string) (githubItem, bool) {
	for _, item := range g.snapshot.Items {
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
	next := g.snapshot
	next.Done = make(map[string]githubDone, len(g.snapshot.Done))
	for k, v := range g.snapshot.Done {
		next.Done[k] = v
	}
	if done {
		if prior, ok := next.Done[id]; !ok || prior.Item.Version != it.Version || time.Since(prior.At) > githubRetention {
			next.Done[id] = githubDone{Item: it, At: time.Now().UTC()}
		}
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
			err = errors.New("GitHub 账号已变更，请先同步")
		}
	}
	return it, client, login, err
}
