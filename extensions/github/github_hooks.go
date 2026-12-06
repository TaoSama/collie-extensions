package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	githubHookSyncEvery  = time.Hour
	githubHookRetryEvery = 5 * time.Minute
)

var managedHookPath = regexp.MustCompile(`^/hooks/managed/github/[a-f0-9]{24}$`)

type githubListedHook struct {
	ID     int64
	Name   string
	Active bool
	Events []string
	Config struct {
		URL         string `json:"url"`
		ContentType string `json:"content_type"`
		InsecureSSL string `json:"insecure_ssl"`
	}
}

type githubHookRecord struct {
	URL         string `json:"url"`
	PreviousURL string `json:"previous_url,omitempty"`
	ID          int64  `json:"id,omitempty"`
	SecretHash  string `json:"secret_hash,omitempty"`
}

type githubHooks struct {
	gate     chan struct{}
	stopped  bool
	path     string
	records  map[string]githubHookRecord
	endpoint func(context.Context, githubIdentity) (githubHookEndpoint, error)
	api      func(context.Context, string, string, any, any) error
}

func newGitHubHooks(dir string) (*githubHooks, error) {
	h := &githubHooks{gate: make(chan struct{}, 1), path: filepath.Join(dir, "webhooks.json"), api: githubHookAPI}
	raw, err := os.ReadFile(h.path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err == nil {
		if err := json.Unmarshal(raw, &h.records); err != nil {
			return nil, err
		}
	}
	if h.records == nil {
		h.records = make(map[string]githubHookRecord)
	}
	for repo, entry := range h.records {
		if !explicitGitHubRepo(repo) || !validGitHubHookURL(entry.URL) || entry.PreviousURL != "" && !validGitHubHookURL(entry.PreviousURL) {
			return nil, errors.New("无效的 GitHub webhook 状态")
		}
	}
	return h, nil
}

func validGitHubHookURL(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil &&
		u.RawQuery == "" && !u.ForceQuery && u.Fragment == "" && managedHookPath.MatchString(u.EscapedPath())
}

func explicitGitHubRepo(repo string) bool {
	owner, name, ok := strings.Cut(repo, "/")
	return ok && githubRepo.MatchString(repo) && name != "*" && owner != "." && owner != ".." && name != "." && name != ".."
}

func (h *githubHooks) lock(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case h.gate <- struct{}{}:
		return nil
	}
}

// observeHookAccount requires g.mu.
func (g *githubInbox) observeHookAccount(login string) {
	if g.hooks == nil {
		return
	}
	if !g.unlinked && strings.EqualFold(g.hookAccount, login) {
		return
	}
	g.hookAccount = login
	g.hookRefresh = g.hookRefresh || g.unlinked
	select {
	case g.hookWake <- struct{}{}:
	default:
	}
}

func (g *githubInbox) runHooks(ctx context.Context, every, retry time.Duration) {
	next := time.NewTimer(0)
	defer next.Stop()
	for {
		woken := false
		select {
		case <-ctx.Done():
			return
		case <-next.C:
		case <-g.hookWake:
			woken = true
		}
		if ctx.Err() != nil {
			return
		}
		g.mu.Lock()
		skip := woken && !g.hookRefresh && strings.EqualFold(g.hookAccount, g.hookLogin)
		g.hookRefresh = false
		g.mu.Unlock()
		if skip {
			continue
		}
		delay := every
		if g.syncHooks(ctx) != nil {
			delay = retry
		}
		next.Reset(delay)
	}
}

func (g *githubInbox) syncHooks(parent context.Context) (failure error) {
	var login string
	var warning error
	defer func() {
		problem := errors.Join(warning, failure)
		if failure != nil && login == "" {
			problem = fmt.Errorf("GitHub webhook 对账：%w", failure)
		}
		g.mu.Lock()
		g.hookLogin, g.hookProblem = login, problem
		g.mu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(parent, githubSyncTimeout)
	defer cancel()
	if !g.settings.NewIssues && !g.settings.Review {
		if err := g.hooks.lock(ctx); err != nil {
			return err
		}
		empty := len(g.hooks.records) == 0
		<-g.hooks.gate
		if empty {
			return nil
		}
	}
	client, err := g.connect(ctx)
	if err != nil {
		return err
	}
	user, err := githubAccount(ctx, client)
	if err != nil {
		return err
	}
	login = user.Login
	warning, failure = g.hooks.sync(ctx, client, login, g.settings)
	return failure
}

// sync returns configuration warnings separately from failures that need an early retry.
func (h *githubHooks) sync(ctx context.Context, client *githubClient, login string, settings githubOptions) (warning, failure error) {
	if err := h.lock(ctx); err != nil {
		return nil, err
	}
	defer func() { <-h.gate }()
	if h.stopped {
		return nil, nil
	}
	var events []string
	if settings.NewIssues {
		events = append(events, "issues")
	}
	if settings.Review {
		events = append(events, "pull_request")
	}
	desired := make(map[string]bool)
	if len(events) > 0 {
		for _, repo := range settings.repoPatterns {
			if explicitGitHubRepo(repo) {
				desired[repo] = true
			} else {
				warning = errors.Join(warning, fmt.Errorf("仓库 %q 未建立 webhook，请逐个填写 owner/name", repo))
			}
		}
		if len(desired) == 0 && warning == nil {
			warning = errors.New("请填写要启用 GitHub webhook 的仓库（owner/name）")
		}
	}
	var problem error
	for _, failed := range h.removeUnused(ctx, desired) {
		problem = errors.Join(problem, fmt.Errorf("删除 %s 的 webhook：%s", failed.Repo, failed.Reason))
	}
	if len(desired) == 0 {
		return warning, problem
	}
	if h.endpoint == nil {
		return errors.Join(warning, errors.New("请升级 Collie Hub 以启用 GitHub 仓库 webhook")), problem
	}
	inventory := slices.AppendSeq(slices.Collect(maps.Keys(desired)), maps.Keys(h.records))
	slices.Sort(inventory)
	identity := githubIdentity{Login: login, Repos: slices.Compact(inventory)}
	if settings.Review {
		teams, err := githubList[struct{ ID int64 }](ctx, client, "/user/teams?per_page=100")
		if err != nil {
			teamProblem := fmt.Errorf("部分团队评审可能漏收，请检查 gh 的 read:org 授权：%w", err)
			if errors.Is(err, githubHTTPError(http.StatusForbidden)) {
				warning = errors.Join(warning, teamProblem)
			} else {
				problem = errors.Join(problem, teamProblem)
			}
		}
		for _, team := range teams {
			identity.TeamIDs = append(identity.TeamIDs, team.ID)
		}
	}
	endpoint, err := h.endpoint(ctx, identity)
	if err != nil {
		return warning, errors.Join(problem, err)
	}
	for repo := range desired {
		if err := h.reconcileRepo(ctx, repo, endpoint, events); err != nil {
			problem = errors.Join(problem, fmt.Errorf("%s 的 webhook：%w", repo, err))
		}
	}
	return warning, problem
}

func (h *githubHooks) cleanup(ctx context.Context) (githubCleanupResult, error) {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	if err := h.lock(ctx); err != nil {
		return githubCleanupResult{}, err
	}
	defer func() { <-h.gate }()
	h.stopped = true
	return githubCleanupResult{Failures: h.removeUnused(ctx, nil)}, nil
}

func (h *githubHooks) removeUnused(ctx context.Context, desired map[string]bool) []githubCleanupFailure {
	var failures []githubCleanupFailure
	for _, repo := range slices.Sorted(maps.Keys(h.records)) {
		if !desired[repo] {
			if err := h.reconcileRepo(ctx, repo, githubHookEndpoint{}, nil); err != nil {
				failures = append(failures, githubCleanupFailure{Repo: repo, Reason: err.Error()})
			}
		}
	}
	return failures
}

func (h *githubHooks) reconcileRepo(ctx context.Context, repo string, endpoint githubHookEndpoint, events []string) error {
	path := "repos/" + repo + "/hooks"
	var pages [][]githubListedHook
	if err := h.api(ctx, "GET", path+"?per_page=100", nil, &pages); err != nil {
		return err
	}
	entry := h.records[repo]
	var current githubListedHook
	for _, page := range pages {
		for _, hook := range page {
			if hook.ID <= 0 || hook.Name != "web" || hook.Config.URL == "" ||
				(hook.Config.URL != endpoint.URL && hook.Config.URL != entry.URL && hook.Config.URL != entry.PreviousURL) {
				continue
			}
			if endpoint.URL != "" && current.ID == 0 {
				current = hook
				continue
			}
			if err := h.api(ctx, "DELETE", fmt.Sprintf("%s/%d", path, hook.ID), nil, nil); err != nil {
				return err
			}
		}
	}
	if endpoint.URL == "" {
		return h.save(repo, githubHookRecord{})
	}
	secret := sha256.Sum256([]byte(endpoint.Secret))
	fingerprint := hex.EncodeToString(secret[:])
	slices.Sort(current.Events)
	if current.ID != 0 && current.ID == entry.ID && entry.SecretHash == fingerprint && current.Config.URL == endpoint.URL &&
		current.Config.ContentType == "json" && current.Config.InsecureSSL == "0" && current.Active && slices.Equal(events, current.Events) {
		return nil
	}
	// Record intent before sending a write whose response might be lost.
	intent := githubHookRecord{URL: endpoint.URL}
	if current.ID != 0 && current.Config.URL != endpoint.URL {
		intent.PreviousURL = current.Config.URL
	}
	if err := h.save(repo, intent); err != nil {
		return err
	}
	body := map[string]any{
		"active": true, "events": events,
		"config": map[string]string{"url": endpoint.URL, "secret": endpoint.Secret, "content_type": "json", "insecure_ssl": "0"},
	}
	method := "POST"
	if current.ID != 0 {
		method, path = "PATCH", fmt.Sprintf("%s/%d", path, current.ID)
	} else {
		body["name"] = "web"
	}
	var updated githubListedHook
	if err := h.api(ctx, method, path, body, &updated); err != nil {
		return err
	}
	if updated.ID <= 0 {
		return errors.New("GitHub 未确认 webhook")
	}
	return h.save(repo, githubHookRecord{URL: endpoint.URL, ID: updated.ID, SecretHash: fingerprint})
}

func (h *githubHooks) save(repo string, entry githubHookRecord) error {
	previous, exists := h.records[repo]
	if entry.URL == "" {
		delete(h.records, repo)
	} else {
		h.records[repo] = entry
	}
	if err := writeGitHubState(h.path, h.records); err != nil {
		if exists {
			h.records[repo] = previous
		} else {
			delete(h.records, repo)
		}
		return fmt.Errorf("保存 GitHub webhook 状态：%w", err)
	}
	return nil
}

func githubHookAPI(ctx context.Context, method, path string, body, result any) error {
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	args := []string{"api", "--hostname", "github.com", "--method", method, path}
	if method == "GET" {
		args = append(args, "--paginate", "--slurp")
	}
	var input []byte
	if body != nil {
		var err error
		input, err = json.Marshal(body)
		if err != nil {
			return err
		}
		args = append(args, "--input", "-")
	}
	cmd := exec.CommandContext(ctx, "gh", args...)
	cmd.Stdin = bytes.NewReader(input)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, err := cmd.Output()
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// gh diagnostics can include the request URL or body. Return only a fixed message.
		for _, status := range []string{"HTTP 401", "HTTP 403", "HTTP 404"} {
			if strings.Contains(stderr.String(), status) {
				return fmt.Errorf("GitHub 管理仓库 webhook 返回 %s，请确认仓库存在且账号有管理权限，并运行 gh auth refresh -h github.com -s admin:repo_hook", status)
			}
		}
		return errors.New("gh api 管理 GitHub webhook 失败")
	}
	if result != nil && json.Unmarshal(output, result) != nil {
		return errors.New("无法读取 GitHub webhook 响应")
	}
	return nil
}
