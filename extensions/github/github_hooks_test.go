package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestGitHubHookReconciliation(t *testing.T) {
	dir := t.TempDir()
	endpoint := githubHookEndpoint{URL: "https://hub.example/hooks/managed/github/00112233445566778899aabb", Secret: "test-signature-secret"}
	var methods []string
	var lostResponse bool
	hooks := map[int64]githubListedHook{}
	for id, url := range map[int64]string{1: endpoint.URL + "-other", 2: "https://different.example/hooks"} {
		hook := githubListedHook{ID: id, Name: "web", Active: true}
		hook.Config.URL = url
		hooks[id] = hook
	}
	nextID := int64(3)
	api := func(_ context.Context, method, path string, body, result any) error {
		methods = append(methods, method)
		if !strings.HasPrefix(path, "repos/org/repo/hooks") {
			t.Fatalf("unexpected repo API path %q", path)
		}
		if method == "GET" {
			var page []githubListedHook
			for _, hook := range hooks {
				page = append(page, hook)
			}
			*result.(*[][]githubListedHook) = [][]githubListedHook{nil, page}
			return nil
		}
		var id int64
		if method == "POST" {
			id = nextID
			nextID++
		} else {
			last := path[strings.LastIndex(path, "/")+1:]
			var err error
			if id, err = strconv.ParseInt(last, 10, 64); err != nil {
				return err
			}
		}
		if method == "DELETE" {
			delete(hooks, id)
			return nil
		}
		fields := body.(map[string]any)
		config := fields["config"].(map[string]string)
		if config["secret"] != endpoint.Secret || config["content_type"] != "json" || config["insecure_ssl"] != "0" {
			t.Fatal("hook creation must enable signed JSON delivery over verified HTTPS")
		}
		hook := githubListedHook{ID: id, Name: "web", Active: true, Events: fields["events"].([]string)}
		hook.Config.URL, hook.Config.ContentType, hook.Config.InsecureSSL = config["url"], config["content_type"], config["insecure_ssl"]
		hooks[id] = hook
		if lostResponse {
			lostResponse = false
			return errors.New("mock lost response")
		}
		*result.(*githubListedHook) = hook
		return nil
	}
	github := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/user/teams" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `[{"id":77}]`)
	}))
	defer github.Close()
	client := &githubClient{base: github.URL, http: github.Client()}
	open := func() *githubHooks {
		h, err := newGitHubHooks(dir)
		if err != nil {
			t.Fatal(err)
		}
		h.api = api
		h.endpoint = func(_ context.Context, identity githubIdentity) (githubHookEndpoint, error) {
			if identity.Login != "me" || len(identity.TeamIDs) != 0 && !slices.Equal(identity.TeamIDs, []int64{77}) {
				t.Fatalf("incorrect identity: %+v", identity)
			}
			return endpoint, nil
		}
		return h
	}
	settings := githubSettings(map[string]any{"repos": "Org/Repo, org/repo, org/*", "new_issues": true})
	h := open()
	sync := func() error {
		warning, err := h.sync(t.Context(), client, "me", settings)
		return errors.Join(warning, err)
	}
	lostResponse = true
	if err := sync(); err == nil || !strings.Contains(err.Error(), "org/*") || !strings.Contains(err.Error(), "lost response") {
		t.Fatalf("expected wildcard and retry diagnostics, got %v", err)
	}
	if len(hooks) != 3 || !slices.Equal(hooks[3].Events, []string{"issues", "pull_request"}) {
		t.Fatalf("unexpected create: %+v", hooks)
	}
	settings = githubSettings(map[string]any{"repos": "org/repo", "new_issues": true, "review": settings.Review})
	h = open()
	if err := sync(); err != nil {
		t.Fatal(err)
	}
	if err := sync(); err != nil {
		t.Fatal(err)
	}
	settings.Review = false
	if err := sync(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(hooks[3].Events, []string{"issues"}) {
		t.Fatalf("individual option did not update events: %v", hooks[3].Events)
	}
	raw, err := os.ReadFile(h.path)
	if err != nil || strings.Contains(string(raw), endpoint.Secret) {
		t.Fatal("state must be stored without the raw webhook secret")
	}
	settings = githubSettings(map[string]any{"new_issues": true, "review": false})
	if err := sync(); err == nil || !strings.Contains(err.Error(), "owner/name") || len(hooks) != 2 {
		t.Fatalf("clearing repositories should remove the managed hook: %v, %v", err, hooks)
	}
	settings = githubSettings(map[string]any{"repos": "org/repo", "new_issues": true, "review": settings.Review})
	if err := sync(); err != nil {
		t.Fatal(err)
	}
	if result, err := h.cleanup(t.Context()); err != nil || len(result.Failures) != 0 {
		t.Fatalf("cleanup: %+v (%v)", result, err)
	}
	if err := sync(); err != nil || len(hooks) != 2 || len(h.records) != 0 {
		t.Fatalf("cleanup must stop sync and preserve other hooks: %v, %v", err, hooks)
	}
	want := []string{"GET", "POST", "GET", "PATCH", "GET", "GET", "PATCH", "GET", "DELETE", "GET", "POST", "GET", "DELETE"}
	if !slices.Equal(methods, want) {
		t.Fatalf("API methods = %v, want %v", methods, want)
	}
}

func TestGitHubHookWorkerKeepsInboxIndependentAndTracksAccount(t *testing.T) {
	inbox, account := newGitHubHookWorkerTestInbox(t, "org/repo, org/*")
	h := inbox.hooks
	endpoint := githubHookEndpoint{URL: "https://hub.example/hooks/managed/github/00112233445566778899aabb", Secret: "test"}
	identities := make(chan string, 10)
	h.endpoint = func(_ context.Context, identity githubIdentity) (githubHookEndpoint, error) {
		identities <- identity.Login
		return endpoint, nil
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var reads atomic.Int32
	var remote githubListedHook
	h.api = func(ctx context.Context, method, _ string, _ any, into any) error {
		switch method {
		case "GET":
			if reads.Add(1) == 1 {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			if remote.ID != 0 {
				*into.(*[][]githubListedHook) = [][]githubListedHook{{remote}}
			}
		case "POST":
			remote = githubListedHook{ID: 1, Name: "web", Active: true, Events: []string{"issues"}}
			remote.Config.URL, remote.Config.ContentType, remote.Config.InsecureSSL = endpoint.URL, "json", "0"
			*into.(*githubListedHook) = remote
		case "DELETE":
			remote = githubListedHook{}
		default:
			return fmt.Errorf("unexpected webhook method %s", method)
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	runGitHubHookWorkerForTest(t, inbox, ctx, time.Hour, time.Hour)
	expectIdentity := func(want string) {
		t.Helper()
		select {
		case got := <-identities:
			if got != want {
				t.Fatalf("reconciled identity: %q, want %q", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("did not reconcile identity %q", want)
		}
	}
	expectIdentity("me")
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("startup did not enter repository reconciliation")
	}
	for range 2 {
		if err := inbox.sync(ctx); err != nil || inbox.view().At == nil {
			t.Fatalf("webhook operation blocked inbox refresh: %v", err)
		}
	}
	waitCtx, stopWait := context.WithTimeout(ctx, 10*time.Millisecond)
	_, err := h.cleanup(waitCtx)
	stopWait()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cleanup must wait for in-flight reconciliation: %v", err)
	}
	close(release)
	awaitGitHubHookState(t, ctx, func() bool { return strings.Contains(inbox.view().Error, "org/*") })
	if err := inbox.sync(ctx); err != nil || !strings.Contains(inbox.view().Error, "org/*") || reads.Load() != 1 {
		t.Fatalf("refresh affected webhook reconciliation: error=%v, view=%q, management reads=%d", err, inbox.view().Error, reads.Load())
	}
	account.Store("other")
	if err := inbox.sync(ctx); err != nil {
		t.Fatal(err)
	}
	expectIdentity("other")
	awaitGitHubHookState(t, ctx, func() bool { return reads.Load() == 2 })
	account.Store("")
	if err := inbox.sync(ctx); !errors.Is(err, errGitHubLogin) || !inbox.view().Unlinked {
		t.Fatalf("sign out did not update inbox state: %v", err)
	}
	account.Store("other")
	if err := inbox.sync(ctx); err != nil {
		t.Fatal(err)
	}
	expectIdentity("other")
	awaitGitHubHookState(t, ctx, func() bool { return reads.Load() == 3 })

	if result, err := h.cleanup(ctx); err != nil || len(result.Failures) != 0 {
		t.Fatalf("cleanup: %+v (%v)", result, err)
	}
	account.Store("third")
	if err := inbox.sync(ctx); err != nil {
		t.Fatal(err)
	}
	awaitGitHubHookState(t, ctx, func() bool {
		inbox.mu.Lock()
		defer inbox.mu.Unlock()
		return inbox.hookLogin == "third"
	})
	if got := reads.Load(); got != 4 {
		t.Fatalf("webhook worker touched repositories after cleanup: management reads=%d", got)
	}
}

func TestGitHubHookWorkerRetriesFailuresAndReturnsToRegularCadence(t *testing.T) {
	inbox, _ := newGitHubHookWorkerTestInbox(t, "org/repo, org/*")
	attempts := make(chan struct{}, 4)
	release := make(chan struct{})
	var calls int
	inbox.hooks.endpoint = func(ctx context.Context, _ githubIdentity) (githubHookEndpoint, error) {
		calls++
		attempts <- struct{}{}
		if calls == 1 {
			return githubHookEndpoint{}, errors.New("temporary host failure")
		}
		if calls == 2 {
			select {
			case <-release:
			case <-ctx.Done():
				return githubHookEndpoint{}, ctx.Err()
			}
		}
		return githubHookEndpoint{URL: "https://hub.example/hooks/managed/github/00112233445566778899aabb", Secret: "test"}, nil
	}
	inbox.hooks.api = func(_ context.Context, method, _ string, _ any, into any) error {
		if method == "POST" {
			into.(*githubListedHook).ID = 1
		}
		return nil
	}
	const every = 500 * time.Millisecond
	const retry = 10 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	runGitHubHookWorkerForTest(t, inbox, ctx, every, retry)
	expectAttempt := func() {
		t.Helper()
		select {
		case <-ctx.Done():
			t.Fatal("did not reconcile webhook")
		case <-attempts:
		}
	}
	expectAttempt()
	select {
	case <-attempts:
	case <-time.After(every / 2):
		t.Fatal("webhook failure did not get an early retry")
	}
	if problem := inbox.view().Error; !strings.Contains(problem, "temporary host failure") {
		t.Fatalf("temporary failure missing from status: %q", problem)
	}
	close(release)
	awaitGitHubHookState(t, ctx, func() bool {
		problem := inbox.view().Error
		return strings.Contains(problem, "org/*") && !strings.Contains(problem, "temporary host failure")
	})
	select {
	case <-attempts:
		t.Fatal("configuration warning triggered the failure retry cadence")
	case <-time.After(5 * retry):
	}
	expectAttempt()
}

func TestGitHubHookConnectionFailureSurvivesInboxRefresh(t *testing.T) {
	inbox, _ := newGitHubHookWorkerTestInbox(t, "")
	inbox.settings.NewIssues = false
	if err := inbox.hooks.save("org/repo", githubHookRecord{
		URL: "https://hub.example/hooks/managed/github/00112233445566778899aabb",
	}); err != nil {
		t.Fatal(err)
	}
	inbox.hooks.api = func(_ context.Context, method, path string, _, _ any) error {
		if method != "GET" || path != "repos/org/repo/hooks?per_page=100" {
			t.Fatalf("unexpected hook API call: %s %s", method, path)
		}
		return nil
	}
	connect := inbox.client
	inbox.client = func(context.Context) (*githubClient, error) {
		return nil, errGitHubConnection
	}
	if err := inbox.syncHooks(t.Context()); !errors.Is(err, errGitHubConnection) {
		t.Fatalf("expected retryable hook connection error: %v", err)
	}
	inbox.client = connect
	if err := inbox.sync(t.Context()); err != nil || !strings.Contains(inbox.view().Error, errGitHubConnection.Error()) {
		t.Fatalf("inbox refresh lost webhook warning: %v, view=%q", err, inbox.view().Error)
	}
	if err := inbox.syncHooks(t.Context()); err != nil || inbox.view().Error != "" || len(inbox.hooks.records) != 0 {
		t.Fatalf("webhook recovery did not remove historical state and clear warning: %v, view=%q", err, inbox.view().Error)
	}
}

func TestGitHubHookSyncSkipsAuthAndAPIWhenDisabledAndEmpty(t *testing.T) {
	inbox, _ := newGitHubHookWorkerTestInbox(t, "org/repo")
	inbox.settings.NewIssues = false
	inbox.client = func(context.Context) (*githubClient, error) {
		t.Fatal("empty reconciliation requested GitHub credentials")
		return nil, nil
	}
	inbox.hooks.api = func(context.Context, string, string, any, any) error {
		t.Fatal("empty reconciliation called the hook API")
		return nil
	}
	if err := inbox.syncHooks(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func newGitHubHookWorkerTestInbox(t *testing.T, repos string) (*githubInbox, *atomic.Value) {
	t.Helper()
	account := new(atomic.Value)
	account.Store("me")
	github := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var response any
		switch r.URL.Path {
		case "/user":
			response = map[string]string{"login": account.Load().(string)}
		case "/notifications":
			response = []string{}
		case "/search/issues":
			response = map[string][]string{"items": {}}
		default:
			http.NotFound(w, r)
			return
		}
		if err := json.NewEncoder(w).Encode(response); err != nil {
			t.Errorf("encode GitHub fixture: %v", err)
		}
	}))
	t.Cleanup(github.Close)
	dir := t.TempDir()
	inbox, err := newGitHubInbox(dir, githubSettings(map[string]any{"repos": repos, "new_issues": true, "review": false}))
	if err != nil {
		t.Fatal(err)
	}
	inbox.hooks, err = newGitHubHooks(dir)
	if err != nil {
		t.Fatal(err)
	}
	inbox.client = func(context.Context) (*githubClient, error) {
		return &githubClient{base: github.URL, http: github.Client()}, nil
	}
	return inbox, account
}

func runGitHubHookWorkerForTest(t *testing.T, parent *githubInbox, ctx context.Context, every, retry time.Duration) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		parent.runHooks(ctx, every, retry)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func awaitGitHubHookState(t *testing.T, ctx context.Context, ready func() bool) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatal("timed out waiting for webhook state")
		case <-ticker.C:
		}
	}
}

func TestGitHubLegacyPollerStateMigration(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "inbox.json")
	saved := `{"login":"me","items":[{"id":"keep","kind":"review"},{"id":"remove","kind":"new_issue"}],"done":{"existing":{"item":{"kind":"assign"}}},"router":{"pending":[{"id":"old-delay"}]}}`
	if err := os.WriteFile(path, []byte(saved), 0o600); err != nil {
		t.Fatal(err)
	}
	inbox, err := newGitHubInbox(dir, githubOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(inbox.snapshot.Items) != 1 || inbox.snapshot.Items[0].ID != "keep" || len(inbox.snapshot.Done) != 1 {
		t.Fatalf("unexpected migrated snapshot: %+v", inbox.snapshot)
	}
	raw, err := os.ReadFile(path)
	if err != nil || !json.Valid(raw) || strings.Contains(string(raw), `"router"`) || strings.Contains(string(raw), "old-delay") {
		t.Fatalf("old poller state remains on disk: %s (%v)", raw, err)
	}
}

func TestGitHubHookAPIRedactsPermissionErrors(t *testing.T) {
	dir := t.TempDir()
	gh := `#!/bin/sh
echo 'do not expose this payload (HTTP 403)' >&2
exit 1
`
	if err := os.WriteFile(filepath.Join(dir, "gh"), []byte(gh), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	err := githubHookAPI(t.Context(), "POST", "repos/org/repo/hooks", map[string]string{"secret": "sensitive"}, nil)
	if err == nil || !strings.Contains(err.Error(), "gh auth refresh -h github.com -s admin:repo_hook") || strings.Contains(err.Error(), "payload") {
		t.Fatalf("expected a safe authorization diagnostic, got %v", err)
	}
}

func TestGitHubCleanupContinuesAfterPermissionsAndNotFound(t *testing.T) {
	h, err := newGitHubHooks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	endpoint := "https://hub.example/hooks/managed/github/00112233445566778899aabb"
	for _, repo := range []string{"org/a-missing", "org/b-revoked", "org/c-unaffected"} {
		if err := h.save(repo, githubHookRecord{URL: endpoint}); err != nil {
			t.Fatal(err)
		}
	}
	var deleted bool
	h.api = func(_ context.Context, method, path string, _, result any) error {
		if strings.Contains(path, "a-missing") {
			return errors.New("HTTP 404")
		}
		if strings.Contains(path, "b-revoked") {
			return errors.New("HTTP 403")
		}
		if method == "DELETE" {
			deleted = true
			return nil
		}
		hook := githubListedHook{ID: 42, Name: "web"}
		hook.Config.URL = endpoint
		*result.(*[][]githubListedHook) = [][]githubListedHook{{hook}}
		return nil
	}
	result, err := h.cleanup(t.Context())
	if err != nil || !deleted || len(result.Failures) != 2 || result.Failures[0].Repo != "org/a-missing" ||
		result.Failures[1].Repo != "org/b-revoked" || len(h.records) != 2 || !h.stopped {
		t.Fatalf("cleanup: %+v (%v); deleted third: %t", result, err, deleted)
	}
}
