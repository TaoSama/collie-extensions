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
	"testing"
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
	settings := githubOptions{Repos: "Org/Repo, org/repo, org/*", Review: true, NewIssues: true}
	h := open()
	lostResponse = true
	if err := h.sync(t.Context(), client, "me", settings); err == nil || !strings.Contains(err.Error(), "org/*") || !strings.Contains(err.Error(), "lost response") {
		t.Fatalf("expected wildcard and retry diagnostics, got %v", err)
	}
	if len(hooks) != 3 || !slices.Equal(hooks[3].Events, []string{"issues", "pull_request"}) {
		t.Fatalf("unexpected create: %+v", hooks)
	}
	settings.Repos = "org/repo"
	h = open()
	if err := h.sync(t.Context(), client, "me", settings); err != nil {
		t.Fatal(err)
	}
	if err := h.sync(t.Context(), client, "me", settings); err != nil {
		t.Fatal(err)
	}
	settings.Review = false
	if err := h.sync(t.Context(), client, "me", settings); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(hooks[3].Events, []string{"issues"}) {
		t.Fatalf("individual option did not update events: %v", hooks[3].Events)
	}
	raw, err := os.ReadFile(h.path)
	if err != nil || strings.Contains(string(raw), endpoint.Secret) {
		t.Fatal("state must be stored without the raw webhook secret")
	}
	settings.Repos = ""
	if err := h.sync(t.Context(), client, "me", settings); err == nil || !strings.Contains(err.Error(), "owner/name") || len(hooks) != 2 {
		t.Fatalf("clearing repositories should remove the managed hook: %v, %v", err, hooks)
	}
	settings.Repos = "org/repo"
	if err := h.sync(t.Context(), client, "me", settings); err != nil {
		t.Fatal(err)
	}
	if result, err := h.cleanup(t.Context()); err != nil || len(result.Failures) != 0 {
		t.Fatalf("cleanup: %+v (%v)", result, err)
	}
	if err := h.sync(t.Context(), client, "me", settings); err != nil || len(hooks) != 2 || len(h.records) != 0 {
		t.Fatalf("cleanup must stop sync and preserve other hooks: %v, %v", err, hooks)
	}
	want := []string{"GET", "POST", "GET", "PATCH", "GET", "GET", "PATCH", "GET", "DELETE", "GET", "POST", "GET", "DELETE"}
	if !slices.Equal(methods, want) {
		t.Fatalf("API methods = %v, want %v", methods, want)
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
