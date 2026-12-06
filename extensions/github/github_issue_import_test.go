package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestGitHubIssueImportSurvivesConcurrentSyncAndRedelivery(t *testing.T) {
	for _, tc := range []struct {
		name, initial, login string
		unauthorized         bool
	}{
		{"first sync", "", "owner", false},
		{"same account", "owner", "owner", false},
		{"account switch", "owner", "another-account", false},
		{"first sync switches account", "", "another-account", false},
		{"switched account survives old sync error", "owner", "another-account", true},
	} {
		t.Run(tc.name, func(t *testing.T) { testGitHubConcurrentImport(t, tc.initial, tc.login, tc.unauthorized) })
	}
}

func testGitHubConcurrentImport(t *testing.T, initial, login string, unauthorized bool) {
	t.Helper()
	ctx := t.Context()
	created := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	started, resume := make(chan struct{}), make(chan struct{})
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected GitHub write: %s %s", r.Method, r.URL.Path)
		}
		var payload string
		switch r.URL.Path {
		case "/user":
			account := "owner"
			if r.Header.Get("Authorization") == "Bearer import" {
				account = login
			}
			payload = fmt.Sprintf(`{"login":%q}`, account)
		case "/notifications":
			close(started)
			select {
			case <-resume:
			case <-r.Context().Done():
				return
			}
			if unauthorized {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			payload = `[]`
		case "/search/issues":
			payload = `{"items":[]}`
		case "/repos/org/repo/issues/7":
			payload = fmt.Sprintf(`{"number":7,"title":"Opened an issue","body":"## Steps\nOpen the inbox.","user":{"login":"alice"},"html_url":"https://github.com/Org/Repo/issues/7","state":"open","created_at":%q}`, created.Format(time.RFC3339))
		case "/repos/Org/Repo/issues/7":
			payload = `{"state":"open","body":"## Updated steps\nOpen the inbox."}`
		case "/repos/Org/Repo/issues/7/timeline":
			payload = `[]`
		default:
			t.Errorf("unexpected GitHub request: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if _, err := fmt.Fprint(w, payload); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	defer mock.Close()
	dir := t.TempDir()
	options := githubSettings(map[string]any{"repos": "Org/Repo, other/*", "new_issues": true})
	open := func() *githubInbox {
		t.Helper()
		inbox, err := newGitHubInbox(dir, options)
		if err != nil {
			t.Fatal(err)
		}
		inbox.client = func(context.Context) (*githubClient, error) {
			return &githubClient{base: mock.URL, http: mock.Client(), token: "test", source: "gh"}, nil
		}
		return inbox
	}
	inbox := open()
	type importContextKey struct{}
	inbox.client = func(ctx context.Context) (*githubClient, error) {
		token := "poll"
		if ctx.Value(importContextKey{}) != nil {
			token = "import"
		}
		return &githubClient{base: mock.URL, http: mock.Client(), token: token, source: "gh"}, nil
	}
	if err := inbox.saveSync(githubSnapshot{Login: initial}); err != nil {
		t.Fatal(err)
	}
	importIssue := func(g *githubInbox, params string) *rpcError {
		t.Helper()
		_, err := g.handle(context.WithValue(ctx, importContextKey{}, true), frame{Method: "connector.inbox.github.import_issue", Params: []byte(params)})
		return err
	}
	if err := importIssue(inbox, `{"repo":"other/repo","number":7}`); err == nil || err.Code != "invalid_params" {
		t.Fatalf("wildcard repository import: %v", err)
	}
	synced := make(chan error, 1)
	syncCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() { synced <- inbox.sync(syncCtx) }()
	select {
	case <-started:
	case err := <-synced:
		t.Fatalf("sync ended before notifications: %v", err)
	}
	const issue = `{"repo":"org/repo","number":7}`
	if err := importIssue(inbox, issue); err != nil {
		t.Fatal(err)
	}
	before := inbox.view()
	close(resume)
	err := <-synced
	if unauthorized {
		if !errors.Is(err, githubHTTPError(http.StatusUnauthorized)) {
			t.Fatalf("old sync error: %v", err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
	view := inbox.view()
	if unauthorized && (view.Unlinked != before.Unlinked || view.Error != before.Error || view.Attempted != nil) {
		t.Fatalf("old sync error changed the current account's status: %+v", view)
	}
	if view.Login != login || len(view.Items) != 1 || view.Count != 1 {
		t.Fatalf("concurrent sync lost the new issue: %+v", view)
	}
	row := view.Items[0]
	if row.ID != "Org/Repo/issues/7" || row.Actor != "alice" || row.Kind != "new_issue" || !row.At.Equal(created) {
		t.Fatalf("wrong issue data: %+v", row)
	}
	if login != "owner" {
		if persisted := open().view(); persisted.Login != login || len(persisted.Items) != 1 {
			t.Fatalf("the current account and issue must survive restart: %+v", persisted)
		}
		return
	}
	if err := inbox.mark(row.ID, "owner", row.Version, true); err != nil {
		t.Fatal(err)
	}
	inbox = open()
	out, rpcErr := inbox.handle(ctx, frame{Method: "connector.inbox.items.detail", Params: []byte(`{"id":"Org/Repo/issues/7","login":"owner"}`)})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	if detail := out.(githubDetail); detail.Body != "## Updated steps\nOpen the inbox." {
		t.Fatalf("detail did not use the current Issue body: %+v", detail)
	}
	if err := importIssue(inbox, issue); err != nil {
		t.Fatal(err)
	}
	view = inbox.view()
	if len(view.Items) != 1 || view.Count != 0 || view.Items[0].DoneAt == nil {
		t.Fatalf("redelivery changed the done issue: %+v", view)
	}
	notification := row.githubItem
	notification.Kind = "mention"
	notification.Version = "mention-1"
	if err := inbox.saveSync(githubSnapshot{Login: "owner", At: time.Now(), Items: []githubItem{notification}}); err != nil {
		t.Fatal(err)
	}
	view = inbox.view()
	if len(view.Items) != 1 || view.Count != 1 || view.Items[0].Kind != "mention" {
		t.Fatalf("notification did not take precedence over webhook: %+v", view)
	}
}

func TestGitHubLateIssueImportCannotReplaceNewAccount(t *testing.T) {
	started, resume := make(chan struct{}), make(chan struct{})
	created := time.Now().UTC().Add(-time.Hour).Format(time.RFC3339)
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload string
		switch r.URL.Path {
		case "/user":
			if r.Header.Get("Authorization") == "Bearer import" {
				payload = `{"login":"owner"}`
			} else {
				payload = `{"login":"another-account"}`
			}
		case "/repos/org/repo/issues/7":
			close(started)
			select {
			case <-resume:
			case <-r.Context().Done():
				return
			}
			payload = fmt.Sprintf(`{"number":7,"html_url":"https://github.com/org/repo/issues/7","state":"open","created_at":%q}`, created)
		case "/notifications":
			payload = `[]`
		case "/search/issues":
			payload = `{"items":[]}`
		default:
			t.Errorf("unexpected GitHub request: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if _, err := fmt.Fprint(w, payload); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	defer mock.Close()
	inbox, err := newGitHubInbox(t.TempDir(), githubOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := inbox.saveSync(githubSnapshot{Login: "owner"}); err != nil {
		t.Fatal(err)
	}
	type importContextKey struct{}
	inbox.client = func(ctx context.Context) (*githubClient, error) {
		token := "poll"
		if ctx.Value(importContextKey{}) != nil {
			token = "import"
		}
		return &githubClient{base: mock.URL, http: mock.Client(), token: token, source: "gh"}, nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	imported := make(chan error, 1)
	go func() {
		imported <- inbox.importIssue(context.WithValue(ctx, importContextKey{}, true), githubIssueRef{Repo: "org/repo", Number: 7})
	}()
	select {
	case <-started:
	case err := <-imported:
		t.Fatalf("import ended before reading the issue: %v", err)
	}
	if err := inbox.sync(ctx); err != nil {
		t.Fatal(err)
	}
	close(resume)
	if err := <-imported; !errors.Is(err, errGitHubAccountChanged) {
		t.Fatalf("late import: %v", err)
	}
	if view := inbox.view(); view.Login != "another-account" || len(view.Items) != 0 {
		t.Fatalf("late import changed the current account: %+v", view)
	}
}
