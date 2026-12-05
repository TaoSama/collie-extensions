package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestGitHubIssueImportSurvivesConcurrentSyncAndRedelivery(t *testing.T) {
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
			payload = `{"login":"owner"}`
		case "/notifications":
			close(started)
			select {
			case <-resume:
			case <-r.Context().Done():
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
	importIssue := func(g *githubInbox, params string) *rpcError {
		t.Helper()
		_, err := g.handle(ctx, frame{Method: "connector.inbox.github.import_issue", Params: []byte(params)})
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
	close(resume)
	if err := <-synced; err != nil {
		t.Fatal(err)
	}
	view := inbox.view()
	if len(view.Items) != 1 || view.Count != 1 {
		t.Fatalf("concurrent sync lost the new issue: %+v", view)
	}
	row := view.Items[0]
	if row.ID != "Org/Repo/issues/7" || row.Actor != "alice" || row.Kind != "new_issue" || !row.At.Equal(created) {
		t.Fatalf("wrong issue data: %+v", row)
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
