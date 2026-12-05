package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"
	"time"
)

func TestGitHubReadPersistsAcrossSyncAndRestart(t *testing.T) {
	dir := t.TempDir()
	opts := githubOptions{NewIssues: true}
	now := time.Now().UTC().Truncate(time.Second)
	item := githubItem{ID: "owner/repo/pulls/1", Repo: "owner/repo", Version: "v1", Unread: true}
	issue := githubItem{ID: "owner/repo/issues/2", Repo: "owner/repo", Version: "created", At: now, NeedsMe: true, Unread: true}
	g, err := newGitHubInbox(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := githubSnapshot{Login: "owner", At: now, Items: []githubItem{item}}
	if err := g.saveSync(snapshot); err != nil {
		t.Fatal(err)
	}
	if err := g.saveIssue(issue, "owner", "gh", now); err != nil {
		t.Fatal(err)
	}
	req := githubReadRequest{Login: "owner", Items: []githubReadItem{
		{ID: item.ID, Version: item.Version},
		{ID: issue.ID, Version: issue.Version},
		{ID: issue.ID, Version: issue.Version},
		{ID: "missing", Version: "v1"},
	}}
	got, err := g.read(req)
	if err != nil || got.Read != 2 || !slices.Equal(got.Stale, []string{"missing"}) || len(got.ReadBack) != 0 {
		t.Fatalf("local read: %+v, %v", got, err)
	}
	// A retained webhook Issue can outlive its read record's age limit on sync.
	g.snapshot.Read[issue.ID] = githubRead{Version: issue.Version, At: now.Add(-githubRetention - time.Hour)}
	if err := g.saveSync(snapshot); err != nil {
		t.Fatal(err)
	}
	g, err = newGitHubInbox(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	rows := g.view().Items
	if len(rows) != 2 || slices.ContainsFunc(rows, func(row githubItemView) bool { return row.Unread }) {
		t.Fatalf("read state after restart: %+v", rows)
	}
	item.Version = "v2"
	snapshot.Items = []githubItem{item}
	if err := g.saveSync(snapshot); err != nil {
		t.Fatal(err)
	}
	got, err = g.read(req)
	if err != nil || got.Read != 0 || !slices.Equal(got.Stale, []string{item.ID, "missing"}) {
		t.Fatalf("stale read: %+v, %v", got, err)
	}
	if !slices.ContainsFunc(g.view().Items, func(row githubItemView) bool { return row.ID == item.ID && row.Unread }) {
		t.Fatal("new version should be unread")
	}
	if err := g.saveIssue(issue, "another-account", "gh", now); err != nil {
		t.Fatal(err)
	}
	if len(g.snapshot.Read) != 0 || !g.view().Items[0].Unread {
		t.Fatal("webhook import retained the previous account's read state")
	}
	if _, err := g.read(req); err == nil {
		t.Fatal("previous account was allowed to read the current account's items")
	}
}

func TestGitHubSyntheticReadBackUsesUnreadNotice(t *testing.T) {
	now := time.Now().UTC()
	for _, unread := range []bool{false, true} {
		t.Run(fmt.Sprint(unread), func(t *testing.T) {
			notice := &githubNotice{ID: "42", UpdatedAt: now, Unread: unread}
			pr := githubItem{ID: "owner/repo/pulls/1", Notice: notice}
			items := map[string]githubItem{pr.ID: pr}
			githubApplyChecks(githubItem{ID: pr.ID}, githubSubject{}, []githubCheck{{Tone: "bad", At: now}}, githubOptions{CI: true}, items)
			if row := items[pr.ID]; row.Kind != "ci" || !row.Unread || row.Notice.canReadBack() != unread {
				t.Fatalf("CI row: %+v", row)
			}
			issue := githubItem{ID: "owner/repo/issues/2", At: now, Unread: true, NeedsMe: true, Kind: "new_issue"}
			g := githubInbox{settings: githubOptions{NewIssues: true}}
			rows := g.inboxItems(githubSnapshot{
				Issues: map[string]githubItem{issue.ID: issue},
				Items:  []githubItem{{ID: issue.ID, Notice: notice}},
			}, now)
			if len(rows) != 1 || rows[0].Kind != "new_issue" || !rows[0].Unread || rows[0].Notice.canReadBack() != unread {
				t.Fatalf("webhook rows: %+v", rows)
			}
		})
	}
}

func TestGitHubReadBackGuardsSourceVersionAndKeepsLocalRead(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	g, err := newGitHubInbox(t.TempDir(), githubOptions{})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := githubSnapshot{Login: "owner", At: now}
	req := githubReadRequest{Login: snapshot.Login}
	for _, id := range []string{"1", "2", "3", "4", "5"} {
		snapshot.Items = append(snapshot.Items, githubItem{
			ID: id, Repo: "owner/repo", Version: "v1", Unread: true,
			Notice: &githubNotice{ID: id, UpdatedAt: now, Unread: true},
		})
		req.Items = append(req.Items, githubReadItem{ID: id, Version: "v1"})
	}
	if err := g.saveSync(snapshot); err != nil {
		t.Fatal(err)
	}
	got, err := g.read(req)
	if err != nil || got.Read != 5 || len(got.ReadBack) != 5 {
		t.Fatalf("read: %+v, %v", got, err)
	}
	var requests []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Method+" "+r.URL.Path)
		switch r.Method + " " + r.URL.Path {
		case "GET /user":
			fmt.Fprint(w, `{"login":"owner"}`)
		case "GET /notifications/threads/1", "GET /notifications/threads/4":
			fmt.Fprintf(w, `{"unread":true,"updated_at":%q}`, now.Format(time.RFC3339))
		case "GET /notifications/threads/2":
			fmt.Fprintf(w, `{"unread":true,"updated_at":%q}`, now.Add(time.Second).Format(time.RFC3339))
		case "GET /notifications/threads/3":
			fmt.Fprint(w, `{"unread":false}`)
		case "PATCH /notifications/threads/1":
			buf, err := io.ReadAll(r.Body)
			if err != nil || len(buf) != 0 {
				t.Errorf("unexpected PATCH body: %q, %v", buf, err)
			}
			w.WriteHeader(http.StatusResetContent)
		case "PATCH /notifications/threads/4":
			w.WriteHeader(http.StatusForbidden)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	g.client = func(context.Context) (*githubClient, error) {
		return &githubClient{base: srv.URL, http: srv.Client()}, nil
	}
	result, err := g.markReadBack(t.Context(), githubReadRequest{Login: req.Login, Items: got.ReadBack})
	if err != nil || !reflect.DeepEqual(result, githubReadBackResult{
		Marked: []string{"1"}, Failed: map[string]string{"4": "GitHub 返回 403", "5": "GitHub 返回 403"}, Stopped: true,
	}) {
		t.Fatalf("read back: %+v, %v", result, err)
	}
	if len(requests) != 7 || requests[len(requests)-1] != "PATCH /notifications/threads/4" {
		t.Fatalf("unexpected requests: %v", requests)
	}
	if err := g.saveSync(snapshot); err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(g.view().Items, func(item githubItemView) bool { return item.Unread }) {
		t.Fatal("sync regressed local same-version read after remote failure")
	}
}
