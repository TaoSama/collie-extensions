package main

import (
	"context"
	"encoding/json"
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
	dir := t.TempDir()
	g, err := newGitHubInbox(dir, githubOptions{})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := githubSnapshot{Login: "owner", At: now}
	req := githubReadRequest{Login: snapshot.Login}
	for _, id := range []string{"1", "2", "3", "4", "5", "6"} {
		snapshot.Items = append(snapshot.Items, githubItem{
			ID: id, Repo: "owner/repo", Version: "v1", Unread: true,
			Notice: &githubNotice{ID: id, UpdatedAt: now, Unread: true},
		})
		req.Items = append(req.Items, githubReadItem{ID: id, Version: "v1"})
	}
	if err := g.saveSync(snapshot); err != nil {
		t.Fatal(err)
	}
	// A separate local read gets no host write request.
	readRPC[githubReadResult](t, g, "connector.inbox.items.read", githubReadRequest{Login: req.Login, Items: req.Items[5:]})
	req.Items = req.Items[:5]
	got := readRPC[githubReadResult](t, g, "connector.inbox.items.read", req)
	if got.Read != 5 || len(got.ReadBack) != 5 {
		t.Fatalf("read: %+v", got)
	}
	var requests []string
	var fourthAttempts int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Method+" "+r.URL.Path)
		switch r.Method + " " + r.URL.Path {
		case "GET /user":
			fmt.Fprint(w, `{"login":"owner"}`)
		case "GET /notifications/threads/1", "GET /notifications/threads/4", "GET /notifications/threads/5":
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
			fourthAttempts++
			if fourthAttempts == 1 {
				w.WriteHeader(http.StatusForbidden)
			} else {
				w.WriteHeader(http.StatusResetContent)
			}
		case "PATCH /notifications/threads/5":
			w.WriteHeader(http.StatusResetContent)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	client := func(context.Context) (*githubClient, error) {
		return &githubClient{base: srv.URL, http: srv.Client()}, nil
	}
	g.client = client
	result := readRPC[githubReadBackResult](t, g, "connector.read.mark", githubReadRequest{Login: req.Login, Items: got.ReadBack[:4]})
	if !reflect.DeepEqual(result, githubReadBackResult{
		Marked: []string{"1"}, Failed: map[string]string{"4": "GitHub 返回 403"}, Stopped: true,
	}) {
		t.Fatalf("first host batch: %+v", result)
	}
	if len(requests) != 7 || requests[len(requests)-1] != "PATCH /notifications/threads/4" {
		t.Fatalf("unexpected requests: %v", requests)
	}
	if err := g.saveSync(snapshot); err != nil {
		t.Fatal(err)
	}
	g, err = newGitHubInbox(dir, githubOptions{})
	if err != nil {
		t.Fatal(err)
	}
	g.client = client
	if slices.ContainsFunc(g.view().Items, func(item githubItemView) bool { return item.Unread }) {
		t.Fatal("sync regressed local same-version read after remote failure")
	}
	// A later read of another item should return both outstanding writes.
	req.Items = []githubReadItem{{ID: "missing", Version: "v1"}}
	got = readRPC[githubReadResult](t, g, "connector.inbox.items.read", req)
	if len(got.ReadBack) != 2 || got.ReadBack[0].ID != "4" || got.ReadBack[1].ID != "5" {
		t.Fatalf("read after restart should retry 4 and 5: %+v", got)
	}
	result = readRPC[githubReadBackResult](t, g, "connector.read.mark", githubReadRequest{Login: req.Login, Items: got.ReadBack})
	if !slices.Equal(result.Marked, []string{"4", "5"}) || len(result.Failed) != 0 || result.Stopped {
		t.Fatalf("retry: %+v", result)
	}
	if got := readRPC[githubReadResult](t, g, "connector.inbox.items.read", req); len(got.ReadBack) != 0 {
		t.Fatalf("completed batch was offered again: %+v", got)
	}
}

func readRPC[T any](t *testing.T, g *githubInbox, method string, req githubReadRequest) T {
	t.Helper()
	params, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	result, rpcErr := g.handle(t.Context(), frame{Method: method, Params: params})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	return result.(T)
}

func TestGitHubSyntheticReadStateTracksNewNotice(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	for _, kind := range []string{"ci", "new_issue"} {
		t.Run(kind, func(t *testing.T) {
			g, err := newGitHubInbox(t.TempDir(), githubOptions{CI: true, NewIssues: true})
			if err != nil {
				t.Fatal(err)
			}
			item := githubItem{ID: "owner/repo/issues/1", Repo: "owner/repo", Kind: kind, Version: "created", At: now, NeedsMe: true, Unread: true}
			if kind == "new_issue" {
				if err := g.saveIssue(item, "owner", "gh", now); err != nil {
					t.Fatal(err)
				}
			}
			syncNotice := func(notice *githubNotice) githubItemView {
				t.Helper()
				row := item
				row.Notice = notice
				if kind == "ci" {
					items := map[string]githubItem{item.ID: row}
					githubApplyChecks(item, githubSubject{}, []githubCheck{{Tone: "bad", At: now}}, g.settings, items)
					row = items[item.ID]
				} else {
					row.NeedsMe = false
				}
				if err := g.saveSync(githubSnapshot{Login: "owner", At: now, Items: []githubItem{row}}); err != nil {
					t.Fatal(err)
				}
				return g.view().Items[0]
			}
			notice := &githubNotice{ID: "42", UpdatedAt: now, Unread: true}
			row := syncNotice(notice)
			allow := true
			req := githubReadRequest{Login: "owner", AllowBack: &allow, Items: []githubReadItem{{
				ID: row.ID, Version: row.Version, ReadGeneration: row.ReadGeneration,
			}}}
			if got, err := g.read(req); err != nil || got.Read != 1 {
				t.Fatalf("read: %+v, %v", got, err)
			}
			if syncNotice(notice).Unread {
				t.Fatal("same notice became unread")
			}
			newNotice := &githubNotice{ID: notice.ID, UpdatedAt: now.Add(time.Second), Unread: true}
			row = syncNotice(newNotice)
			if !row.Unread || row.Version != req.Items[0].Version {
				t.Fatalf("new notice on same synthetic version: %+v", row)
			}
			if got, err := g.read(req); err != nil || got.Read != 0 || len(got.ReadBack) != 0 || !slices.Equal(got.Stale, []string{row.ID}) {
				t.Fatalf("old page confirmed a new notice: %+v, %v", got, err)
			}
			req.Items[0].ReadGeneration = ""
			if got, err := g.read(req); err != nil || !slices.Equal(got.Stale, []string{row.ID}) {
				t.Fatalf("page without a generation confirmed a notice: %+v, %v", got, err)
			}
			req.Items[0].ReadGeneration = row.ReadGeneration
			row = syncNotice(&githubNotice{ID: "43", UpdatedAt: newNotice.UpdatedAt, Unread: true})
			if got, err := g.read(req); err != nil || !slices.Equal(got.Stale, []string{row.ID}) {
				t.Fatalf("old thread confirmed a new thread: %+v, %v", got, err)
			}
			row = syncNotice(newNotice)
			if got, err := g.read(req); err != nil || got.Read != 1 || len(got.ReadBack) != 1 {
				t.Fatalf("read new notice: %+v, %v", got, err)
			}
			if syncNotice(newNotice).Unread {
				t.Fatal("same new notice became unread")
			}
			if err := g.mark(row.ID, "owner", row.Version, true); err != nil {
				t.Fatal(err)
			}
			row = syncNotice(&githubNotice{ID: "43", UpdatedAt: newNotice.UpdatedAt, Unread: true})
			if !row.Unread || row.DoneAt == nil {
				t.Fatalf("new thread should be unread and preserve done state: %+v", row)
			}
		})
	}
}

func TestGitHubReadBackRetriesAfterRestart(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	dir := t.TempDir()
	opts := githubSettings(map[string]any{})
	g, err := newGitHubInbox(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	n := githubNotification{ID: "42", UpdatedAt: now, Unread: true}
	n.Repository.FullName = "owner/repo"
	n.Subject.Title, n.Subject.Type, n.Subject.URL = "Issue", "Issue", githubAPI+"/repos/owner/repo/issues/1"
	item, ok := notificationItem(n, opts)
	if !ok {
		t.Fatal("test notification did not produce an item")
	}
	if err := g.saveSync(githubSnapshot{Login: "owner", At: now, Items: []githubItem{item}}); err != nil {
		t.Fatal(err)
	}
	req := githubReadRequest{Login: "owner", Items: []githubReadItem{{ID: item.ID, Version: item.Version}}}
	got := readRPC[githubReadResult](t, g, "connector.inbox.items.read", req)
	if len(got.ReadBack) != 1 {
		t.Fatalf("local read: %+v", got)
	}
	req.Items = got.ReadBack
	var attempts int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload string
		switch r.Method + " " + r.URL.Path {
		case "GET /user":
			payload = `{"login":"owner"}`
		case "GET /notifications":
			payload = fmt.Sprintf(`[{"id":"42","updated_at":%q,"unread":true,"subject":{"title":"Issue","type":"Issue","url":"https://api.github.com/repos/owner/repo/issues/1"},"repository":{"full_name":"owner/repo"}}]`, now.Format(time.RFC3339))
		case "GET /repos/owner/repo/issues/1":
			payload = `{"state":"open"}`
		case "GET /search/issues":
			payload = `{"items":[]}`
		case "GET /notifications/threads/42":
			payload = fmt.Sprintf(`{"unread":true,"updated_at":%q}`, now.Format(time.RFC3339))
		case "PATCH /notifications/threads/42":
			attempts++
			if attempts == 1 {
				w.WriteHeader(http.StatusForbidden)
			} else {
				w.WriteHeader(http.StatusResetContent)
			}
			return
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if _, err := fmt.Fprint(w, payload); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	defer srv.Close()
	client := func(context.Context) (*githubClient, error) {
		return &githubClient{base: srv.URL, http: srv.Client()}, nil
	}
	g.client = client
	result := readRPC[githubReadBackResult](t, g, "connector.read.mark", req)
	if result.Failed[item.ID] != "GitHub 返回 403" {
		t.Fatalf("first read back: %+v", result)
	}
	g, err = newGitHubInbox(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	g.client = client
	if err := g.sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || g.view().Items[0].Unread {
		t.Fatalf("poll changed local read or wrote outside the host's read-back request: PATCH attempts = %d", attempts)
	}
	// The next local read returns the pending generation for the host to authorize again.
	req.Items = []githubReadItem{{ID: item.ID, Version: item.Version}}
	got, err = g.read(req)
	if err != nil || got.Read != 0 || len(got.ReadBack) != 1 {
		t.Fatalf("read after restart: %+v, %v", got, err)
	}
	result = readRPC[githubReadBackResult](t, g, "connector.read.mark", githubReadRequest{Login: req.Login, Items: got.ReadBack})
	if !slices.Equal(result.Marked, []string{item.ID}) {
		t.Fatalf("retry: %+v", result)
	}
	g, err = newGitHubInbox(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	got, err = g.read(req)
	if err != nil || got.Read != 0 || len(got.ReadBack) != 0 || g.view().Items[0].Unread {
		t.Fatalf("read after successful retry: %+v, %v", got, err)
	}
	if attempts != 2 {
		t.Fatalf("PATCH attempts = %d, want 2 (initial failure and one successful retry)", attempts)
	}
}

func TestGitHubSyntheticReadWithoutNoticeSurvivesRestart(t *testing.T) {
	for _, tc := range []struct {
		name       string
		legacy     bool
		noticeAge  time.Duration
		wantUnread bool
	}{
		{"recorded without a notice", false, -time.Second, true},
		{"legacy read with earlier notice", true, -time.Second, false},
		{"legacy read with later notice", true, time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			g, err := newGitHubInbox(dir, githubOptions{})
			if err != nil {
				t.Fatal(err)
			}
			item := githubItem{ID: "owner/repo/pulls/1", Repo: "owner/repo", Version: "ci-v1", Kind: "ci", Unread: true}
			snapshot := githubSnapshot{Login: "owner", At: time.Now().UTC(), Items: []githubItem{item}}
			if tc.legacy {
				snapshot.Read = map[string]githubRead{item.ID: {Version: item.Version, At: snapshot.At}}
				if err := g.save(snapshot); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := g.saveSync(snapshot); err != nil {
					t.Fatal(err)
				}
				req := githubReadRequest{Login: snapshot.Login, Items: []githubReadItem{{ID: item.ID, Version: item.Version}}}
				if result, err := g.read(req); err != nil || result.Read != 1 || len(result.ReadBack) != 0 {
					t.Fatalf("read without notice: %+v, %v", result, err)
				}
			}
			g, err = newGitHubInbox(dir, githubOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if g.view().Items[0].Unread {
				t.Fatal("restart changed the local read state")
			}
			item.Notice = &githubNotice{ID: "42", UpdatedAt: g.snapshot.Read[item.ID].At.Add(tc.noticeAge), Unread: true}
			snapshot.Items[0] = item
			if err := g.saveSync(snapshot); err != nil {
				t.Fatal(err)
			}
			if got := g.view().Items[0].Unread; got != tc.wantUnread {
				t.Fatalf("unread = %v, want %v", got, tc.wantUnread)
			}
		})
	}
}
