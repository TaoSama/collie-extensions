package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestGitHubRouterSkipsRejectedPayload(t *testing.T) {
	var attempts atomic.Int32
	webhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, `{"ok":true,"trigger":"t1"}`)
	}))
	defer webhook.Close()
	endpoint, err := url.Parse(webhook.URL)
	if err != nil {
		t.Fatal(err)
	}
	inbox, err := newGitHubInbox(t.TempDir(), githubOptions{})
	if err != nil {
		t.Fatal(err)
	}
	inbox.snapshot.Router.Pending = []githubRouterEvent{{ID: "bad"}, {ID: "good"}}
	err = inbox.deliverRouterEvents(context.Background(), endpoint, inbox.snapshot.Router.Pending)
	if err == nil || !strings.Contains(err.Error(), "bad：Router Webhook 返回 422") {
		t.Fatalf("missing rejection diagnostic: %v", err)
	}
	if attempts.Load() != 2 || len(inbox.snapshot.Router.Pending) != 0 {
		t.Fatalf("rejected event blocked the queue: %d attempts, pending %v", attempts.Load(), inbox.snapshot.Router.Pending)
	}
}

func TestGitHubRouterSync(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	var reviewID atomic.Int64
	reviewID.Store(40)
	var notificationRevision atomic.Int64
	var issueRequests atomic.Int32
	var secondRepoRequests atomic.Int32
	var timelineRequests atomic.Int32
	var badRepoStatus atomic.Int32
	badRepoStatus.Store(http.StatusNotFound)
	github := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/user":
			fmt.Fprint(w, `{"login":"owner"}`)
		case "/notifications":
			fmt.Fprintf(w, `[
				{"reason":"review_requested","subject":{"title":"Old title","type":"PullRequest","url":"https://api.github.com/repos/Owner/Repo/pulls/2"},"repository":{"full_name":"Owner/Repo"},"updated_at":%q},
				{"reason":"subscribed","subject":{"title":"Own issue","type":"Issue","url":"https://api.github.com/repos/Owner/Repo/issues/3"},"repository":{"full_name":"Owner/Repo"},"updated_at":%q},
				{"reason":"review_requested","subject":{"title":"Another reviewer","type":"PullRequest","url":"https://api.github.com/repos/Owner/Repo/pulls/7"},"repository":{"full_name":"Owner/Repo"},"updated_at":%q}
			]`, now.Add(time.Duration(notificationRevision.Load())*time.Second).Format(time.RFC3339), now.Format(time.RFC3339), now.Format(time.RFC3339))
		case "/repos/Owner/Repo/pulls/2":
			fmt.Fprint(w, `{"title":"Current title","state":"open","user":{"login":"pr-author"},"html_url":"https://github.com/Owner/Repo/pull/2","requested_reviewers":[{"login":"owner"}]}`)
		case "/repos/Owner/Repo/pulls/7":
			fmt.Fprint(w, `{"state":"open","user":{"login":"other"},"requested_reviewers":[{"login":"someone-else"}]}`)
		case "/repos/Owner/Repo/issues/3":
			fmt.Fprint(w, `{"user":{"login":"owner"}}`)
		case "/repos/Owner/Repo/issues/2/timeline":
			timelineRequests.Add(1)
			fmt.Fprintf(w, `[
				{"id":%d,"event":"review_requested","actor":{"login":"requester"},"requested_reviewer":{"login":"owner"},"created_at":%q},
				{"id":99,"event":"review_requested","requested_reviewer":{"login":"someone-else"},"created_at":%q}
			]`, reviewID.Load(), now.Format(time.RFC3339), now.Format(time.RFC3339))
		case "/search/issues":
			fmt.Fprint(w, `{"items":[]}`)
		case "/repos/Owner/Second/issues":
			secondRepoRequests.Add(1)
			fmt.Fprint(w, `[]`)
		case "/repos/Owner/Bad/issues":
			w.WriteHeader(int(badRepoStatus.Load()))
			fmt.Fprint(w, `{"message":"repository unavailable"}`)
		case "/repos/owner/repo/issues":
			issueRequests.Add(1)
			if r.URL.Query().Get("state") != "all" || r.URL.Query().Get("sort") != "created" {
				t.Errorf("issue query = %s", r.URL.RawQuery)
			}
			if r.URL.Query().Get("page") == "2" {
				fmt.Fprintf(w, `[{"number":5,"title":"Already closed","state":"closed","user":{"login":"someone"},"created_at":%q},
					{"number":1,"title":"Historical issue","user":{"login":"owner"},"created_at":%q}]`, now.Format(time.RFC3339), now.Add(-2*time.Hour).Format(time.RFC3339))
				return
			}
			w.Header().Set("Link", fmt.Sprintf(`<http://%s%s?state=all&sort=created&page=2>; rel="next"`, r.Host, r.URL.Path))
			fmt.Fprintf(w, `[{"number":3,"title":"Own issue","user":{"login":"owner"},"created_at":%q},
				{"number":4,"title":"A PR in the issues API","pull_request":{},"created_at":%q}]`, now.Format(time.RFC3339), now.Format(time.RFC3339))
		default:
			t.Errorf("unexpected GitHub request: %s", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer github.Close()

	attempts := make(chan githubRouterEvent, 16)
	var outage atomic.Bool
	outage.Store(true)
	webhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/hooks/github" || r.URL.Query().Get("key") != "test-hook-key" || r.Header.Get("X-GitHub-Event") != "" {
			t.Error("unexpected webhook request")
		}
		var event githubRouterEvent
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			t.Errorf("decode webhook: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		attempts <- event
		if outage.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, `{"ok":true,"duplicate":true}`)
	}))
	defer webhook.Close()

	dir := t.TempDir()
	opts := githubSettings(map[string]any{
		"repos": "Owner/Bad, owner/repo, Owner/Repo, Owner/Second, owner/*", "new_issues": true,
		"router_webhook": webhook.URL + "/hooks/github?key=test-hook-key",
	})
	open := func() *githubInbox {
		g, err := newGitHubInbox(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		g.client = func(context.Context) (*githubClient, error) {
			return &githubClient{base: github.URL, http: github.Client(), source: "test"}, nil
		}
		return g
	}
	ctx := context.Background()
	g := open()
	g.started = now.Add(-time.Hour)
	if err := g.sync(ctx); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("first sync error = %v", err)
	}
	if len(attempts) != 1 {
		t.Fatalf("expected one failed delivery, got %d", len(attempts))
	}
	failed := <-attempts
	if got := g.view(); len(got.Items) != 5 || got.Count != 4 || !strings.Contains(got.Error, "Owner/Bad") {
		t.Fatalf("inbox must retain one row per issue and filter out PR #4: %+v", got)
	}
	data, err := os.ReadFile(g.path)
	if err != nil || strings.Contains(string(data), "test-hook-key") {
		t.Fatalf("snapshot missing or contains webhook secret: %v", err)
	}
	encoded, err := json.Marshal(g.view())
	if err != nil || strings.Contains(string(encoded), "test-hook-key") {
		t.Fatalf("inbox response contains webhook secret or failed to encode: %v", err)
	}

	outage.Store(false)
	badRepoStatus.Store(http.StatusForbidden)
	g = open()
	if err := g.sync(ctx); err != nil {
		t.Fatal(err)
	}
	result, rpcErr := g.handle(ctx, frame{Method: "connector.status"})
	status := result.(map[string]any)
	if rpcErr != nil || !strings.Contains(status["error"].(string), "Owner/Bad 的新 Issue：GitHub 返回 403") || timelineRequests.Load() != 1 {
		t.Fatalf("expected repository warning and no repeat timeline read: %v %v, %d", status, rpcErr, timelineRequests.Load())
	}
	if issueRequests.Load() != 4 || secondRepoRequests.Load() != 2 || len(attempts) != 3 {
		t.Fatalf("expected two pages on first repo, one page on second and three event deliveries, got %d/%d requests and %d events", issueRequests.Load(), secondRepoRequests.Load(), len(attempts))
	}
	afterRestart := <-attempts
	if failed != afterRestart {
		t.Fatalf("retry identity changed: %+v / %+v", failed, afterRestart)
	}
	events := map[string]githubRouterEvent{afterRestart.ID: afterRestart}
	for len(attempts) > 0 {
		event := <-attempts
		events[event.ID] = event
	}
	for id, fields := range map[string][]string{
		"github-extension:owner/repo/pulls/2:review:40":  {"Current title", "@pr-author", "https://github.com/Owner/Repo/pull/2", "Owner/Repo#2"},
		"github-extension:owner/repo/issues/3:new_issue": {"Own issue", "@owner", "https://github.com/owner/repo/issues/3", "Owner/Repo#3"},
		"github-extension:owner/repo/issues/5:new_issue": {"Already closed", "@someone", "https://github.com/owner/repo/issues/5", "owner/repo#5"},
	} {
		event := events[id]
		from := strings.TrimPrefix(fields[1], "@")
		if strings.Contains(id, ":review:") {
			from = "requester"
		}
		if !strings.EqualFold(event.Thread, "github:"+fields[3]) || event.From != from {
			t.Errorf("routing for %s: %+v", id, event)
		}
		for _, field := range fields {
			if !strings.Contains(strings.ToLower(event.Text), strings.ToLower(field)) {
				t.Errorf("%s missing %q: %s", id, field, event.Text)
			}
		}
	}

	notificationRevision.Add(1)
	if err := g.sync(ctx); err != nil || len(attempts) != 0 {
		t.Fatalf("same review request or issue replayed: %v, %d events", err, len(attempts))
	}
	reviewID.Store(41)
	notificationRevision.Add(1)
	badRepoStatus.Store(http.StatusGone)
	if err := g.sync(ctx); err != nil || len(attempts) != 1 {
		t.Fatalf("second request missing: %v, %d events", err, len(attempts))
	}
	if event := <-attempts; !strings.HasSuffix(event.ID, ":review:41") {
		t.Fatalf("second review event: %+v", event)
	}
}
