package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGitHubCIChecksShareHeadsWithinBoundedBatches(t *testing.T) {
	var mu sync.Mutex
	requests := make(map[string]int)
	var active, peak atomic.Int32
	full := make(chan struct{})
	release := make(chan struct{})
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		switch {
		case path == "/notifications":
			githubCITestReply(t, w, `[]`)
		case path == "/search/issues":
			if r.URL.Query().Get("page") == "2" {
				githubCITestReply(t, w, `{"items":[{"number":6,"repository_url":"https://api.github.com/repos/O/Repo"},{"number":1,"repository_url":"https://api.github.com/repos/o/other"}]}`)
				return
			}
			w.Header().Set("Link", "<http://"+r.Host+"/search/issues?page=2>; rel=\"next\"")
			githubCITestReply(t, w, `{"items":[{"number":1,"repository_url":"https://api.github.com/repos/o/repo"},{"number":2,"repository_url":"https://api.github.com/repos/o/repo"},{"number":3,"repository_url":"https://api.github.com/repos/o/repo"},{"number":4,"repository_url":"https://api.github.com/repos/o/repo"},{"number":5,"repository_url":"https://api.github.com/repos/o/repo"}]}`)
		case strings.Contains(path, "/pulls/"):
			_, sha, _ := strings.Cut(path, "/pulls/")
			if sha == "6" {
				sha = "1"
			}
			githubCITestReply(t, w, fmt.Sprintf(`{"state":"open","user":{"login":"owner"},"head":{"sha":%q}}`, sha))
		case strings.Contains(path, "/commits/"):
			mu.Lock()
			requests[path]++
			mu.Unlock()
			if strings.HasSuffix(path, "/check-runs") {
				current := active.Add(1)
				defer active.Add(-1)
				for max := peak.Load(); current > max; max = peak.Load() {
					if peak.CompareAndSwap(max, current) {
						if current == githubCIConcurrency {
							close(full)
						}
						break
					}
				}
				<-release
				githubCITestReply(t, w, `{"check_runs":[{"id":1,"status":"completed","conclusion":"failure","name":"test"}]}`)
			} else {
				githubCITestReply(t, w, `{"statuses":[]}`)
			}
		default:
			t.Errorf("unexpected request: %s", path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mock.Close()

	client := &githubClient{base: mock.URL, http: mock.Client()}
	type result struct {
		items []githubItem
		err   error
	}
	synced := make(chan result, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	go func() {
		items, err := githubReadItems(ctx, client, "owner", githubSettings(nil), nil, time.Now())
		synced <- result{items, err}
	}()
	select {
	case <-full:
		close(release)
	case <-ctx.Done():
		close(release)
		t.Fatal("CI checks did not fill the batch concurrently")
	}
	got := <-synced
	if got.err != nil || len(got.items) != 7 {
		t.Fatalf("sync returned %d items, err=%v", len(got.items), got.err)
	}
	for _, it := range got.items {
		if it.Kind != "ci" || !strings.HasSuffix(it.Version, ":test@1") {
			t.Errorf("unexpected CI item: %+v", it)
		}
	}
	if got := peak.Load(); got != githubCIConcurrency {
		t.Errorf("peak parallel checks = %d, want %d", got, githubCIConcurrency)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(requests) != 12 {
		t.Errorf("expected two requests for each of six repository/head pairs, got %v", requests)
	}
	for path, count := range requests {
		if count != 1 || strings.Contains(path, "/O/Repo/") {
			t.Errorf("unexpected check requests for %s: %d", path, count)
		}
	}
}

func TestGitHubCIRateLimitKeepsLastSnapshot(t *testing.T) {
	var limited atomic.Bool
	var laterReads atomic.Int32
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		switch {
		case path == "/user":
			githubCITestReply(t, w, `{"login":"owner"}`)
		case path == "/notifications":
			githubCITestReply(t, w, `[]`)
		case path == "/search/issues":
			githubCITestReply(t, w, `{"items":[{"number":1,"repository_url":"https://api.github.com/repos/o/repo"},{"number":2,"repository_url":"https://api.github.com/repos/o/repo"},{"number":3,"repository_url":"https://api.github.com/repos/o/repo"},{"number":4,"repository_url":"https://api.github.com/repos/o/repo"},{"number":5,"repository_url":"https://api.github.com/repos/o/repo"}]}`)
		case strings.Contains(path, "/pulls/"):
			_, sha, _ := strings.Cut(path, "/pulls/")
			if sha == "5" {
				laterReads.Add(1)
			}
			githubCITestReply(t, w, fmt.Sprintf(`{"state":"open","user":{"login":"owner"},"head":{"sha":%q}}`, sha))
		case path == "/repos/o/repo/commits/1/check-runs" && limited.Load():
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(http.StatusTooManyRequests)
		case strings.HasSuffix(path, "/check-runs"):
			githubCITestReply(t, w, `{"check_runs":[{"id":1,"status":"completed","conclusion":"failure","name":"test"}]}`)
		case strings.HasSuffix(path, "/status"):
			githubCITestReply(t, w, `{"statuses":[]}`)
		default:
			t.Errorf("unexpected request: %s", path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mock.Close()

	dir := t.TempDir()
	opts := githubSettings(nil)
	inbox, err := newGitHubInbox(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	inbox.client = func(context.Context) (*githubClient, error) {
		return &githubClient{base: mock.URL, http: mock.Client()}, nil
	}
	if err := inbox.sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := inbox.view()
	limited.Store(true)
	var limit *githubRateLimitError
	if err := inbox.sync(t.Context()); !errors.As(err, &limit) {
		t.Fatalf("expected rate limit, got %v", err)
	}
	if got := laterReads.Load(); got != 1 {
		t.Errorf("rate-limited sync read a later batch: %d requests", got)
	}
	reopened, err := newGitHubInbox(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, after := range []githubInboxView{inbox.view(), reopened.view()} {
		if after.At == nil || !after.At.Equal(*before.At) || after.Count != 5 || len(after.Items) != 5 {
			t.Errorf("rate-limited sync lost the previous inbox: %+v", after)
		}
	}
}

func TestGitHubCILogsOnlyInDetail(t *testing.T) {
	var logRequests atomic.Int32
	secondJobStarted := make(chan struct{})
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/notifications", "/repos/o/repo/issues/1/timeline":
			githubCITestReply(t, w, `[]`)
		case "/search/issues":
			githubCITestReply(t, w, `{"items":[{"number":1,"repository_url":"https://api.github.com/repos/o/repo"}]}`)
		case "/repos/o/repo/pulls/1":
			githubCITestReply(t, w, `{"state":"open","user":{"login":"owner"},"head":{"sha":"head"}}`)
		case "/repos/o/repo/commits/head/check-runs":
			githubCITestReply(t, w, `{"check_runs":[
				{"id":1,"name":"job","status":"completed","conclusion":"failure","details_url":"https://github.com/o/repo/actions/runs/1/job/123","output":{"summary":"job summary"}},
				{"id":2,"name":"check","status":"completed","conclusion":"failure","output":{"summary":"check summary","text":"check output"}},
				{"id":3,"name":"passed","status":"completed","conclusion":"success","details_url":"https://github.com/o/repo/actions/runs/1/job/124","output":{"summary":"passed summary"}},
				{"id":5,"name":"second job","status":"completed","conclusion":"failure","details_url":"https://github.com/o/repo/actions/runs/1/job/125"}
			]}`)
		case "/repos/o/repo/commits/head/status":
			githubCITestReply(t, w, `{"statuses":[{"id":4,"context":"status","state":"failure","description":"status description"}]}`)
		case "/repos/o/repo/actions/jobs/123/logs":
			logRequests.Add(1)
			select {
			case <-secondJobStarted:
				githubCITestReply(t, w, "job log")
			case <-r.Context().Done():
				t.Error("first job timed out waiting for the second to start")
			}
		case "/repos/o/repo/actions/jobs/125/logs":
			logRequests.Add(1)
			close(secondJobStarted)
			w.WriteHeader(http.StatusNotFound)
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mock.Close()

	ctx := t.Context()
	client := &githubClient{base: mock.URL, http: mock.Client()}
	checks, err := githubChecks(ctx, client, "o/repo", "head", false)
	if err != nil || len(checks) != 5 {
		t.Fatalf("summary checks = %+v, err = %v", checks, err)
	}
	for _, check := range checks {
		if check.Log != "" {
			t.Errorf("summary assembled a log for %q: %q", check.Name, check.Log)
		}
	}
	items, err := githubReadItems(ctx, client, "owner", githubSettings(nil), nil, time.Now())
	if err != nil || len(items) != 1 || items[0].Version != "head:check@2,job@1,second job@5,status@4" {
		t.Fatalf("summary items = %+v, err = %v", items, err)
	}
	if got := logRequests.Load(); got != 0 {
		t.Errorf("summary downloaded %d job logs", got)
	}

	detail, err := githubReadDetail(ctx, client, items[0], "owner")
	wantLogs := []string{"job log", "check summary\ncheck output", "", "无法读取日志尾部，可在 GitHub 查看完整日志。", "status description"}
	if err != nil || len(detail.Checks) != len(wantLogs) {
		t.Fatalf("detail checks = %+v, err = %v", detail.Checks, err)
	}
	for i, want := range wantLogs {
		if check := detail.Checks[i]; check.Log != want {
			t.Errorf("detail log for %q = %q, want %q", check.Name, check.Log, want)
		}
	}
	if got := logRequests.Load(); got != 2 {
		t.Errorf("detail requested %d job logs, want 2", got)
	}
}

func githubCITestReply(t *testing.T, w http.ResponseWriter, payload string) {
	t.Helper()
	if _, err := fmt.Fprint(w, payload); err != nil {
		t.Errorf("write fixture: %v", err)
	}
}
