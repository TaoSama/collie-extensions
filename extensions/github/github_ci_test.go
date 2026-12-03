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

func githubCITestReply(t *testing.T, w http.ResponseWriter, payload string) {
	t.Helper()
	if _, err := fmt.Fprint(w, payload); err != nil {
		t.Errorf("write fixture: %v", err)
	}
}
