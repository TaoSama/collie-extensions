package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestGitHubRepoFiltersPreserveDisplayAndMatching(t *testing.T) {
	const display = " Org/Exact, OTHER/*\tother/*\n third/repo\r "
	opts := githubSettings(map[string]any{"repos": display})
	if opts.Repos != display {
		t.Fatalf("display = %q, want %q", opts.Repos, display)
	}
	for repo, want := range map[string]bool{
		"ORG/exact": true, "org/another": false,
		"Other/Anything": true, "other-team/repo": false,
		"third/REPO": true, "unlisted/repo": false,
	} {
		if got := opts.includes(repo); got != want {
			t.Errorf("includes(%q) = %t, want %t", repo, got, want)
		}
	}
	for _, config := range []map[string]any{nil, {"repos": ""}, {"repos": " ,\t\n "}} {
		if !githubSettings(config).includes("unlisted/repo") {
			t.Errorf("empty filter excluded a repository: %v", config)
		}
	}
	if githubSettings(map[string]any{"repos": "org/re*"}).includes("org/repo") {
		t.Fatal("partial repository wildcard matched")
	}
}

func TestGitHubInboxSyncAndLocalDone(t *testing.T) {
	ctx := t.Context()
	var broken, subjectFailures, subjectGone, revised, commentUncertain atomic.Bool
	var limitedUntil atomic.Int64
	var reads atomic.Int32
	var comments atomic.Int32
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		if r.Header.Get("Authorization") != "Bearer test" {
			t.Errorf("API request missing credential: %s", r.URL.Path)
		}
		var payload string
		switch r.URL.Path {
		case "/user":
			payload = `{"login":"owner"}`
		case "/notifications":
			if broken.Load() {
				w.WriteHeader(502)
				return
			}
			if r.URL.Query().Get("all") != "true" {
				t.Error("expected both read and unread notifications")
			}
			payload = `[
				{"reason":"review_requested","unread":true,"updated_at":"2026-11-29T12:00:00Z","subject":{"title":"Review me","type":"PullRequest","url":"https://api.github.com/repos/o/repo/pulls/1"},"repository":{"full_name":"o/repo"}},
				{"reason":"assign","subject":{"title":"Outside repo","type":"Issue","url":"https://api.github.com/repos/skip/repo/issues/9"},"repository":{"full_name":"skip/repo"}},
				{"reason":"ci_activity","subject":{"title":"Workflow","type":"CheckSuite","url":"https://api.github.com/repos/o/repo/actions/runs/9"},"repository":{"full_name":"o/repo"}},
				{"reason":"team_mention","subject":{"title":"Team","type":"Issue","url":"https://api.github.com/repos/o/repo/issues/4"},"repository":{"full_name":"o/repo"}}]`
			if subjectFailures.Load() {
				payload = strings.Replace(payload, `"title":"Team"`, `"title":"Team updated"`, 1)
			}
		case "/repos/o/repo/pulls/1":
			if subjectGone.Load() {
				w.WriteHeader(http.StatusGone)
				return
			}
			if reset := limitedUntil.Load(); reset > 0 {
				w.Header().Set("X-RateLimit-Remaining", "0")
				w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(reset, 10))
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if subjectFailures.Load() {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			payload = `{"state":"open","body":"Review the **new** pagination.\nSee the tests.","user":{"login":"alice"},"head":{"ref":"feature","sha":"review"},"base":{"ref":"main"},"requested_reviewers":[{"login":"owner"}],"additions":5,"changed_files":1}`
			if revised.Load() {
				payload = strings.Replace(payload, `"sha":"review"`, `"sha":"review2"`, 1)
			}
		case "/repos/o/repo/pulls/2":
			payload = `{"title":"Own failure","state":"open","user":{"login":"owner"},"head":{"ref":"feature","sha":"own"},"html_url":"https://github.com/o/repo/pull/2"}`
		case "/repos/o/repo/pulls/3":
			payload = `{"state":"open","user":{"login":"other"},"head":{"ref":"feature","sha":"other"}}`
		case "/repos/o/repo/pulls/5":
			payload = `{"state":"open","user":{"login":"owner"},"head":{"ref":"train/123","sha":"train"}}`
		case "/repos/o/repo/issues/4":
			payload = `{"state":"open","user":{"login":"bob"}}`
		case "/search/issues":
			if r.URL.Query().Get("q") != "is:pr is:open author:owner" {
				t.Errorf("wrong CI author query: %s", r.URL.RawQuery)
			}
			payload = `{"items":[{"number":2,"repository_url":"https://api.github.com/repos/o/repo"},{"number":3,"repository_url":"https://api.github.com/repos/o/repo"},{"number":5,"repository_url":"https://api.github.com/repos/o/repo"}]}`
		case "/repos/o/repo/commits/own/status", "/repos/o/repo/commits/review/status":
			payload = `{"statuses":[]}`
		case "/repos/o/repo/commits/own/check-runs":
			if subjectFailures.Load() {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			payload = `{"check_runs":[{"id":17,"status":"completed","conclusion":"failure","name":"test","completed_at":"2026-11-29T13:00:00Z"}]}`
		case "/repos/o/repo/commits/review/check-runs":
			payload = `{"check_runs":[{"id":18,"status":"completed","conclusion":"failure","name":"unit","details_url":"https://github.com/o/repo/actions/runs/1/job/123","output":{"summary":"summary"}}]}`
		case "/repos/o/repo/actions/jobs/123/logs":
			payload = strings.Repeat("test output\n", 500) + "final error marker"
		case "/repos/o/repo/issues/1/timeline":
			payload = `[{"event":"review_requested","actor":{"login":"alice"},"requested_reviewer":{"login":"owner"}},{"event":"reviewed","state":"approved","user":{"login":"bob"}}]`
		case "/repos/o/repo/issues/1/comments":
			if r.Method != http.MethodPost {
				t.Errorf("wrong comment method: %s", r.Method)
			}
			var input map[string]string
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil || input["body"] != "LGTM" {
				t.Errorf("unexpected comment: %v %v", input, err)
			}
			comments.Add(1)
			if commentUncertain.Load() {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			w.WriteHeader(http.StatusCreated)
			return
		default:
			t.Errorf("unexpected GitHub write or read: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
			return
		}
		if _, err := w.Write([]byte(payload)); err != nil {
			t.Errorf("write fixture: %v", err)
		}
	}))
	defer mock.Close()

	dir := t.TempDir()
	options := githubSettings(map[string]any{"repos": "o/*"})
	open := func() *githubInbox {
		t.Helper()
		inbox, err := newGitHubInbox(dir, options)
		if err != nil {
			t.Fatal(err)
		}
		inbox.client = func(context.Context) (*githubClient, error) {
			return &githubClient{base: mock.URL, token: "test", source: "gh", http: mock.Client()}, nil
		}
		return inbox
	}
	inbox := open()
	if err := inbox.sync(ctx); err != nil {
		t.Fatal(err)
	}
	initial := inbox.view()
	if initial.Count != 2 || len(initial.Items) != 3 {
		t.Fatalf("unexpected inbox: %+v", initial)
	}
	ci := initial.Items[0]
	if ci.Kind != "ci" || ci.Number != 2 || ci.Actor != "GitHub Actions" {
		t.Fatalf("expected only the owner's failed PR: %+v", ci)
	}
	review := initial.Items[slices.IndexFunc(initial.Items, func(it githubItemView) bool { return it.Kind == "review" })]
	params, err := json.Marshal(map[string]any{"id": review.ID, "login": initial.Login, "text": "LGTM", "version": review.Version, "done": true})
	if err != nil {
		t.Fatal(err)
	}
	out, rpcErr := inbox.handle(ctx, frame{Method: "connector.inbox.items.detail", Params: params})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	detail := out.(githubDetail)
	if detail.Body != "Review the **new** pagination.\nSee the tests." {
		t.Fatalf("detail did not include the PR body: %+v", detail)
	}
	if detail.Why != "alice 请你 review 这个 PR" || len(detail.Reviewers) != 2 || len(detail.Checks) != 1 ||
		!strings.HasSuffix(detail.Checks[0].Log, "final error marker") || len(detail.Checks[0].Log) > githubLogTailSize {
		t.Fatalf("unexpected detail: %+v", detail)
	}

	if _, rpcErr := inbox.handle(ctx, frame{Method: "connector.inbox.items.mark", Params: params}); rpcErr != nil {
		t.Fatal(rpcErr)
	}
	inbox = open()
	if view := inbox.view(); view.Count != 1 || !slices.ContainsFunc(view.Items, func(it githubItemView) bool {
		return it.ID == review.ID && it.DoneAt != nil
	}) {
		t.Fatalf("local done did not survive restart: %+v", view)
	}
	if err := inbox.mark(review.ID, initial.Login, review.Version, false); err != nil || inbox.view().Count != 2 {
		t.Fatalf("undo failed: %v", err)
	}
	if comments.Load() != 0 {
		t.Fatal("local mark or undo made a GitHub write")
	}
	if _, rpcErr := inbox.handle(ctx, frame{Method: "connector.inbox.items.comment", Params: params}); rpcErr != nil || comments.Load() != 1 {
		t.Fatalf("explicit comment failed: %v, writes=%d", rpcErr, comments.Load())
	}

	commentUncertain.Store(true)
	if _, rpcErr := inbox.handle(ctx, frame{Method: "connector.inbox.items.comment", Params: params}); rpcErr == nil || rpcErr.Code != "uncertain" || comments.Load() != 2 {
		t.Fatalf("ambiguous comment was not reported after a single write: %v, writes=%d", rpcErr, comments.Load())
	}
	if err := inbox.mark(review.ID, initial.Login, review.Version, true); err != nil {
		t.Fatal(err)
	}
	revised.Store(true)
	if err := inbox.sync(ctx); err != nil {
		t.Fatal(err)
	}
	view := inbox.view()
	if view.Count != 2 || !slices.ContainsFunc(view.Items, func(it githubItemView) bool {
		return it.ID == review.ID && it.Version != review.Version && it.DoneAt == nil
	}) {
		t.Fatalf("new SHA did not restore the handled item: %+v", view)
	}
	if err := inbox.mark(review.ID, initial.Login, review.Version, true); err == nil {
		t.Fatal("stale action handled the new version")
	}
	current := view.Items[slices.IndexFunc(view.Items, func(it githubItemView) bool { return it.ID == review.ID })]
	if err := inbox.mark(review.ID, initial.Login, current.Version, true); err != nil {
		t.Fatal(err)
	}
	if err := inbox.mark(review.ID, initial.Login, review.Version, false); err != nil || inbox.view().Count != 1 {
		t.Fatalf("undo of the old version affected the new version: %v", err)
	}
	inbox.mu.Lock()
	inbox.snapshot.Done[review.ID] = githubDone{Item: current.githubItem, At: time.Now().Add(-githubRetention - time.Hour)}
	inbox.mu.Unlock()
	if count := inbox.view().Count; count != 2 {
		t.Fatalf("expired handled state hid an active item, count=%d", count)
	}

	revised.Store(false)
	subjectFailures.Store(true)
	if err := inbox.sync(ctx); err != nil {
		t.Fatal(err)
	}
	v := inbox.view()
	if len(v.Items) != 3 || v.Count != 2 ||
		!slices.ContainsFunc(v.Items, func(it githubItemView) bool {
			return it.ID == current.ID && it.Version == current.Version && it.Why == current.Why
		}) ||
		!slices.ContainsFunc(v.Items, func(it githubItemView) bool { return it.ID == ci.ID && it.Version == ci.Version && it.Why == ci.Why }) ||
		!slices.ContainsFunc(v.Items, func(it githubItemView) bool { return it.Title == "Team updated" }) {
		t.Fatalf("partial sync did not retain failed items and update healthy items: %+v", v)
	}
	subjectGone.Store(true)
	if err := inbox.sync(ctx); err != nil {
		t.Fatal(err)
	}
	if v := inbox.view(); len(v.Items) != 2 || slices.ContainsFunc(v.Items, func(it githubItemView) bool { return it.ID == review.ID }) {
		t.Fatalf("removed item was retained: %+v", v)
	}
	subjectGone.Store(false)
	subjectFailures.Store(false)
	if err := inbox.sync(ctx); err != nil {
		t.Fatal(err)
	}
	initial = inbox.view()
	reset := time.Now().Add(2 * time.Minute).Unix()
	limitedUntil.Store(reset)
	var limited *githubRateLimitError
	if err := inbox.sync(ctx); !errors.As(err, &limited) || limited.until.Unix() != reset {
		t.Fatalf("expected global rate-limit error until %d, got %v", reset, err)
	}
	before := reads.Load()
	if err := inbox.sync(ctx); !errors.As(err, &limited) || reads.Load() != before {
		t.Fatalf("manual refresh did not honor cooldown: %v", err)
	}
	inbox = open() // Allows testing a separate failed snapshot without waiting for the cooldown.

	broken.Store(true)
	if err := inbox.sync(ctx); err == nil {
		t.Fatal("expected sync failure")
	}
	if v := inbox.view(); len(v.Items) != 3 || v.Error != "GitHub 返回 502" || !v.At.Equal(*initial.At) {
		t.Fatalf("failed refresh discarded last good state: %+v", v)
	}
}

func TestGitHubInboxSharesSuccessfulPRDetailsWithinSync(t *testing.T) {
	var round, reads atomic.Int32
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload string
		switch r.URL.Path {
		case "/notifications":
			payload = `[{"reason":"subscribed","unread":true,"updated_at":"2026-11-29T12:00:00Z","subject":{"title":"Own PR","type":"PullRequest","url":"https://api.github.com/repos/o/repo/pulls/2"},"repository":{"full_name":"o/repo"}}]`
		case "/search/issues":
			payload = `{"items":[{"number":2,"repository_url":"https://api.github.com/repos/o/repo"}]}`
		case "/repos/o/repo/pulls/2":
			if reads.Add(1) == 1 && round.Load() == 3 {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			head := strconv.Itoa(int(round.Load()))
			payload = `{"title":"Own PR","state":"open","user":{"login":"owner"},"head":{"ref":"feature","sha":"` + head + `"}}`
		case "/repos/o/repo/commits/" + strconv.Itoa(int(round.Load())) + "/check-runs":
			payload = `{"check_runs":[{"id":17,"status":"completed","conclusion":"failure","name":"test"}]}`
		case "/repos/o/repo/commits/" + strconv.Itoa(int(round.Load())) + "/status":
			payload = `{"statuses":[]}`
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if _, err := w.Write([]byte(payload)); err != nil {
			t.Errorf("write fixture: %v", err)
		}
	}))
	defer mock.Close()

	client := &githubClient{base: mock.URL, token: "test", http: mock.Client()}
	opts := githubSettings(nil)
	var previous []githubItem
	for i, wantReads := range []int32{1, 1, 2} {
		round.Store(int32(i + 1))
		reads.Store(0)
		items, err := githubReadItems(t.Context(), client, "owner", opts, previous, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if len(items) != 1 || items[0].Kind != "ci" || !items[0].NeedsMe ||
			!strings.HasPrefix(items[0].Version, strconv.Itoa(i+1)+":") {
			t.Fatalf("sync %d: unexpected CI item: %+v", i+1, items)
		}
		if got := reads.Load(); got != wantReads {
			t.Errorf("sync %d: PR detail GETs = %d, want %d", i+1, got, wantReads)
		}
		previous = items
	}
}

func TestGitHubRateLimitHeaders(t *testing.T) {
	now := time.Unix(10000, 0)
	for _, tc := range []struct {
		name, retry, reset, remaining string
		status                        int
		secondary                     bool
		wait                          time.Duration
	}{
		{name: "ordinary 403", status: 403},
		{name: "secondary 403 without headers", status: 403, secondary: true, wait: time.Minute},
		{name: "429 with both limits", retry: "45", reset: "10120", remaining: "0", status: 429, wait: 2 * time.Minute},
		{name: "429 with remaining quota", retry: "45", reset: "10120", remaining: "40", status: 429, wait: 45 * time.Second},
		{name: "primary 403", reset: "10120", remaining: "0", status: 403, wait: 2 * time.Minute},
		{name: "retry-after seconds", retry: "45", status: 429, wait: 45 * time.Second},
		{name: "retry-after date", retry: now.Add(15 * time.Second).UTC().Format(http.TimeFormat), status: 403, wait: 15 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limit := &githubRateLimit{}
			headers := http.Header{}
			headers.Set("Retry-After", tc.retry)
			headers.Set("X-RateLimit-Reset", tc.reset)
			headers.Set("X-RateLimit-Remaining", tc.remaining)
			err := limit.responseError(tc.status, headers, tc.secondary, now)
			if tc.wait == 0 {
				if !errors.Is(err, githubHTTPError(tc.status)) || limit.blocked(now) != nil {
					t.Fatalf("ordinary error enabled cooldown: %v", err)
				}
				return
			}
			var limited *githubRateLimitError
			if !errors.As(err, &limited) || !limited.until.Equal(now.Add(tc.wait)) ||
				limit.blocked(now.Add(tc.wait-time.Second)) == nil || limit.blocked(now.Add(tc.wait)) != nil {
				t.Fatalf("wrong cooldown: %v", err)
			}
		})
	}
}

func TestGitHubInboxMarkSkipsEqualDone(t *testing.T) {
	dir := t.TempDir()
	inbox, err := newGitHubInbox(dir, githubSettings(nil))
	if err != nil {
		t.Fatal(err)
	}
	item := githubItem{ID: "o/repo/issues/1", Version: "v1"}
	if err := inbox.saveSync(githubSnapshot{Login: "owner", Items: []githubItem{item}}); err != nil {
		t.Fatal(err)
	}
	mark := func(done bool) {
		t.Helper()
		if err := inbox.mark(item.ID, "owner", item.Version, done); err != nil {
			t.Fatal(err)
		}
	}
	diskMark := func() (githubDone, bool) {
		t.Helper()
		reopened, err := newGitHubInbox(dir, githubSettings(nil))
		if err != nil {
			t.Fatal(err)
		}
		prior, ok := reopened.snapshot.Done[item.ID]
		return prior, ok
	}
	assertNoWrite := func(done bool) {
		t.Helper()
		stamp := time.Unix(10000, 0)
		if err := os.Chtimes(inbox.path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
		mark(done)
		info, err := os.Stat(inbox.path)
		if err != nil {
			t.Fatal(err)
		}
		if !info.ModTime().Equal(stamp) {
			t.Errorf("repeated done=%t rewrote the snapshot", done)
		}
	}

	assertNoWrite(false)
	mark(true)
	initial, ok := diskMark()
	if !ok || initial.Item.Version != item.Version {
		t.Fatalf("Done change was not persisted: %+v", initial)
	}
	assertNoWrite(true)
	expired := githubDone{Item: item, At: initial.At.Add(-githubRetention - time.Hour)}
	inbox.snapshot.Done[item.ID] = expired
	if err := inbox.save(inbox.snapshot); err != nil {
		t.Fatal(err)
	}
	mark(true)
	if renewed, ok := diskMark(); !ok || !renewed.At.After(expired.At) {
		t.Fatalf("expired Done was not renewed: %+v", renewed)
	}
	item.Version = "v2"
	inbox.snapshot.Items[0] = item
	mark(true)
	if updated, ok := diskMark(); !ok || updated.Item.Version != item.Version {
		t.Fatalf("new version was not persisted: %+v", updated)
	}
	mark(false)
	if _, ok := diskMark(); ok {
		t.Fatal("Done removal was not persisted")
	}
	assertNoWrite(false)
}
