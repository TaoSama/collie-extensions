package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

const githubRetention = 30 * 24 * time.Hour

var (
	githubRepo = regexp.MustCompile(`^[A-Za-z0-9_.-]+/(?:[A-Za-z0-9_.-]+|\*)$`)
	githubRef  = regexp.MustCompile(`^/(pulls|issues|releases)/([1-9][0-9]*)$`)
)

type githubUser struct {
	Login string `json:"login"`
}

type githubSubject struct {
	Title, Name, State string
	HTMLURL            string `json:"html_url"`
	User               githubUser
	UpdatedAt          time.Time `json:"updated_at"`
	Merged             bool
	Number             int
	Head, Base         struct{ Ref, SHA string }
	Additions          int
	Deletions          int
	ChangedFiles       int `json:"changed_files"`
	Labels             []struct{ Name string }
	Assignees          []githubUser
	RequestedReviewers []githubUser            `json:"requested_reviewers"`
	RequestedTeams     []struct{ Slug string } `json:"requested_teams"`
}

type githubNotification struct {
	Reason     string
	Unread     bool
	UpdatedAt  time.Time `json:"updated_at"`
	Subject    struct{ Title, Type, URL string }
	Repository struct {
		FullName string `json:"full_name"`
	}
}

type githubItem struct {
	ID           string    `json:"id"`
	Repo         string    `json:"repo"`
	Number       int       `json:"number,omitempty"`
	Type         string    `json:"type"`
	Title        string    `json:"title"`
	Actor        string    `json:"actor"`
	URL          string    `json:"url"`
	Kind         string    `json:"kind"`
	Why          string    `json:"why"`
	At           time.Time `json:"at"`
	Version      string    `json:"version"`
	Unread       bool      `json:"unread,omitempty"`
	path         string
	Reason       string `json:"reason,omitempty"`
	NeedsMe      bool   `json:"needs_me,omitempty"`
	directReview bool
}

type githubOptions struct {
	Repos         string `json:"repos"`
	Review        bool   `json:"review"`
	Assign        bool   `json:"assign"`
	CI            bool   `json:"ci"`
	Mention       bool   `json:"mention"`
	Team          bool   `json:"team"`
	NewIssues     bool   `json:"new_issues"`
	routerWebhook string
}

func githubSettings(config map[string]any) githubOptions {
	opts := githubOptions{Review: true, Assign: true, CI: true, Mention: true}
	opts.Repos, _ = config["repos"].(string)
	opts.routerWebhook, _ = config["router_webhook"].(string)
	for key, dst := range map[string]*bool{"review": &opts.Review, "assign": &opts.Assign, "ci": &opts.CI, "mention": &opts.Mention, "team": &opts.Team, "new_issues": &opts.NewIssues} {
		if b, ok := config[key].(bool); ok {
			*dst = b
		}
	}
	return opts
}

func githubRepoPatterns(value string) []string {
	return strings.FieldsFunc(strings.ToLower(value), githubRepoSeparator)
}

func githubRepoSeparator(r rune) bool {
	return r == ',' || r == ' ' || r == '\n' || r == '\r' || r == '\t'
}

func (o githubOptions) includes(repo string) bool {
	patterns := githubRepoPatterns(o.Repos)
	if len(patterns) == 0 {
		return true
	}
	repo = strings.ToLower(repo)
	owner, _, _ := strings.Cut(repo, "/")
	for _, p := range patterns {
		if p == repo || p == owner+"/*" {
			return true
		}
	}
	return false
}

func (o githubOptions) needs(kind string) bool {
	switch kind {
	case "review":
		return o.Review
	case "assign":
		return o.Assign
	case "ci":
		return o.CI
	case "mention":
		return o.Mention
	case "team":
		return o.Team
	case "new_issue":
		return o.NewIssues
	}
	return false
}

func (it githubItem) apiPath() string {
	if it.path != "" {
		return it.path
	}
	return "/repos/" + it.ID
}

func (it githubItem) ref() string {
	if it.Number > 0 {
		return fmt.Sprintf("%s#%d", it.Repo, it.Number)
	}
	return it.Repo
}

func notificationItem(n githubNotification, opts githubOptions) (githubItem, bool) {
	repo := n.Repository.FullName
	if !githubRepo.MatchString(repo) || !opts.includes(repo) || n.Subject.Title == "" {
		return githubItem{}, false
	}
	base := "/repos/" + repo
	path := strings.TrimPrefix(n.Subject.URL, githubAPI+base)
	match := githubRef.FindStringSubmatch(path)
	if len(match) == 0 {
		// Workflow notifications do not identify the owning PR. CI items are
		// derived from PRs authored by the signed-in user below.
		return githubItem{}, false
	}
	number, err := strconv.Atoi(match[2])
	if err != nil {
		return githubItem{}, false
	}
	href := "https://github.com/" + repo + path
	kind, why := "comment", "你订阅的事项有新动态"
	switch n.Subject.Type {
	case "PullRequest":
		kind, why = "pr", "你订阅的 PR 有新动态"
		href = fmt.Sprintf("https://github.com/%s/pull/%d", repo, number)
	case "Release":
		kind, why = "release", "你关注的仓库发布了新版本"
		href = "https://github.com/" + repo + "/releases"
		number = 0
	}
	switch n.Reason {
	case "review_requested":
		kind, why = "review", "有人请你 review 这个 PR"
	case "assign":
		kind, why = "assign", "这个事项指派给了你"
	case "mention":
		kind, why = "mention", "有人在 GitHub 上 @ 了你"
	case "team_mention":
		kind, why = "team", "有人 @ 了你所在的团队"
	}
	return githubItem{
		ID: repo + path, Repo: repo, Number: number, Type: n.Subject.Type,
		Title: n.Subject.Title, URL: href, Kind: kind, Why: why, At: n.UpdatedAt,
		Version: n.UpdatedAt.Format(time.RFC3339Nano), Unread: n.Unread, path: base + path,
		Reason: n.Reason, NeedsMe: opts.needs(kind),
	}, true
}

func githubUnavailable(err error) bool {
	return errors.Is(err, githubHTTPError(http.StatusNotFound)) || errors.Is(err, githubHTTPError(http.StatusGone))
}

// Only global credential, rate-limit and cancellation failures abort a sync.
func githubSyncInterrupted(ctx context.Context, err error) bool {
	var limited *githubRateLimitError
	return ctx.Err() != nil || errors.As(err, &limited) || errors.Is(err, githubHTTPError(http.StatusUnauthorized))
}

func githubItemError(ctx context.Context, id string, err error, items, previous map[string]githubItem) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if githubSyncInterrupted(ctx, err) {
		return err
	}
	if githubUnavailable(err) {
		return nil
	}
	if prior, ok := previous[id]; ok {
		if _, present := items[id]; !present {
			items[id] = prior
			log.Printf("GitHub inbox: keep previous %s: %v", id, err)
			return nil
		}
	}
	log.Printf("GitHub inbox: skip %s: %v", id, err)
	return nil
}

func githubSubjectAt(ctx context.Context, g *githubClient, it githubItem) (githubSubject, error) {
	var subject githubSubject
	err := g.get(ctx, it.apiPath(), &subject)
	return subject, err
}

func githubApplySubject(it githubItem, subject githubSubject, login string) githubItem {
	it.Actor = subject.User.Login
	it.directReview = it.Kind == "review" && it.Type == "PullRequest" && subject.State == "open" && githubIncludesUser(subject.RequestedReviewers, login)
	if it.Kind == "review" && subject.Head.SHA != "" {
		it.Version += ":" + subject.Head.SHA
	}
	if it.Kind == "review" && subject.Title != "" {
		it.Title = subject.Title
	}
	if strings.HasPrefix(subject.HTMLURL, "https://github.com/") {
		it.URL = subject.HTMLURL
	}
	own := strings.EqualFold(login, subject.User.Login)
	switch {
	case it.Kind == "review" && !githubIncludesUser(subject.RequestedReviewers, login) && len(subject.RequestedTeams) == 0:
		it.NeedsMe = false
		it.Why = "这条 Review 请求已结束"
	case it.Kind == "assign" && !githubIncludesUser(subject.Assignees, login):
		it.NeedsMe = false
		it.Why = "这条指派已结束"
	case subject.Merged && it.Kind != "mention" && it.Kind != "team":
		it.Kind, it.Why, it.NeedsMe = "merged", "你订阅的 PR 已合并", false
		if own {
			it.Why = "你开的 PR 已合并"
		}
	case subject.State == "closed" && (it.Kind == "review" || it.Kind == "assign"):
		it.NeedsMe, it.Why = false, "这条事项已关闭"
	}
	return it
}

func githubIncludesUser(users []githubUser, login string) bool {
	for _, u := range users {
		if strings.EqualFold(u.Login, login) {
			return true
		}
	}
	return false
}

type githubReadResult struct {
	items      []githubItem
	candidates []githubItem
	warning    error
}

func githubReadItems(ctx context.Context, g *githubClient, login string, opts githubOptions, previous []githubItem, now time.Time) (githubReadResult, error) {
	q := url.Values{"all": {"true"}, "since": {now.Add(-githubRetention).Format(time.RFC3339)}, "per_page": {"100"}}
	notifications, err := githubList[githubNotification](ctx, g, githubQuery("/notifications", q))
	if err != nil {
		return githubReadResult{}, err
	}
	old := make(map[string]githubItem, len(previous))
	for _, it := range previous {
		old[it.ID] = it
	}
	items := make(map[string]githubItem)
	var result githubReadResult
	for _, n := range notifications {
		it, ok := notificationItem(n, opts)
		if !ok {
			continue
		}
		if prior, ok := old[it.ID]; ok && prior.Version == it.Version && it.Kind != "review" && it.Kind != "assign" {
			it.Actor, it.URL, it.Kind, it.Why = prior.Actor, prior.URL, prior.Kind, prior.Why
			it.NeedsMe = opts.needs(it.Kind)
		} else {
			subject, err := githubSubjectAt(ctx, g, it)
			if err != nil {
				if err := githubItemError(ctx, it.ID, err, items, old); err != nil {
					return result, err
				}
				continue
			}
			it = githubApplySubject(it, subject, login)
		}
		items[it.ID] = it
		if it.directReview && opts.Review {
			result.candidates = append(result.candidates, it)
		}
	}
	if err := githubOwnFailures(ctx, g, login, opts, items, old); err != nil {
		return result, err
	}
	if opts.NewIssues {
		opened, cached, warning, err := githubNewIssues(ctx, g, opts, previous, now.Add(-githubRetention))
		result.warning = warning
		if err != nil {
			return result, err
		}
		githubMergeNewIssues(items, opened)
		githubMergeNewIssues(items, cached)
		result.candidates = append(result.candidates, opened...)
	}
	result.items = make([]githubItem, 0, len(items))
	for _, it := range items {
		result.items = append(result.items, it)
	}
	sort.Slice(result.items, func(i, j int) bool {
		if result.items[i].At.Equal(result.items[j].At) {
			return result.items[i].ID < result.items[j].ID
		}
		return result.items[i].At.After(result.items[j].At)
	})
	return result, nil
}

func githubOwnFailures(ctx context.Context, g *githubClient, login string, opts githubOptions, items, old map[string]githubItem) error {
	q := url.Values{"q": {"is:pr is:open author:" + login}, "per_page": {"100"}}
	return githubPages(ctx, g, githubQuery("/search/issues", q), func(page string) (http.Header, error) {
		var found struct {
			Items []struct {
				Number        int
				RepositoryURL string `json:"repository_url"`
			}
		}
		h, err := g.request(ctx, http.MethodGet, page, nil, &found)
		if err != nil {
			return nil, err
		}
		for _, p := range found.Items {
			repo := strings.TrimPrefix(p.RepositoryURL, githubAPI+"/repos/")
			if !githubRepo.MatchString(repo) || !opts.includes(repo) {
				continue
			}
			id := fmt.Sprintf("%s/pulls/%d", repo, p.Number)
			it := githubItem{ID: id, Repo: repo, Number: p.Number, Type: "PullRequest"}
			pr, err := githubSubjectAt(ctx, g, it)
			if err != nil {
				if err := githubItemError(ctx, it.ID, err, items, old); err != nil {
					return nil, err
				}
				continue
			}
			if pr.State != "open" || !strings.EqualFold(pr.User.Login, login) || strings.HasPrefix(pr.Head.Ref, "train/") || pr.Head.SHA == "" {
				continue
			}
			checks, err := githubChecks(ctx, g, repo, pr.Head.SHA)
			if err != nil {
				if err := githubItemError(ctx, it.ID, err, items, old); err != nil {
					return nil, err
				}
				continue
			}
			var signatures []string
			var at time.Time
			for _, c := range checks {
				if c.Tone == "bad" {
					signatures = append(signatures, c.Name+"@"+c.Key)
					if c.At.After(at) {
						at = c.At
					}
				}
			}
			if len(signatures) == 0 {
				continue
			}
			if at.IsZero() {
				at = pr.UpdatedAt
			}
			sort.Strings(signatures)
			it.Title, it.URL, it.Actor, it.At = pr.Title, pr.HTMLURL, "GitHub Actions", at
			it.Version = pr.Head.SHA + ":" + strings.Join(signatures, ",")
			it.Kind, it.Why, it.NeedsMe = "ci", "你开的 PR 有检查失败", opts.CI
			it.Unread = true
			// Keep a direct request on the same PR even if the CI toggle is off.
			if prior, ok := items[id]; !ok || !prior.NeedsMe || opts.CI {
				items[id] = it
			}
		}
		return h, nil
	})
}
