package main

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

type githubIssueRef struct {
	Repo   string
	Number int
}

func (o githubOptions) acceptsIssue(ref githubIssueRef) bool {
	_, exact := o.exactRepos[strings.ToLower(ref.Repo)]
	return o.NewIssues && exact && githubRepo.MatchString(ref.Repo) && !strings.HasSuffix(ref.Repo, "/*") && ref.Number > 0
}

func (g *githubInbox) importIssue(ctx context.Context, ref githubIssueRef) error {
	g.mu.Lock()
	stamp := g.accountStamp()
	g.mu.Unlock()
	client, err := g.connect(ctx)
	if err != nil {
		return err
	}
	account, err := githubAccount(ctx, client)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("/issues/%d", ref.Number)
	var issue struct {
		githubSubject
		CreatedAt   time.Time `json:"created_at"`
		PullRequest *struct{} `json:"pull_request"`
	}
	if err := client.get(ctx, "/repos/"+ref.Repo+path, &issue); err != nil {
		return err
	}
	repo, ok := strings.CutPrefix(strings.TrimSuffix(issue.HTMLURL, path), "https://github.com/")
	now := time.Now().UTC()
	if !ok || !strings.EqualFold(repo, ref.Repo) || issue.Number != ref.Number || issue.PullRequest != nil || issue.CreatedAt.IsZero() {
		return fmt.Errorf("找不到 GitHub Issue %s#%d", ref.Repo, ref.Number)
	}
	if now.Sub(issue.CreatedAt) > githubRetention {
		return fmt.Errorf("GitHub Issue %s#%d 已超出收件箱的 30 天保留期", repo, ref.Number)
	}
	item := githubItem{
		ID: repo + path, Repo: repo, Number: ref.Number, Type: "Issue",
		Title: issue.Title, Actor: issue.User.Login, URL: issue.HTMLURL,
		Kind: "new_issue", Why: "仓库有新建的 Issue", At: issue.CreatedAt,
		Version: issue.CreatedAt.Format(time.RFC3339Nano), Unread: true, NeedsMe: issue.State == "open",
	}
	if issue.State == "closed" {
		item.Why = "这条事项已关闭"
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !stamp.accepts(g, account.Login) {
		return errGitHubAccountChanged
	}
	return g.saveIssue(item, account.Login, client.source, now)
}

// saveIssue requires g.mu.
func (g *githubInbox) saveIssue(item githubItem, login, source string, now time.Time) error {
	next := g.snapshot
	if !strings.EqualFold(next.Login, login) {
		next = githubSnapshot{Login: login, Source: source, Done: make(map[string]githubDone), Read: make(map[string]githubRead)}
	}
	next.Issues = retainedGitHubIssues(next.Issues, now)
	next.Issues[strings.ToLower(item.ID)] = item
	if err := g.saveAccountSnapshot(next); err != nil {
		return fmt.Errorf("保存 GitHub 收件箱：%w", err)
	}
	return nil
}

func retainedGitHubIssues(issues map[string]githubItem, now time.Time) map[string]githubItem {
	kept := make(map[string]githubItem, len(issues))
	for id, item := range issues {
		if now.Sub(item.At) <= githubRetention {
			kept[id] = item
		}
	}
	return kept
}

func (g *githubInbox) inboxItems(snapshot githubSnapshot, now time.Time) []githubItem {
	if len(snapshot.Issues) == 0 {
		return snapshot.Items
	}
	items := retainedGitHubIssues(snapshot.Issues, now)
	for _, notice := range snapshot.Items {
		key := strings.ToLower(notice.ID)
		issue := items[key]
		if notice.NeedsMe && g.settings.needs(notice.Kind) || !issue.NeedsMe || !g.settings.NewIssues {
			items[key] = notice
		} else if notice.Notice.canReadBack() {
			issue.Notice = notice.Notice
			items[key] = issue
		}
	}
	result := slices.Collect(maps.Values(items))
	slices.SortFunc(result, func(a, b githubItem) int {
		if byTime := b.At.Compare(a.At); byTime != 0 {
			return byTime
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return result
}
