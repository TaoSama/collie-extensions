package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func githubNewIssues(ctx context.Context, g *githubClient, opts githubOptions, since time.Time) ([]githubItem, error) {
	repos := make(map[string]bool)
	var items []githubItem
	for _, repo := range strings.FieldsFunc(opts.Repos, githubRepoSeparator) {
		key := strings.ToLower(repo)
		if repos[key] || !githubRepo.MatchString(repo) || strings.HasSuffix(repo, "/*") {
			continue
		}
		repos[key] = true
		query := url.Values{
			"state": {"all"}, "sort": {"created"}, "direction": {"desc"},
			"since": {since.Add(-time.Second).Format(time.RFC3339)}, "per_page": {"100"},
		}
		path := githubQuery("/repos/"+repo+"/issues", query)
		err := githubPages(ctx, g, path, func(page string) (http.Header, error) {
			var issues []struct {
				githubSubject
				CreatedAt   time.Time `json:"created_at"`
				PullRequest *struct{} `json:"pull_request"`
				RepoURL     string    `json:"repository_url"`
			}
			header, err := g.request(ctx, http.MethodGet, page, nil, &issues)
			if err != nil {
				return nil, err
			}
			for _, issue := range issues {
				if issue.CreatedAt.Before(since) {
					return nil, nil // creation order is descending
				}
				if issue.PullRequest != nil || issue.Number <= 0 {
					continue
				}
				name := strings.TrimPrefix(issue.RepoURL, githubAPI+"/repos/")
				if !strings.EqualFold(name, repo) {
					name = repo
				}
				id := fmt.Sprintf("%s/issues/%d", name, issue.Number)
				items = append(items, githubItem{
					ID: id, Repo: name, Number: issue.Number, Type: "Issue", Title: issue.Title,
					Actor: issue.User.Login, URL: "https://github.com/" + id,
					Kind: "new_issue", Why: "仓库有新建的 Issue", At: issue.CreatedAt,
					Version: issue.CreatedAt.Format(time.RFC3339Nano), NeedsMe: true, Unread: true,
				})
			}
			return header, nil
		})
		if err != nil {
			return nil, fmt.Errorf("读取 %s 的新 Issue：%w", repo, err)
		}
	}
	return items, nil
}

func githubMergeNewIssues(items map[string]githubItem, opened []githubItem) {
	existing := make(map[string]githubItem, len(items))
	for id, item := range items {
		existing[strings.ToLower(id)] = item
	}
	for _, issue := range opened {
		if prior, found := existing[strings.ToLower(issue.ID)]; found {
			if prior.NeedsMe {
				continue
			}
			issue.ID, issue.Repo = prior.ID, prior.Repo
		}
		items[issue.ID] = issue
	}
}
