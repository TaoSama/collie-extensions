package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

const githubCIConcurrency = 4

type githubCIHead struct {
	repo string
	sha  string
}

type githubCIChecks struct {
	head   githubCIHead
	checks []githubCheck
	err    error
}

type githubCIPull struct {
	item   githubItem
	pr     githubSubject
	result *githubCIChecks
	err    error
}

func githubOwnFailures(ctx context.Context, g *githubClient, login string, opts githubOptions, items, old map[string]githubItem, readSubject func(githubItem) (githubSubject, error)) error {
	q := url.Values{"q": {"is:pr is:open author:" + login}, "per_page": {"100"}}
	byHead := make(map[githubCIHead]*githubCIChecks)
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
		for batch := range slices.Chunk(found.Items, githubCIConcurrency) {
			var pulls []githubCIPull
			var pending []*githubCIChecks
			for _, p := range batch {
				repo := strings.TrimPrefix(p.RepositoryURL, githubAPI+"/repos/")
				if !githubRepo.MatchString(repo) || !opts.includes(repo) {
					continue
				}
				id := fmt.Sprintf("%s/pulls/%d", repo, p.Number)
				it := githubItem{ID: id, Repo: repo, Number: p.Number, Type: "PullRequest"}
				pr, err := readSubject(it)
				if err != nil {
					if githubSyncInterrupted(ctx, err) {
						return nil, githubItemError(ctx, id, err, items, old)
					}
					pulls = append(pulls, githubCIPull{item: it, err: err})
					continue
				}
				if pr.State != "open" || !strings.EqualFold(pr.User.Login, login) || strings.HasPrefix(pr.Head.Ref, "train/") || pr.Head.SHA == "" {
					continue
				}
				head := githubCIHead{strings.ToLower(repo), pr.Head.SHA}
				result := byHead[head]
				if result == nil {
					result = &githubCIChecks{head: githubCIHead{repo, pr.Head.SHA}}
					byHead[head] = result
					pending = append(pending, result)
				}
				pulls = append(pulls, githubCIPull{item: it, pr: pr, result: result})
			}
			var checks sync.WaitGroup
			for _, result := range pending {
				checks.Add(1)
				go func() {
					defer checks.Done()
					result.checks, result.err = githubChecks(ctx, g, result.head.repo, result.head.sha, false)
				}()
			}
			checks.Wait()
			for _, pull := range pulls {
				err := pull.err
				if pull.result != nil {
					err = pull.result.err
				}
				if err != nil {
					if err := githubItemError(ctx, pull.item.ID, err, items, old); err != nil {
						return nil, err
					}
					continue
				}
				githubApplyChecks(pull.item, pull.pr, pull.result.checks, opts, items)
			}
		}
		return h, nil
	})
}

func githubApplyChecks(it githubItem, pr githubSubject, checks []githubCheck, opts githubOptions, items map[string]githubItem) {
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
		return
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
	if prior, ok := items[it.ID]; !ok || !prior.NeedsMe || opts.CI {
		if prior.Notice.canReadBack() {
			it.Notice = prior.Notice
		}
		items[it.ID] = it
	}
}
