package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

type githubCheck struct {
	Name string    `json:"name"`
	Tone string    `json:"tone"`
	Text string    `json:"text"`
	Log  string    `json:"log,omitempty"`
	URL  string    `json:"url,omitempty"`
	Key  string    `json:"-"`
	At   time.Time `json:"-"`
}

func githubCheckTone(state string) (string, string) {
	switch state {
	case "success":
		return "ok", "通过"
	case "failure", "error", "timed_out", "startup_failure", "action_required":
		return "bad", "失败"
	case "neutral", "skipped", "cancelled", "stale":
		return "skip", "已跳过"
	default:
		return "info", "进行中"
	}
}

func githubChecks(ctx context.Context, g *githubClient, repo, sha string, includeLogs bool) ([]githubCheck, error) {
	base := "/repos/" + repo + "/commits/" + url.PathEscape(sha)
	var checks []githubCheck
	err := githubPages(ctx, g, base+"/check-runs?per_page=100", func(page string) (http.Header, error) {
		var found struct {
			Runs []struct {
				ID         int64
				Name       string
				Status     string
				Conclusion string
				DetailsURL string    `json:"details_url"`
				Ended      time.Time `json:"completed_at"`
				Output     struct{ Summary, Text string }
			} `json:"check_runs"`
		}
		h, err := g.request(ctx, http.MethodGet, page, nil, &found)
		if err != nil {
			return nil, err
		}
		for _, c := range found.Runs {
			state := c.Status
			if state == "completed" {
				state = c.Conclusion
			}
			tone, text := githubCheckTone(state)
			check := githubCheck{Name: c.Name, Tone: tone, Text: text, Key: strconv.FormatInt(c.ID, 10), At: c.Ended}
			if strings.HasPrefix(c.DetailsURL, "https://") {
				check.URL = c.DetailsURL
			}
			if includeLogs && tone == "bad" {
				check.Log = githubTail(c.Output.Summary+"\n"+c.Output.Text, githubLogTailSize)
			}
			checks = append(checks, check)
		}
		return h, nil
	})
	if err != nil {
		return nil, err
	}
	err = githubPages(ctx, g, base+"/status?per_page=100", func(page string) (http.Header, error) {
		var found struct {
			Statuses []struct {
				ID          int64
				Context     string
				State       string
				Description string
				TargetURL   string    `json:"target_url"`
				Created     time.Time `json:"created_at"`
			}
		}
		h, err := g.request(ctx, http.MethodGet, page, nil, &found)
		for _, c := range found.Statuses {
			tone, text := githubCheckTone(c.State)
			check := githubCheck{Name: c.Context, Tone: tone, Text: text, Key: strconv.FormatInt(c.ID, 10), At: c.Created}
			if strings.HasPrefix(c.TargetURL, "https://") {
				check.URL = c.TargetURL
			}
			if includeLogs && tone == "bad" {
				check.Log = githubTail(c.Description, githubLogTailSize)
			}
			checks = append(checks, check)
		}
		return h, err
	})
	return checks, err
}

const githubLogTailSize = 3000

func githubTail(s string, size int) string {
	s = strings.TrimSpace(s)
	if len(s) > size {
		s = s[len(s)-size:]
		if _, tail, ok := strings.Cut(s, "\n"); ok {
			s = tail
		}
	}
	return strings.ToValidUTF8(s, "")
}

var githubJobPath = regexp.MustCompile(`^/(?:runs/[0-9]+/)?job[s]?/([0-9]+)$`)

func (g *githubClient) jobLog(ctx context.Context, repo, detailsURL string) (string, error) {
	prefix := "https://github.com/" + repo + "/actions"
	job := githubJobPath.FindStringSubmatch(strings.TrimPrefix(detailsURL, prefix))
	if !strings.HasPrefix(detailsURL, prefix+"/") || len(job) == 0 {
		return "", nil
	}
	if err := g.rate.blocked(time.Now()); err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.base+"/repos/"+repo+"/actions/jobs/"+job[1]+"/logs", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+g.token)
	resp, err := g.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", g.responseError(resp)
	}
	// Read to the end without retaining the full job output.
	tail := make([]byte, 0, githubLogTailSize)
	buf := make([]byte, 8192)
	for {
		n, err := resp.Body.Read(buf)
		tail = append(tail, buf[:n]...)
		if len(tail) > githubLogTailSize {
			tail = tail[:copy(tail, tail[len(tail)-githubLogTailSize:])]
		}
		if err == io.EOF {
			return githubTail(string(tail), githubLogTailSize), nil
		}
		if err != nil {
			return "", err
		}
	}
}

type githubActivity struct {
	Actor string    `json:"actor"`
	Text  string    `json:"text"`
	At    time.Time `json:"at"`
}

type githubReview struct {
	Name  string `json:"name"`
	State string `json:"state"`
	Tone  string `json:"tone"`
}

type githubDetail struct {
	Why           string           `json:"why"`
	State         string           `json:"state"`
	Body          string           `json:"body,omitempty"`
	BodyTruncated bool             `json:"body_truncated,omitempty"`
	Branch        string           `json:"branch,omitempty"`
	Diff          string           `json:"diff,omitempty"`
	URL           string           `json:"url"`
	Labels        []string         `json:"labels,omitempty"`
	Checks        []githubCheck    `json:"checks,omitempty"`
	Reviewers     []githubReview   `json:"reviewers,omitempty"`
	Activity      []githubActivity `json:"activity,omitempty"`
}

const githubDetailBodyLimit = 16 << 10

type githubTimelineEvent struct {
	ID                    int64
	Event, Body, State    string
	Actor, User, Assignee githubUser
	RequestedTeam         struct{ Slug string } `json:"requested_team"`
	Reviewer              githubUser            `json:"requested_reviewer"`
	Created               time.Time             `json:"created_at"`
	Submitted             time.Time             `json:"submitted_at"`
}

func githubReadDetail(ctx context.Context, g *githubClient, it githubItem, login string) (githubDetail, error) {
	subject, err := githubSubjectAt(ctx, g, it)
	if err != nil {
		return githubDetail{}, err
	}
	d := githubDetail{Why: it.Why, State: subject.State, URL: it.URL, Body: subject.Body}
	if len(d.Body) > githubDetailBodyLimit {
		end := githubDetailBodyLimit
		for !utf8.RuneStart(d.Body[end]) {
			end--
		}
		d.Body, d.BodyTruncated = d.Body[:end], true
	}
	if strings.HasPrefix(subject.HTMLURL, "https://github.com/") {
		d.URL = subject.HTMLURL
	}
	if subject.Merged {
		d.State = "merged"
	}
	for _, label := range subject.Labels {
		d.Labels = append(d.Labels, label.Name)
	}
	if it.Type == "Release" {
		return d, nil
	}
	if it.Type == "PullRequest" {
		d.Branch = subject.Head.Ref + " → " + subject.Base.Ref
		d.Diff = fmt.Sprintf("+%d −%d · %d 个文件", subject.Additions, subject.Deletions, subject.ChangedFiles)
		if subject.Head.SHA != "" {
			d.Checks, err = githubChecks(ctx, g, it.Repo, subject.Head.SHA, true)
			if err != nil {
				return d, err
			}
		}
	}
	path := fmt.Sprintf("/repos/%s/issues/%d/timeline?per_page=100", it.Repo, it.Number)
	events, err := githubList[githubTimelineEvent](ctx, g, path)
	if err != nil {
		return d, err
	}
	githubApplyTimeline(&d, it, subject, login, events)
	var logs sync.WaitGroup
	slots := make(chan struct{}, githubCIConcurrency)
	for i := range d.Checks {
		c := &d.Checks[i]
		if c.Tone != "bad" {
			continue
		}
		slots <- struct{}{}
		logs.Add(1)
		go func() {
			defer logs.Done()
			defer func() { <-slots }()
			logCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			tail, err := g.jobLog(logCtx, it.Repo, c.URL)
			cancel()
			if err == nil && tail != "" {
				c.Log = tail
			} else if err != nil && c.Log == "" {
				c.Log = "无法读取日志尾部，可在 GitHub 查看完整日志。"
			}
		}()
	}
	logs.Wait()
	return d, nil
}

func githubApplyTimeline(d *githubDetail, it githubItem, subject githubSubject, login string, events []githubTimelineEvent) {
	reviews := map[string]githubReview{}
	d.Activity = append(d.Activity, githubActivity{subject.User.Login, "创建了这条事项", time.Time{}})
	mention := regexp.MustCompile(`(?i)@` + regexp.QuoteMeta(login) + `\b`)
	for _, e := range events {
		a := githubActivity{e.Actor.Login, "", e.Created}
		switch e.Event {
		case "commented":
			a.Actor, a.Text = e.User.Login, e.Body
			if it.Kind == "mention" && mention.MatchString(e.Body) && a.Actor != "" {
				d.Why = a.Actor + " 在评论里 @ 了你"
			}
		case "review_requested":
			a.Text = "请求 " + e.Reviewer.Login + e.RequestedTeam.Slug + " Review"
			if it.Kind == "review" && it.NeedsMe && a.Actor != "" && strings.EqualFold(e.Reviewer.Login, login) {
				d.Why = a.Actor + " 请你 review 这个 PR"
			}
		case "reviewed":
			a.Actor, a.At = e.User.Login, e.Submitted
			state, tone := "已评论", "info"
			switch strings.ToLower(e.State) {
			case "approved":
				state, tone = "已批准", "ok"
			case "changes_requested":
				state, tone = "要求修改", "attn"
			case "dismissed":
				state, tone = "已撤销", "off"
			case "pending":
				continue
			}
			if a.Actor != "" {
				prior, exists := reviews[a.Actor]
				if !exists || tone != "info" || prior.Tone == "info" {
					reviews[a.Actor] = githubReview{a.Actor, state, tone}
				}
			}
			a.Text = strings.TrimSpace(state + " " + e.Body)
		case "assigned":
			a.Text = "指派给 " + e.Assignee.Login
			if it.Kind == "assign" && it.NeedsMe && a.Actor != "" && strings.EqualFold(e.Assignee.Login, login) {
				d.Why = a.Actor + " 把这个事项指派给你"
			}
		case "merged":
			a.Text = "合并了 PR"
		case "closed":
			a.Text = "关闭了事项"
		}
		if a.Text != "" {
			a.Text = githubTail(a.Text, 900)
			d.Activity = append(d.Activity, a)
		}
	}
	for _, user := range subject.RequestedReviewers {
		reviews[user.Login] = githubReview{user.Login, "待 Review", "attn"}
		if strings.EqualFold(login, user.Login) {
			reviews[user.Login] = githubReview{"你", "待你 review", "attn"}
		}
	}
	for _, team := range subject.RequestedTeams {
		reviews["@"+team.Slug] = githubReview{"@" + team.Slug, "待 Review", "attn"}
	}
	for _, r := range reviews {
		d.Reviewers = append(d.Reviewers, r)
	}
	sort.Slice(d.Reviewers, func(i, j int) bool {
		if (d.Reviewers[i].Name == "你") != (d.Reviewers[j].Name == "你") {
			return d.Reviewers[i].Name == "你"
		}
		return d.Reviewers[i].Name < d.Reviewers[j].Name
	})
	if len(d.Activity) > 6 {
		d.Activity = d.Activity[len(d.Activity)-6:]
	}
}
