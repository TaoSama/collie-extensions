package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

const githubAPI = "https://api.github.com"

var (
	errGitHubLogin      = errors.New("hub 尚未连接 GitHub")
	errGitHubConnection = errors.New("连接 GitHub 失败")
)

type githubClient struct {
	base, token, source string
	http                *http.Client
	rate                *githubRateLimit
}

func hubGitHubClient(ctx context.Context) (*githubClient, error) {
	cmd := exec.CommandContext(ctx, "gh", "auth", "token", "--hostname", "github.com")
	out, err := cmd.Output()
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errGitHubLogin
	}
	token := strings.TrimSpace(string(out))
	if token == "" {
		return nil, errGitHubLogin
	}
	return &githubClient{base: githubAPI, token: token, source: "gh", http: &http.Client{Timeout: 20 * time.Second}}, nil
}

type githubHTTPError int

func (e githubHTTPError) Error() string { return fmt.Sprintf("GitHub 返回 %d", e) }

type githubRateLimitError struct{ until time.Time }

func (e *githubRateLimitError) Error() string {
	return "GitHub 限流，" + e.until.Local().Format("01-02 15:04:05") + " 后可重试"
}

type githubRateLimit struct {
	mu    sync.Mutex
	until time.Time
}

func (r *githubRateLimit) blocked(now time.Time) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if now.Before(r.until) {
		return &githubRateLimitError{r.until}
	}
	return nil
}

func (r *githubRateLimit) responseError(status int, header http.Header, secondary bool, now time.Time) error {
	retry := header.Get("Retry-After")
	exhausted := header.Get("X-RateLimit-Remaining") == "0"
	if status != http.StatusTooManyRequests && !(status == http.StatusForbidden && (retry != "" || exhausted || secondary)) {
		return githubHTTPError(status)
	}
	var until time.Time
	if seconds, err := strconv.ParseInt(retry, 10, 32); err == nil && seconds > 0 {
		until = now.Add(time.Duration(seconds) * time.Second)
	} else if date, err := http.ParseTime(retry); err == nil {
		until = date
	}
	if exhausted || (status == http.StatusTooManyRequests && retry == "") {
		if reset, err := strconv.ParseInt(header.Get("X-RateLimit-Reset"), 10, 64); err == nil {
			until = laterTime(until, time.Unix(reset, 0))
		}
	}
	if !until.After(now) {
		until = now.Add(time.Minute)
	}
	if r != nil {
		r.mu.Lock()
		r.until = laterTime(r.until, until)
		until = r.until
		r.mu.Unlock()
	}
	return &githubRateLimitError{until}
}

func laterTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func (g *githubClient) request(ctx context.Context, method, path string, body, into any) (http.Header, error) {
	if err := g.rate.blocked(time.Now()); err != nil {
		return nil, err
	}
	var data []byte
	if body != nil {
		var err error
		data, err = json.Marshal(body)
		if err != nil {
			return nil, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, g.base+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+g.token)
	req.Header.Set("Accept", "application/vnd.github+json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := g.http.Do(req)
	if err != nil {
		return nil, errGitHubConnection
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return nil, g.responseError(resp)
	}
	if into != nil {
		if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(into); err != nil {
			return nil, errors.New("无法读取 GitHub 响应")
		}
	}
	return resp.Header, nil
}

func (g *githubClient) responseError(resp *http.Response) error {
	secondary := false
	if resp.StatusCode == http.StatusForbidden && resp.Header.Get("Retry-After") == "" && resp.Header.Get("X-RateLimit-Remaining") != "0" {
		var body struct{ Message string }
		if json.NewDecoder(io.LimitReader(resp.Body, 8192)).Decode(&body) == nil {
			secondary = strings.Contains(strings.ToLower(body.Message), "secondary rate limit")
		}
	}
	return g.rate.responseError(resp.StatusCode, resp.Header, secondary, time.Now())
}

func (g *githubClient) get(ctx context.Context, path string, into any) error {
	_, err := g.request(ctx, http.MethodGet, path, nil, into)
	return err
}

func githubPages(ctx context.Context, g *githubClient, path string, read func(string) (http.Header, error)) error {
	// Keep credentials on GitHub's API origin when following Link pagination.
	for path != "" {
		header, err := read(path)
		if err != nil {
			return err
		}
		path = ""
		for _, link := range strings.Split(header.Get("Link"), ",") {
			target, rel, ok := strings.Cut(strings.TrimSpace(link), ">;")
			if ok && strings.TrimSpace(rel) == `rel="next"` {
				next := strings.TrimPrefix(target, "<")
				if strings.HasPrefix(next, g.base+"/") {
					path = strings.TrimPrefix(next, g.base)
				}
				break
			}
		}
	}
	return ctx.Err()
}

func githubList[T any](ctx context.Context, g *githubClient, path string) ([]T, error) {
	var result []T
	err := githubPages(ctx, g, path, func(page string) (http.Header, error) {
		var items []T
		headers, err := g.request(ctx, http.MethodGet, page, nil, &items)
		result = append(result, items...)
		return headers, err
	})
	return result, err
}

func githubQuery(path string, q url.Values) string { return path + "?" + q.Encode() }
