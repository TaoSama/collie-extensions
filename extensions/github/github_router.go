package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

type githubRouterEvent struct {
	ID     string `json:"id"`
	Thread string `json:"thread"`
	From   string `json:"from"`
	Text   string `json:"text"`
}

type githubWebhookStatus int

func (status githubWebhookStatus) Error() string {
	return fmt.Sprintf("Router Webhook 返回 %d", status)
}

type githubRouterState struct {
	IssueSince     time.Time            `json:"issue_since"`
	Seen           map[string]time.Time `json:"seen,omitempty"`
	Pending        []githubRouterEvent  `json:"pending,omitempty"`
	ReviewVersions map[string]string    `json:"review_versions,omitempty"`
}

func githubStageEvents(ctx context.Context, client *githubClient, state githubRouterState, candidates []githubItem, login string, now time.Time) (githubRouterState, error) {
	cutoff := now.Add(-githubRetention)
	seen := make(map[string]time.Time, len(state.Seen))
	for key, at := range state.Seen {
		if !at.Before(cutoff) {
			seen[key] = at
		}
	}
	state.Seen = seen
	state.Pending = append([]githubRouterEvent(nil), state.Pending...)
	previousReviews := state.ReviewVersions
	state.ReviewVersions = make(map[string]string)
	sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].At.Before(candidates[j].At) })
	var problem error
	for _, it := range candidates {
		if it.Actor == "" || it.Title == "" {
			continue
		}
		id := "github-extension:" + strings.ToLower(it.ID) + ":" + it.Kind
		label := "新建 Issue"
		from := it.Actor
		at := it.At
		if it.Kind == "review" {
			if previousReviews[it.ID] == it.Version {
				state.ReviewVersions[it.ID] = it.Version
				continue
			}
			request, err := githubLatestReviewRequest(ctx, client, it, login)
			if err != nil {
				problem = errors.Join(problem, fmt.Errorf("读取 %s 的评审请求：%w", it.ref(), err))
				continue
			}
			if request.ID == 0 || request.Created.Before(cutoff) {
				continue
			}
			state.ReviewVersions[it.ID] = it.Version
			id += ":" + strconv.FormatInt(request.ID, 10)
			label, at = "请求评审 PR", request.Created
			if request.Actor.Login != "" {
				from = request.Actor.Login
			}
		} else if at.Before(state.IssueSince) {
			continue
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = at
		state.Pending = append(state.Pending, githubRouterEvent{
			ID: id, Thread: "github:" + it.ref(), From: from,
			Text: fmt.Sprintf("GitHub %s %s\n标题：%q\n作者：@%s\n链接：%s", label, it.ref(), it.Title, it.Actor, it.URL),
		})
	}
	return state, problem
}

func githubLatestReviewRequest(ctx context.Context, client *githubClient, it githubItem, login string) (githubTimelineEvent, error) {
	path := fmt.Sprintf("/repos/%s/issues/%d/timeline?per_page=100", it.Repo, it.Number)
	events, err := githubList[githubTimelineEvent](ctx, client, path)
	if err != nil {
		return githubTimelineEvent{}, err
	}
	var latest githubTimelineEvent
	for _, event := range events {
		if event.Event == "review_requested" && strings.EqualFold(event.Reviewer.Login, login) &&
			(event.Created.After(latest.Created) || event.Created.Equal(latest.Created) && event.ID > latest.ID) {
			latest = event
		}
	}
	return latest, nil
}

func githubRouterEndpoint(raw string) (*url.URL, error) {
	endpoint, err := url.Parse(strings.TrimSpace(raw))
	if err == nil && endpoint.Hostname() != "" && endpoint.User == nil && endpoint.Fragment == "" &&
		endpoint.Path == "/hooks/github" && endpoint.Query().Get("key") != "" {
		host := endpoint.Hostname()
		if endpoint.Scheme == "https" || endpoint.Scheme == "http" && (host == "localhost" || net.ParseIP(host).IsLoopback()) {
			return endpoint, nil
		}
	}
	return nil, errors.New("Router Webhook 需使用带 key 的 /hooks/github URL，远程地址需使用 HTTPS")
}

func githubDeliverEvent(ctx context.Context, client *http.Client, endpoint *url.URL, event githubRouterEvent) error {
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return errors.New("无法构造 Router Webhook 请求")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		// The outer URL error contains the hook key.
		var requestError *url.Error
		if errors.As(err, &requestError) {
			return fmt.Errorf("连接 Router Webhook：%w", requestError.Err)
		}
		return errors.New("连接 Router Webhook 失败")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return githubWebhookStatus(resp.StatusCode)
	}
	var ack struct {
		OK        bool
		Trigger   string
		Duplicate bool
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&ack); err != nil || !ack.OK || (ack.Trigger == "" && !ack.Duplicate) {
		return errors.New("Router Webhook 未确认入队")
	}
	return nil
}

func (g *githubInbox) deliverRouterEvents(ctx context.Context, endpoint *url.URL, pending []githubRouterEvent) error {
	if len(pending) == 0 {
		return nil
	}
	client := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	processed := 0
	var deliveryErr error
	for _, event := range pending {
		err := githubDeliverEvent(ctx, client, endpoint, event)
		if err != nil {
			deliveryErr = errors.Join(deliveryErr, fmt.Errorf("%s：%w", event.ID, err))
		}
		// The receiver rejected this payload. Endpoint and authorization
		// failures still leave it queued while the configuration is repaired.
		if err != nil && !errors.Is(err, githubWebhookStatus(http.StatusBadRequest)) &&
			!errors.Is(err, githubWebhookStatus(http.StatusUnprocessableEntity)) {
			break
		}
		processed++
	}
	if processed == 0 {
		return deliveryErr
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	next := g.snapshot
	next.Router.Pending = pending[processed:]
	if err := g.save(next); err != nil {
		return errors.Join(deliveryErr, fmt.Errorf("保存 Router 投递结果：%w", err))
	}
	g.snapshot = next
	return deliveryErr
}
