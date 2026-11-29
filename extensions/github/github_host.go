package main

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"time"
)

type githubIdentity struct {
	Login   string   `json:"login"`
	TeamIDs []int64  `json:"team_ids,omitempty"`
	Repos   []string `json:"repos,omitempty"`
}

type githubHookEndpoint struct {
	URL    string
	Secret string
}

type githubCleanupResult struct {
	Failures []githubCleanupFailure `json:"failures,omitempty"`
}

type githubCleanupFailure struct {
	Repo   string `json:"repo"`
	Reason string `json:"reason"`
}

type githubHost struct {
	write func(frame) error
	mu    sync.Mutex
	next  uint64
	calls map[string]chan frame
}

func newGitHubHost(write func(frame) error) *githubHost {
	return &githubHost{write: write, calls: make(map[string]chan frame)}
}

func (h *githubHost) endpoint(ctx context.Context, identity githubIdentity) (githubHookEndpoint, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var endpoint githubHookEndpoint
	params, err := json.Marshal(identity)
	if err != nil {
		return endpoint, err
	}
	reply := make(chan frame, 1)
	h.mu.Lock()
	h.next++
	id := "p" + strconv.FormatUint(h.next, 10)
	h.calls[id] = reply
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.calls, id)
		h.mu.Unlock()
	}()
	if err := h.write(frame{ID: id, Method: "webhook.endpoint", Params: params}); err != nil {
		return endpoint, err
	}
	select {
	case <-ctx.Done():
		return endpoint, ctx.Err()
	case response := <-reply:
		if response.Error != nil {
			if response.Error.Code == "not_ready" {
				return endpoint, errors.New("请用 --url 为 Collie Hub 配置不带子路径的公网 HTTPS 地址")
			}
			return endpoint, errors.New("Collie 暂时无法提供 GitHub webhook 地址")
		}
		fields, _ := response.Result.(map[string]any)
		endpoint.URL, _ = fields["url"].(string)
		endpoint.Secret, _ = fields["secret"].(string)
		if !validGitHubHookURL(endpoint.URL) || endpoint.Secret == "" {
			return githubHookEndpoint{}, errors.New("Collie 返回了无效的 GitHub webhook 配置")
		}
		return endpoint, nil
	}
}

func (h *githubHost) answer(response frame) {
	h.mu.Lock()
	reply := h.calls[response.ID]
	delete(h.calls, response.ID)
	h.mu.Unlock()
	if reply != nil {
		reply <- response
	}
}
