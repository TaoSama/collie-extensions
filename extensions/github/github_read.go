package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type githubNotice struct {
	ID        string    `json:"id"`
	UpdatedAt time.Time `json:"updated_at"`
	Unread    bool      `json:"unread"`
}

func (n *githubNotice) canReadBack() bool {
	return n != nil && n.ID != "" && n.Unread
}

type githubRead struct {
	Version string    `json:"version"`
	At      time.Time `json:"at"`
}

type githubReadItem struct {
	ID       string     `json:"id"`
	Version  string     `json:"version"`
	NoticeAt *time.Time `json:"notice_at,omitempty"`
}

type githubReadRequest struct {
	Login string           `json:"login"`
	Items []githubReadItem `json:"items"`
}

type githubReadResult struct {
	Read     int              `json:"read"`
	Stale    []string         `json:"stale,omitempty"`
	ReadBack []githubReadItem `json:"read_back,omitempty"`
}

func (g *githubInbox) read(req githubReadRequest) (githubReadResult, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if req.Login == "" || !strings.EqualFold(req.Login, g.snapshot.Login) {
		return githubReadResult{}, errors.New("GitHub 账号已变更，请先同步")
	}

	now := time.Now().UTC()
	next := g.snapshot
	next.Read = maps.Clone(g.snapshot.Read)
	if next.Read == nil {
		next.Read = make(map[string]githubRead)
	}
	items := g.currentReadItems(now)
	var result githubReadResult
	for _, ref := range req.Items {
		item, ok := items[ref.ID]
		if !ok || item.Version != ref.Version {
			result.Stale = append(result.Stale, ref.ID)
			continue
		}
		if !item.Unread || next.Read[item.ID].Version == item.Version {
			continue
		}
		next.Read[item.ID] = githubRead{Version: item.Version, At: now}
		result.Read++
		if item.Notice.canReadBack() {
			at := item.Notice.UpdatedAt
			ref.NoticeAt = &at
			result.ReadBack = append(result.ReadBack, ref)
		}
	}
	if result.Read > 0 {
		if err := g.save(next); err != nil {
			return githubReadResult{}, fmt.Errorf("未能标为已读：%w", err)
		}
		g.snapshot = next
	}
	return result, nil
}

func (g *githubInbox) currentReadItems(now time.Time) map[string]githubItem {
	items := make(map[string]githubItem)
	for _, item := range g.inboxItems(g.snapshot, now) {
		done := g.snapshot.Done[item.ID]
		if g.settings.includes(item.Repo) && (done.Item.Version != item.Version || now.Sub(done.At) > githubRetention) {
			items[item.ID] = item
		}
	}
	return items
}

func (g *githubInbox) readBackNotice(login string, ref githubReadItem) *githubNotice {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !strings.EqualFold(login, g.snapshot.Login) || g.snapshot.Read[ref.ID].Version != ref.Version {
		return nil
	}
	item := g.currentReadItems(time.Now())[ref.ID]
	if item.Version != ref.Version || !item.Notice.canReadBack() || ref.NoticeAt == nil || !ref.NoticeAt.Equal(item.Notice.UpdatedAt) {
		return nil
	}
	return item.Notice
}

type githubReadBackResult struct {
	Marked  []string          `json:"marked"`
	Failed  map[string]string `json:"failed,omitempty"`
	Stopped bool              `json:"stopped,omitempty"`
}

func (g *githubInbox) markReadBack(ctx context.Context, req githubReadRequest) (githubReadBackResult, error) {
	client, err := g.connect(ctx)
	if err != nil {
		return githubReadBackResult{}, err
	}
	account, err := githubAccount(ctx, client)
	if err != nil {
		return githubReadBackResult{}, err
	}
	if !strings.EqualFold(req.Login, account.Login) {
		return githubReadBackResult{}, errors.New("GitHub 账号已变更，请先同步")
	}
	result := githubReadBackResult{Failed: make(map[string]string)}
	for i, ref := range req.Items {
		notice := g.readBackNotice(req.Login, ref)
		if notice == nil {
			continue
		}
		path := "/notifications/threads/" + url.PathEscape(notice.ID)
		var current githubNotice
		err := client.get(ctx, path, &current)
		if err == nil {
			latest := g.readBackNotice(req.Login, ref)
			if !current.Unread || !current.UpdatedAt.Equal(notice.UpdatedAt) || latest == nil || latest.ID != notice.ID {
				continue
			}
			_, err = client.request(ctx, http.MethodPatch, path, nil, nil)
		}
		if err == nil {
			result.Marked = append(result.Marked, ref.ID)
			continue
		}
		result.Failed[ref.ID] = err.Error()
		var status githubHTTPError
		var limit *githubRateLimitError
		if ctx.Err() != nil || errors.As(err, &limit) || errors.As(err, &status) && (status == http.StatusUnauthorized || status == http.StatusForbidden) {
			for _, rest := range req.Items[i+1:] {
				result.Failed[rest.ID] = err.Error()
			}
			result.Stopped = true
			break
		}
	}
	return result, nil
}
