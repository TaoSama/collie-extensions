package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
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

func (n *githubNotice) readGeneration() string {
	if !n.canReadBack() {
		return ""
	}
	return n.ID + "@" + n.UpdatedAt.UTC().Format(time.RFC3339Nano)
}

type githubRead struct {
	Version string              `json:"version"`
	At      time.Time           `json:"at"`
	Notice  *githubNotice       `json:"notice,omitempty"`
	Back    githubReadBackState `json:"back,omitempty"`
	batch   uint64
}

type githubReadBackState string

const (
	githubReadBackPending githubReadBackState = "pending"
	githubReadBackDone    githubReadBackState = "done"
)

func (r githubRead) covers(item githubItem) bool {
	if r.Version != item.Version || r.Version == "" {
		return false
	}
	if !item.Notice.canReadBack() {
		return true
	}
	if r.Notice == nil {
		// Older snapshots only recorded when the item was read.
		return !item.Notice.UpdatedAt.After(r.At)
	}
	return r.Notice.ID == item.Notice.ID && r.Notice.UpdatedAt.Equal(item.Notice.UpdatedAt)
}

var errGitHubAccountChanged = errors.New("GitHub 账号已变更，请先同步")

type githubReadItem struct {
	ID             string     `json:"id"`
	Version        string     `json:"version"`
	ReadGeneration string     `json:"read_generation,omitempty"`
	NoticeAt       *time.Time `json:"notice_at,omitempty"`
}

type githubReadRequest struct {
	Login     string           `json:"login"`
	Items     []githubReadItem `json:"items"`
	AllowBack *bool            `json:"allow_read_back,omitempty"`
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
		return githubReadResult{}, errGitHubAccountChanged
	}

	now := time.Now().UTC()
	next := g.snapshot
	next.Read = maps.Clone(g.snapshot.Read)
	if next.Read == nil {
		next.Read = make(map[string]githubRead)
	}
	items := g.currentReadItems(now)
	var result githubReadResult
	var previouslyStaged []githubReadItem
	staged := make(map[string]bool)
	g.readBatch++
	batch := g.readBatch
	for _, ref := range req.Items {
		item, ok := items[ref.ID]
		if !ok || item.Version != ref.Version ||
			(req.AllowBack != nil || ref.ReadGeneration != "") && ref.ReadGeneration != item.Notice.readGeneration() {
			result.Stale = append(result.Stale, ref.ID)
			continue
		}
		if !item.Unread {
			continue
		}
		read := next.Read[item.ID]
		if !read.covers(item) {
			read = githubRead{Version: item.Version, At: now, Notice: &githubNotice{}}
			if item.Notice.canReadBack() {
				read.Notice = item.Notice
				if req.AllowBack != nil && *req.AllowBack {
					read.Back = githubReadBackPending
					result.ReadBack = append(result.ReadBack, read.ref(item.ID))
				}
			}
			next.Read[item.ID] = read
			result.Read++
		}
		if req.AllowBack == nil && !staged[item.ID] && read.Back == "" && read.Notice.canReadBack() {
			staged[item.ID] = true
			if read.batch == 0 {
				read.batch = batch
				next.Read[item.ID] = read
				result.ReadBack = append(result.ReadBack, read.ref(item.ID))
			} else {
				previouslyStaged = append(previouslyStaged, read.ref(item.ID))
			}
		}
	}
	if req.AllowBack == nil {
		// Older hosts first authorize a batch with connector.read.mark.
		result.ReadBack = append(result.ReadBack, previouslyStaged...)
		result.ReadBack = append(result.ReadBack, next.pendingReads()...)
	}
	if result.Read > 0 {
		if err := g.save(next); err != nil {
			return githubReadResult{}, fmt.Errorf("未能标为已读：%w", err)
		}
	}
	g.snapshot = next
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

func (r githubRead) ref(id string) githubReadItem {
	at := r.Notice.UpdatedAt
	return githubReadItem{ID: id, Version: r.Version, ReadGeneration: r.Notice.readGeneration(), NoticeAt: &at}
}

func (r githubRead) matches(ref githubReadItem) bool {
	return r.Back != githubReadBackDone && r.Notice.canReadBack() && r.Version == ref.Version &&
		ref.NoticeAt != nil && r.Notice.UpdatedAt.Equal(*ref.NoticeAt) &&
		(ref.ReadGeneration == "" || r.Notice.readGeneration() == ref.ReadGeneration)
}

func (s githubSnapshot) pendingReads() []githubReadItem {
	var refs []githubReadItem
	for id, read := range s.Read {
		if read.Back == githubReadBackPending && read.Notice.canReadBack() {
			refs = append(refs, read.ref(id))
		}
	}
	slices.SortFunc(refs, func(a, b githubReadItem) int { return strings.Compare(a.ID, b.ID) })
	return refs
}

func (g *githubInbox) pendingReads() githubReadRequest {
	g.mu.Lock()
	defer g.mu.Unlock()
	return githubReadRequest{Login: g.snapshot.Login, Items: g.snapshot.pendingReads()}
}

func (g *githubInbox) pendingNotice(stamp githubAccountStamp, ref githubReadItem) *githubNotice {
	g.mu.Lock()
	defer g.mu.Unlock()
	read := g.snapshot.Read[ref.ID]
	if stamp.generation != g.accountGeneration || read.Back != githubReadBackPending || !read.matches(ref) {
		return nil
	}
	return read.Notice
}

func (g *githubInbox) updateReadBack(stamp githubAccountStamp, items []githubReadItem, state githubReadBackState) ([]githubReadItem, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if stamp.generation != g.accountGeneration {
		return nil, errGitHubAccountChanged
	}
	next := g.snapshot
	var changed map[string]githubRead
	var matched []githubReadItem
	batches := make(map[uint64]bool)
	for _, ref := range items {
		read := next.Read[ref.ID]
		if !read.matches(ref) {
			continue
		}
		matched = append(matched, read.ref(ref.ID))
		if read.Back != state {
			if changed == nil {
				changed = maps.Clone(next.Read)
			}
			if state == githubReadBackPending && read.batch != 0 {
				batches[read.batch] = true
			}
			read.Back = state
			read.batch = 0
			changed[ref.ID] = read
		}
	}
	// Persist the rest of each batch before the host can stop dispatching it.
	if len(batches) > 0 {
		for id, read := range changed {
			if read.Back == "" && batches[read.batch] {
				read.Back = githubReadBackPending
				read.batch = 0
				changed[id] = read
			}
		}
	}
	if changed != nil {
		next.Read = changed
		if err := g.save(next); err != nil {
			return nil, err
		}
		g.snapshot = next
	}
	return matched, nil
}

type githubReadBackResult struct {
	Marked  []string          `json:"marked"`
	Failed  map[string]string `json:"failed,omitempty"`
	Stopped bool              `json:"stopped,omitempty"`
}

func (g *githubInbox) markReadBack(ctx context.Context, req githubReadRequest) (githubReadBackResult, error) {
	g.readBackMu.Lock()
	defer g.readBackMu.Unlock()

	g.mu.Lock()
	stamp := g.accountStamp()
	g.mu.Unlock()
	if !strings.EqualFold(req.Login, stamp.login) {
		return githubReadBackResult{}, errGitHubAccountChanged
	}
	items, err := g.updateReadBack(stamp, req.Items, githubReadBackPending)
	if err != nil || len(items) == 0 {
		return githubReadBackResult{}, err
	}
	client, err := g.connect(ctx)
	if err != nil {
		return githubReadBackResult{}, err
	}
	account, err := githubAccount(ctx, client)
	if err != nil {
		return githubReadBackResult{}, err
	}
	if !strings.EqualFold(req.Login, account.Login) {
		return githubReadBackResult{}, errGitHubAccountChanged
	}

	result := githubReadBackResult{Failed: make(map[string]string)}
	var finished []githubReadItem
	for i, ref := range items {
		notice := g.pendingNotice(stamp, ref)
		if notice == nil {
			continue
		}
		path := "/notifications/threads/" + url.PathEscape(notice.ID)
		var current githubNotice
		err := client.get(ctx, path, &current)
		if err == nil && current.Unread && current.UpdatedAt.Equal(notice.UpdatedAt) {
			if g.pendingNotice(stamp, ref) == nil {
				continue
			}
			_, err = client.request(ctx, http.MethodPatch, path, nil, nil)
			if err == nil {
				result.Marked = append(result.Marked, ref.ID)
			}
		}
		if err == nil || githubUnavailable(err) {
			finished = append(finished, ref)
		}
		if err == nil {
			continue
		}
		result.Failed[ref.ID] = err.Error()
		var status githubHTTPError
		var limit *githubRateLimitError
		if ctx.Err() != nil || errors.As(err, &limit) || errors.As(err, &status) && (status == http.StatusUnauthorized || status == http.StatusForbidden) {
			for _, rest := range items[i+1:] {
				result.Failed[rest.ID] = err.Error()
			}
			result.Stopped = true
			break
		}
	}
	if len(finished) > 0 {
		if _, err := g.updateReadBack(stamp, finished, githubReadBackDone); err != nil {
			return result, err
		}
	}
	return result, nil
}
