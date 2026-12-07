package main

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestGitHubReadBackSurvivesRestartBeforeFirstDispatch(t *testing.T) {
	dir := t.TempDir()
	g, err := newGitHubInbox(dir, githubOptions{})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	snapshot := githubSnapshot{Login: "owner", At: now}
	for number := 1; number <= 6; number++ {
		id := fmt.Sprint(number)
		snapshot.Items = append(snapshot.Items, githubItem{
			ID: id, Repo: "owner/repo", Version: "v1", Unread: true,
			Notice: &githubNotice{ID: id, UpdatedAt: now, Unread: true},
		})
	}
	if err := g.saveSync(snapshot); err != nil {
		t.Fatal(err)
	}
	var refs []githubReadItem
	for _, item := range g.view().Items {
		refs = append(refs, githubReadItem{ID: item.ID, Version: item.Version, ReadGeneration: item.ReadGeneration})
	}
	allow := true
	req := githubReadRequest{Login: snapshot.Login, Items: refs[:5], AllowBack: &allow}
	got := readRPC[githubReadResult](t, g, "connector.inbox.items.read", req)
	if got.Read != 5 || len(got.ReadBack) != 5 {
		t.Fatalf("authorized read: %+v", got)
	}
	allow = false
	req.Items = refs[5:]
	local := readRPC[githubReadResult](t, g, "connector.inbox.items.read", req)
	if local.Read != 1 || len(local.ReadBack) != 0 {
		t.Fatalf("local-only read: %+v", local)
	}

	// The first process received no connector.read.mark request.
	g, err = newGitHubInbox(dir, githubOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pending := readRPC[githubReadRequest](t, g, "connector.inbox.items.read_pending", githubReadRequest{})
	if pending.Login != snapshot.Login || !slices.EqualFunc(pending.Items, got.ReadBack, func(a, b githubReadItem) bool {
		return a.ID == b.ID && a.Version == b.Version && a.ReadGeneration == b.ReadGeneration && a.NoticeAt.Equal(*b.NoticeAt)
	}) {
		t.Fatalf("recovered pending reads: %+v; initial dispatch: %+v", pending, got.ReadBack)
	}
	snapshot.Login = "another-account"
	if err := g.saveSync(snapshot); err != nil {
		t.Fatal(err)
	}
	if after := g.pendingReads(); after.Login != snapshot.Login || len(after.Items) != 0 {
		t.Fatalf("previous account's queue was retained: %+v", after)
	}
}
