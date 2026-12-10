package main

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

type countProfileAPI struct {
	chats     map[string]chatProfile
	users     map[string]userProfile
	members   map[string]map[string]string
	chatErr   error
	userErr   error
	memberErr error

	chatCalls   atomic.Int32
	userCalls   atomic.Int32
	batchCalls  atomic.Int32
	batchSizes  []int
	memberCalls atomic.Int32
}

func (a *countProfileAPI) chatProfile(_ context.Context, id string) (chatProfile, error) {
	a.chatCalls.Add(1)
	if a.chatErr != nil {
		return chatProfile{}, a.chatErr
	}
	return a.chats[id], nil
}

func (a *countProfileAPI) userProfiles(_ context.Context, ids []string) (map[string]userProfile, error) {
	a.batchCalls.Add(1)
	a.batchSizes = append(a.batchSizes, len(ids))
	a.userCalls.Add(int32(len(ids)))
	if a.userErr != nil {
		return nil, a.userErr
	}
	profiles := make(map[string]userProfile, len(ids))
	for _, id := range ids {
		profiles[id] = a.users[id]
	}
	return profiles, nil
}

func (a *countProfileAPI) chatMemberNames(_ context.Context, id string) (map[string]string, error) {
	a.memberCalls.Add(1)
	if a.memberErr != nil {
		return a.members[id], a.memberErr
	}
	return a.members[id], nil
}

func newClockResolver(t *testing.T, now time.Time) (*profileResolver, *time.Time) {
	t.Helper()
	current := now
	r := newProfileResolver()
	r.now = func() time.Time { return current }
	return r, &current
}

func TestProfileResolverCachesPositiveChatAndUser(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	r, clock := newClockResolver(t, now)
	api := &countProfileAPI{
		chats: map[string]chatProfile{"oc_g": {Name: "研发群", Avatar: "https://sf3-cn.feishucdn.com/g.png"}},
		users: map[string]userProfile{"ou_a": {Name: "陈敏", Avatar: "https://sf3-cn.feishucdn.com/a.png"}},
	}
	ctx := context.Background()
	first := r.chat(ctx, api, "oc_g")
	second := r.chat(ctx, api, "oc_g")
	if first.Name != "研发群" || first.Avatar == "" || second != first {
		t.Fatalf("chat profiles differ: %+v %+v", first, second)
	}
	if got := r.sender(ctx, api, "oc_g", "ou_a"); got.Name != "陈敏" || got.Avatar == "" {
		t.Fatalf("sender profile wrong: %+v", got)
	}
	if got := r.sender(ctx, api, "oc_g", "ou_a"); got.Name != "陈敏" {
		t.Fatalf("cached sender changed: %+v", got)
	}
	if api.chatCalls.Load() != 1 || api.userCalls.Load() != 1 {
		t.Fatalf("positive cache not reused: chat=%d user=%d", api.chatCalls.Load(), api.userCalls.Load())
	}
	// Past the positive TTL the entry is refreshed once.
	*clock = now.Add(profilePositiveTTL + time.Second)
	r.chat(ctx, api, "oc_g")
	r.sender(ctx, api, "oc_g", "ou_a")
	if api.chatCalls.Load() != 2 || api.userCalls.Load() != 2 {
		t.Fatalf("expired cache not refreshed: chat=%d user=%d", api.chatCalls.Load(), api.userCalls.Load())
	}
}

func TestProfileResolverSplitsDirectoryBatchAtFifty(t *testing.T) {
	r := newProfileResolver()
	api := &countProfileAPI{users: make(map[string]userProfile)}
	ids := make([]string, 0, 120)
	for i := 0; i < 120; i++ {
		id := "ou_user_" + strconv.Itoa(i)
		ids = append(ids, id)
		api.users[id] = userProfile{Name: "成员" + strconv.Itoa(i)}
	}
	profiles := r.senders(context.Background(), api, "oc_group", false, ids)
	if len(profiles) != len(ids) || api.batchCalls.Load() != 3 {
		t.Fatalf("batch result/calls wrong: profiles=%d calls=%d", len(profiles), api.batchCalls.Load())
	}
	want := []int{50, 50, 20}
	for i := range want {
		if api.batchSizes[i] != want[i] {
			t.Fatalf("batch sizes = %v, want %v", api.batchSizes, want)
		}
	}
}

func TestProfileResolverNegativeCacheAvoidsRepeatFailures(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	r, clock := newClockResolver(t, now)
	api := &countProfileAPI{chatErr: errors.New("timeout")}
	ctx := context.Background()
	if got := r.chat(ctx, api, "oc_bad"); got != (chatProfile{}) {
		t.Fatalf("failed chat must degrade to zero: %+v", got)
	}
	r.chat(ctx, api, "oc_bad")
	if api.chatCalls.Load() != 1 {
		t.Fatalf("negative chat cache did not prevent retry: calls=%d", api.chatCalls.Load())
	}
	*clock = now.Add(profileNegativeTTL + time.Second)
	r.chat(ctx, api, "oc_bad")
	if api.chatCalls.Load() != 2 {
		t.Fatalf("negative cache did not expire: calls=%d", api.chatCalls.Load())
	}
}

func TestProfileResolverContactForbiddenFallsBackToMembersAndBlocksContacts(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	r, _ := newClockResolver(t, now)
	api := &countProfileAPI{
		userErr: &profileError{reason: "platform_error", status: 403, hasCode: true, code: 99991672},
		members: map[string]map[string]string{"oc_g": {"ou_a": "成员甲", "ou_b": "成员乙"}},
	}
	ctx := context.Background()
	got := r.sender(ctx, api, "oc_g", "ou_a")
	if got.Name != "成员甲" || got.Avatar != "" {
		t.Fatalf("member fallback wrong: %+v", got)
	}
	// A second sender must skip the blocked contact API and use the roster.
	gotB := r.sender(ctx, api, "oc_g", "ou_b")
	if gotB.Name != "成员乙" {
		t.Fatalf("second sender fallback wrong: %+v", gotB)
	}
	if api.userCalls.Load() != 1 {
		t.Fatalf("contact should be circuit-broken after 403: calls=%d", api.userCalls.Load())
	}
	if api.memberCalls.Load() != 1 {
		t.Fatalf("roster should be cached after first sweep: calls=%d", api.memberCalls.Load())
	}
}

func TestProfileResolverEmptyContactFieldsFallBackAndCircuitBreak(t *testing.T) {
	r := newProfileResolver()
	api := &countProfileAPI{
		users:   map[string]userProfile{"ou_a": {}, "ou_b": {}},
		members: map[string]map[string]string{"oc_g": {"ou_a": "成员甲", "ou_b": "成员乙"}},
	}
	ctx := context.Background()
	if got := r.sender(ctx, api, "oc_g", "ou_a"); got.Name != "成员甲" {
		t.Fatalf("empty contact fields did not use roster: %+v", got)
	}
	if got := r.sender(ctx, api, "oc_g", "ou_b"); got.Name != "成员乙" {
		t.Fatalf("second empty contact lookup did not use roster: %+v", got)
	}
	if api.batchCalls.Load() != 1 || api.memberCalls.Load() != 1 {
		t.Fatalf("empty fields should circuit-break contacts and cache roster: batches=%d members=%d", api.batchCalls.Load(), api.memberCalls.Load())
	}
}

func TestProfileResolverContactTimeoutAlsoUsesMembers(t *testing.T) {
	r, _ := newClockResolver(t, time.Now())
	api := &countProfileAPI{
		userErr: context.DeadlineExceeded,
		members: map[string]map[string]string{"oc_g": {"ou_a": "超时成员"}},
	}
	got := r.sender(context.Background(), api, "oc_g", "ou_a")
	if got.Name != "超时成员" {
		t.Fatalf("timeout fallback wrong: %+v", got)
	}
}

func TestProfileResolverUsesPartialRosterAfterLaterPageFailure(t *testing.T) {
	r := newProfileResolver()
	api := &countProfileAPI{
		userErr:   context.DeadlineExceeded,
		memberErr: context.DeadlineExceeded,
		members:   map[string]map[string]string{"oc_g": {"ou_a": "第一页成员"}},
	}
	ctx := context.Background()
	if got := r.sender(ctx, api, "oc_g", "ou_a"); got.Name != "第一页成员" {
		t.Fatalf("partial roster was discarded: %+v", got)
	}
	// The partial roster is cached briefly even when another sender is absent.
	r.sender(ctx, api, "oc_g", "ou_b")
	if api.memberCalls.Load() != 1 {
		t.Fatalf("partial roster was not cached: calls=%d", api.memberCalls.Load())
	}
}

func TestProfileResolverMissingEverySourceNegativeCachesSender(t *testing.T) {
	r, _ := newClockResolver(t, time.Now())
	api := &countProfileAPI{
		userErr:   &profileError{reason: "platform_error", status: 403},
		memberErr: &profileError{reason: "platform_error", status: 403},
	}
	ctx := context.Background()
	if got := r.sender(ctx, api, "oc_g", "ou_ghost"); got != (userProfile{}) {
		t.Fatalf("expected empty profile, got %+v", got)
	}
	r.sender(ctx, api, "oc_g", "ou_ghost")
	if api.userCalls.Load() != 1 || api.memberCalls.Load() != 1 {
		t.Fatalf("sender failure not negatively cached: user=%d members=%d", api.userCalls.Load(), api.memberCalls.Load())
	}
}

func TestProfileResolverPrunesExpiredEntriesOnCacheWrite(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	r, clock := newClockResolver(t, now)
	expired := now.Add(time.Second)
	r.chats["oc_expired"] = profileEntry[chatProfile]{expires: expired}
	r.users["ou_expired"] = profileEntry[userProfile]{expires: expired}
	r.members["oc_expired"] = profileEntry[map[string]string]{expires: expired}
	r.chats["oc_fresh"] = profileEntry[chatProfile]{value: chatProfile{Name: "仍有效"}, usable: true, expires: now.Add(time.Hour)}

	*clock = now.Add(profileNegativeTTL + time.Second)
	r.storeUserNegative("ou_new")

	if _, ok := r.chats["oc_expired"]; ok {
		t.Fatal("expired chat entry was not pruned")
	}
	if _, ok := r.users["ou_expired"]; ok {
		t.Fatal("expired user entry was not pruned")
	}
	if _, ok := r.members["oc_expired"]; ok {
		t.Fatal("expired member entry was not pruned")
	}
	if got := r.chats["oc_fresh"].value.Name; got != "仍有效" {
		t.Fatalf("fresh chat entry was removed: %q", got)
	}
}

func TestCleanProfileNameAndAvatar(t *testing.T) {
	if got := cleanProfileName("  陈敏 \n"); got != "陈敏" {
		t.Fatalf("trim failed: %q", got)
	}
	if cleanProfileName("bad\x00name") != "" {
		t.Fatal("control character name must be rejected")
	}
	if cleanProfileName(string(make([]rune, maxProfileNameRunes+1))) != "" {
		t.Fatal("oversized name must be rejected")
	}
	valid := "https://sf3-cn.feishucdn.com/avatar.png"
	if cleanProfileAvatar(valid) != valid {
		t.Fatal("whitelisted avatar rejected")
	}
	for _, bad := range []string{
		"http://sf3-cn.feishucdn.com/a.png",
		"https://evil.example.com/a.png",
		"javascript:alert(1)",
		"https://sf3-cn.feishucdn.com:8443/a.png",
	} {
		if cleanProfileAvatar(bad) != "" {
			t.Fatalf("non-whitelisted avatar accepted: %q", bad)
		}
	}
}

func TestProfilePermissionClassification(t *testing.T) {
	if !isProfilePermissionDenied(&profileError{status: 403}) {
		t.Fatal("403 must classify as permission denied")
	}
	if isProfilePermissionDenied(&profileError{status: 500}) {
		t.Fatal("500 must not classify as permission denied")
	}
	if isProfilePermissionDenied(errors.New("boom")) {
		t.Fatal("plain error must not classify as permission denied")
	}
}
