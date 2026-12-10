package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func newProfileTestSDK(t *testing.T, handler http.HandlerFunc) (*sdkBot, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	sdk := (sdkFactory{baseURL: srv.URL, client: srv.Client()}).open("cli_fixture", fakeSecret).(*sdkBot)
	return sdk, srv
}

func profileTokenHandler(t *testing.T, w http.ResponseWriter, r *http.Request) bool {
	t.Helper()
	if r.URL.Path == "/open-apis/auth/v3/tenant_access_token/internal" {
		httpJSON(t, w, map[string]any{"code": 0, "tenant_access_token": "test-token", "expire": 7200})
		return true
	}
	if r.Header.Get("Authorization") != "Bearer test-token" {
		t.Errorf("profile request missing tenant token: %s", r.URL.Path)
	}
	return false
}

func TestSDKChatProfileParsesNameAndAvatar(t *testing.T) {
	sdk, _ := newProfileTestSDK(t, func(w http.ResponseWriter, r *http.Request) {
		if profileTokenHandler(t, w, r) {
			return
		}
		if r.URL.Path != "/open-apis/im/v1/chats/oc_group" || r.URL.Query().Get("user_id_type") != "open_id" {
			t.Errorf("unexpected chat request: %s?%s", r.URL.Path, r.URL.RawQuery)
		}
		httpJSON(t, w, map[string]any{"code": 0, "data": map[string]any{
			"name":   "真实群名",
			"avatar": "https://sf3-cn.feishucdn.com/chat.png",
		}})
	})
	got, err := sdk.chatProfile(context.Background(), "oc_group")
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "真实群名" || got.Avatar != "https://sf3-cn.feishucdn.com/chat.png" {
		t.Fatalf("chat profile wrong: %+v", got)
	}
}

func TestContactAvatarPrefersLargestAvailableSize(t *testing.T) {
	value := func(raw string) *string { return &raw }
	a72 := "https://s1-imfile.feishucdn.com/a72.png"
	a240 := "https://s1-imfile.feishucdn.com/a240.png"
	a640 := "https://s1-imfile.feishucdn.com/a640.png"
	origin := "https://s1-imfile.feishucdn.com/origin.png"
	tests := []struct {
		name   string
		avatar contactAvatarInfo
		want   string
	}{
		{"240 first", contactAvatarInfo{Avatar72: value(a72), Avatar240: value(a240), Avatar640: value(a640), AvatarOrigin: value(origin)}, a240},
		{"640 without 240", contactAvatarInfo{Avatar72: value(a72), Avatar640: value(a640), AvatarOrigin: value(origin)}, a640},
		{"origin without resized", contactAvatarInfo{Avatar72: value(a72), AvatarOrigin: value(origin)}, origin},
		{"72 fallback", contactAvatarInfo{Avatar72: value(a72)}, a72},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := contactAvatar(test.avatar); got != test.want {
				t.Fatalf("avatar = %q, want %q", got, test.want)
			}
		})
	}
}

func TestSDKUserProfilesBatchesOpenIDs(t *testing.T) {
	sdk, _ := newProfileTestSDK(t, func(w http.ResponseWriter, r *http.Request) {
		if profileTokenHandler(t, w, r) {
			return
		}
		ids := r.URL.Query()["user_ids"]
		if r.URL.Path != "/open-apis/contact/v3/users/batch" || r.URL.Query().Get("user_id_type") != "open_id" ||
			len(ids) != 2 || ids[0] != "ou_one" || ids[1] != "ou_two" {
			t.Errorf("unexpected batch request: %s?%s", r.URL.Path, r.URL.RawQuery)
		}
		httpJSON(t, w, map[string]any{"code": 0, "data": map[string]any{
			"items": []map[string]any{
				{"open_id": "ou_one", "name": "成员一", "avatar": map[string]string{"avatar_240": "https://s1-imfile.feishucdn.com/one.png"}},
				{"open_id": "ou_two", "name": "成员二"},
			},
		}})
	})
	profiles, err := sdk.userProfiles(context.Background(), []string{"ou_one", "ou_two"})
	if err != nil {
		t.Fatal(err)
	}
	if len(profiles) != 2 || profiles["ou_one"].Name != "成员一" || profiles["ou_one"].Avatar == "" || profiles["ou_two"].Name != "成员二" {
		t.Fatalf("batch profiles wrong: %+v", profiles)
	}
	if _, err := sdk.userProfiles(context.Background(), make([]string, maxBatchUsers+1)); err == nil {
		t.Fatal("oversized batch must be rejected before a network request")
	}
}

func TestSDKChatMemberNamesPaginatesAndFilters(t *testing.T) {
	var mu sync.Mutex
	pages := 0
	sdk, _ := newProfileTestSDK(t, func(w http.ResponseWriter, r *http.Request) {
		if profileTokenHandler(t, w, r) {
			return
		}
		if r.URL.Path != "/open-apis/im/v1/chats/oc_group/members" {
			t.Errorf("unexpected members path: %s", r.URL.Path)
		}
		if r.URL.Query().Get("member_id_type") != "open_id" || r.URL.Query().Get("page_size") != "100" {
			t.Errorf("bad member query: %s", r.URL.RawQuery)
		}
		mu.Lock()
		pages++
		n := pages
		mu.Unlock()
		if n == 1 {
			httpJSON(t, w, map[string]any{"code": 0, "data": map[string]any{
				"items": []map[string]string{
					{"member_id": "ou_one", "name": "成员一"},
					{"member_id": "bad-id", "name": "非法"},
				},
				"has_more":   true,
				"page_token": "token-2",
			}})
			return
		}
		if r.URL.Query().Get("page_token") != "token-2" {
			t.Errorf("second page missing token: %s", r.URL.RawQuery)
		}
		httpJSON(t, w, map[string]any{"code": 0, "data": map[string]any{
			"items":    []map[string]string{{"member_id": "ou_two", "name": "成员二"}},
			"has_more": false,
		}})
	})
	names, err := sdk.chatMemberNames(context.Background(), "oc_group")
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 2 || names["ou_one"] != "成员一" || names["ou_two"] != "成员二" {
		t.Fatalf("paginated names wrong: %+v", names)
	}
	if pages != 2 {
		t.Fatalf("expected two pages, got %d", pages)
	}
}

func TestSDKChatMemberNamesReturnsCompletedPagesOnLaterError(t *testing.T) {
	pages := 0
	sdk, _ := newProfileTestSDK(t, func(w http.ResponseWriter, r *http.Request) {
		if profileTokenHandler(t, w, r) {
			return
		}
		pages++
		if pages == 1 {
			httpJSON(t, w, map[string]any{"code": 0, "data": map[string]any{
				"items":    []map[string]string{{"member_id": "ou_one", "name": "第一页成员"}},
				"has_more": true, "page_token": "next",
			}})
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		httpJSON(t, w, map[string]any{"code": 1, "msg": "temporary failure"})
	})
	names, err := sdk.chatMemberNames(context.Background(), "oc_group")
	if err == nil || names["ou_one"] != "第一页成员" {
		t.Fatalf("completed page must remain usable after later error: names=%v err=%v", names, err)
	}
}

func TestSDKProfileErrorsClassifyStatus(t *testing.T) {
	sdk, _ := newProfileTestSDK(t, func(w http.ResponseWriter, r *http.Request) {
		if profileTokenHandler(t, w, r) {
			return
		}
		w.WriteHeader(http.StatusForbidden)
		httpJSON(t, w, map[string]any{"code": 99991672, "msg": "permission denied"})
	})
	_, err := sdk.chatProfile(context.Background(), "oc_secret")
	if err == nil || !isProfilePermissionDenied(err) {
		t.Fatalf("expected classified 403 error, got %v", err)
	}
	_, err = sdk.userProfiles(context.Background(), []string{"ou_secret"})
	if err == nil || !isProfilePermissionDenied(err) {
		t.Fatalf("expected classified 403 batch user error, got %v", err)
	}
	code := feishuPermissionDenied
	if !isProfilePermissionDenied(profileCallError("http_error", http.StatusBadRequest, &code)) {
		t.Fatal("Feishu scope code must be recognized even when returned with HTTP 400")
	}
}

func TestSDKProfileRejectsNonWhitelistedAvatar(t *testing.T) {
	sdk, _ := newProfileTestSDK(t, func(w http.ResponseWriter, r *http.Request) {
		if profileTokenHandler(t, w, r) {
			return
		}
		httpJSON(t, w, map[string]any{"code": 0, "data": map[string]any{
			"name":   "群",
			"avatar": "https://evil.example.com/track.png",
		}})
	})
	got, err := sdk.chatProfile(context.Background(), "oc_g")
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "群" || got.Avatar != "" {
		t.Fatalf("non-whitelisted avatar must be dropped: %+v", got)
	}
}
