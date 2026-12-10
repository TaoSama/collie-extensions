package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	larkregistration "github.com/larksuite/oapi-sdk-go/v3/scene/registration"
)

func TestRegistrationIncludesOnlyRequiredAddonsAndProfilePresets(t *testing.T) {
	path, err := registrationLink("https://open.feishu.cn/page/launcher?user_code=fixture&flag=preserved",
		"fixture", "工作助手", "https://example.test/avatar.png")
	if err != nil {
		t.Fatal(err)
	}
	link, err := url.Parse(path)
	if err != nil {
		t.Fatal(err)
	}
	q := link.Query()
	if q.Get("name") != "工作助手" || q.Get("avatar") != "https://example.test/avatar.png" ||
		q.Get("createOnly") != "true" || q.Get("flag") != "preserved" {
		t.Fatal("verification link lost a preset or registration parameter")
	}
	encoded, err := base64.RawURLEncoding.DecodeString(q.Get("addons"))
	if err != nil {
		t.Fatal(err)
	}
	zipped, err := gzip.NewReader(bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	var addons larkregistration.AppAddons
	if err := json.NewDecoder(zipped).Decode(&addons); err != nil {
		t.Fatal(err)
	}
	if err := zipped.Close(); err != nil {
		t.Fatal(err)
	}
	wanted := []string{"application:application:self_manage", "im:message:send_as_bot",
		"im:message.p2p_msg:readonly", "im:message.group_at_msg:readonly", "im:chat:read", "im:resource",
		"contact:contact.base:readonly", "contact:user.base:readonly"}
	if strings.Join(addons.Scopes.Tenant, ",") != strings.Join(wanted, ",") ||
		len(addons.Scopes.User) != 0 || addons.Preset != nil ||
		strings.Join(addons.Events.Items.Tenant, ",") != "im.message.receive_v1" ||
		strings.Join(addons.Callbacks.Items, ",") != "card.action.trigger" {
		t.Fatalf("unexpected confirmation options: %+v", addons)
	}
	for _, raw := range []string{
		"https://open.feishu.cn.example.test/page/launcher", "http://open.feishu.cn/page/launcher",
		"https://open.feishu.cn/page/launcher?user_code=different",
	} {
		if _, err := registrationLink(raw, "fixture", "", ""); err == nil {
			t.Fatal("unexpected verification destination accepted")
		}
	}
}

func TestBotProfileUploadsAvatarAndPatchesTheBoundApp(t *testing.T) {
	var avatar bytes.Buffer
	if err := png.Encode(&avatar, image.NewRGBA(image.Rect(0, 0, 256, 256))); err != nil {
		t.Fatal(err)
	}
	const uploadedURL = "https://example.test/feishu-avatar.png"
	requests := make(chan string, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.Method + " " + r.URL.Path
		if r.URL.Path == "/open-apis/auth/v3/tenant_access_token/internal" {
			httpJSON(t, w, map[string]any{"code": 0, "tenant_access_token": "fixture-token", "expire": 7200})
			return
		}
		if r.Header.Get("Authorization") != "Bearer fixture-token" {
			t.Error("unexpected profile authorization")
		}
		switch r.URL.Path {
		case "/open-apis/application/v7/app_avatar/upload":
			file, _, err := r.FormFile("avatar")
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			raw, err := io.ReadAll(file)
			if err != nil || !bytes.Equal(raw, avatar.Bytes()) {
				t.Error("uploaded bytes do not match the selected image")
			}
			if err := file.Close(); err != nil {
				t.Error(err)
			}
			httpJSON(t, w, map[string]any{"code": 0, "data": map[string]string{"url": uploadedURL}})
		case "/open-apis/application/v7/applications/cli_fixture/base":
			var body struct {
				I18ns []struct {
					Name   string `json:"name"`
					Locale string `json:"i18n_key"`
				} `json:"i18ns"`
				Avatar string `json:"avatar_url"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Avatar != uploadedURL ||
				len(body.I18ns) != 1 || body.I18ns[0].Locale != "zh_cn" || body.I18ns[0].Name != "新名称" {
				t.Error("profile patch did not use the requested name and uploaded avatar")
			}
			httpJSON(t, w, map[string]int{"code": 0})
		default:
			t.Error("unexpected profile API path")
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	api := (sdkFactory{baseURL: server.URL, client: server.Client()}).open("cli_fixture", fakeSecret)
	b := newBot(&fixtureHost{}, &fixturePlatform{})
	defer b.close()
	b.installLocked(credentials{AppID: "cli_fixture"}, b.createEndpoint("cli_fixture", api))

	if got := b.status().Detail["profile_editable"]; got != true {
		t.Fatalf("profile_editable = %v for an existing app", got)
	}
	if err := b.updateBotProfile(context.Background(), botProfileUpdate{Name: " 新名称 ", Avatar: avatar.Bytes()}); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"POST /open-apis/auth/v3/tenant_access_token/internal",
		"POST /open-apis/application/v7/app_avatar/upload", "PATCH /open-apis/application/v7/applications/cli_fixture/base"} {
		select {
		case got := <-requests:
			if got != expected {
				t.Fatalf("unexpected request %s", got)
			}
		default:
			t.Fatalf("missing %s", expected)
		}
	}
	if err := b.updateBotProfile(context.Background(), botProfileUpdate{Avatar: []byte("not an image")}); err == nil || err.Code != "invalid_params" {
		t.Fatal("invalid image was accepted")
	}
	for _, creds := range []credentials{
		{AppID: "cli_fixture", RegisteredApp: true},
		{AppID: "cli_fixture", RegisteredOwner: true},
	} {
		b.installLocked(creds, b.active.endpoint)
		if got := b.status().Detail["profile_editable"]; got != false {
			t.Fatalf("profile_editable = %v for a registered app", got)
		}
		if err := b.updateBotProfile(context.Background(), botProfileUpdate{Name: "新名称"}); err == nil || err.Code != "not_supported" ||
			err.Message != "扫码创建的应用请在飞书侧查看可用的资料编辑入口" {
			t.Fatalf("unexpected error for registered app: %v", err)
		}
	}
	if len(requests) != 0 {
		t.Fatal("rejected changes reached Feishu")
	}
}

func TestRegistrationRejectsInvalidPresetsBeforeCallingFeishu(t *testing.T) {
	for _, tc := range []struct {
		name, avatar, message string
	}{
		{strings.Repeat("长", 65), "", "机器人名称"},
		{"", "http://example.test/icon.png", "HTTPS 头像链接"},
	} {
		b := newBot(&fixtureHost{}, &fixturePlatform{})
		b.createApp, b.signupName, b.signupAvatar = true, tc.name, tc.avatar
		b.registrar = appRegistrar{}
		_, err := b.login(context.Background(), loginParams{})
		b.close()
		if err == nil || err.Code != "invalid_params" || !strings.Contains(err.Message, tc.message) {
			t.Fatalf("incorrect validation result: %v", err)
		}
	}
}
