package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

func httpJSON(t *testing.T, w http.ResponseWriter, value any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		t.Error(err)
	}
}

func TestSDKOpenAPIRequests(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	mux := http.NewServeMux()
	mux.HandleFunc("/open-apis/auth/v3/tenant_access_token/internal", func(w http.ResponseWriter, r *http.Request) {
		var in map[string]string
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in["app_id"] != "cli_fixture" || in["app_secret"] != fakeSecret {
			t.Errorf("invalid app token request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		httpJSON(t, w, map[string]any{"code": 0, "tenant_access_token": "test-token", "expire": 7200})
	})
	mux.HandleFunc("/open-apis/bot/v3/info", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer test-token" {
			t.Error("bot info request used wrong credentials")
		}
		httpJSON(t, w, map[string]any{"code": 0, "bot": map[string]string{"open_id": "ou_robot", "app_name": "示例机器人", "avatar_url": "https://sf3-cn.feishucdn.com/example.png"}})
	})
	mux.HandleFunc("/open-apis/application/v6/applications/cli_fixture", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer test-token" ||
			r.URL.Query().Get("user_id_type") != "open_id" || r.URL.Query().Get("lang") != "zh_cn" {
			t.Error("application creator request used wrong credentials or ID type")
		}
		httpJSON(t, w, map[string]any{"code": 0, "data": map[string]any{
			"app": map[string]string{"app_id": "cli_fixture", "creator_id": "ou_owner"},
		}})
	})
	mux.HandleFunc("/open-apis/im/v1/messages", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("receive_id_type") != "chat_id" {
			t.Error("create did not send to a chat ID")
		}
		muxHandler(t, w, r, "oc_private", "om_new")
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, r.Method+" "+r.URL.Path)
	})
	mux.HandleFunc("/open-apis/im/v1/messages/om_anchor/reply", func(w http.ResponseWriter, r *http.Request) {
		muxHandler(t, w, r, "", "om_reply")
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, r.Method+" "+r.URL.Path)
	})
	mux.HandleFunc("/open-apis/im/v1/messages/om_reply", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Error("patch used wrong credentials")
		}
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || !strings.Contains(body["content"], "已处理") {
			t.Errorf("patch did not send the desired card: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, r.Method+" "+r.URL.Path)
		httpJSON(t, w, map[string]int{"code": 0})
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	sdk := (sdkFactory{baseURL: srv.URL, client: srv.Client()}).open("cli_fixture", fakeSecret)
	ctx := context.Background()
	if botID, err := sdk.identity(ctx); err != nil || botID != "ou_robot" {
		t.Fatalf("failed to fetch verified identity: %s %v", botID, err)
	}
	if info, err := sdk.(botInfoReader).botInfo(ctx); err != nil ||
		info.Name != "示例机器人" || info.AvatarURL != "https://sf3-cn.feishucdn.com/example.png" {
		t.Fatalf("failed to fetch profile: %+v %v", info, err)
	}
	if owner, err := sdk.applicationCreator(ctx); err != nil || owner != "ou_owner" {
		t.Fatalf("failed to fetch the application creator: %s %v", owner, err)
	}
	data, err := renderCard("**完成**", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := sdk.send(ctx, "oc_private", "", "uuid-create", data); err != nil || got != "om_new" {
		t.Fatalf("unexpected create result: %s %v", got, err)
	}
	if got, err := sdk.send(ctx, "oc_private", "om_anchor", "uuid-reply", data); err != nil || got != "om_reply" {
		t.Fatalf("unexpected reply result: %s %v", got, err)
	}
	update, err := renderCard("原消息", nil, "已处理")
	if err != nil {
		t.Fatal(err)
	}
	if err := sdk.update(ctx, "om_reply", update); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if got := strings.Join(seen, "\n"); got != "POST /open-apis/im/v1/messages\nPOST /open-apis/im/v1/messages/om_anchor/reply\nPATCH /open-apis/im/v1/messages/om_reply" {
		t.Fatalf("unexpected OpenAPI calls:\n%s", got)
	}
}

func muxHandler(t *testing.T, w http.ResponseWriter, r *http.Request, chat, responseID string) {
	t.Helper()
	var body map[string]string
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body["msg_type"] != "interactive" ||
		!strings.HasPrefix(body["uuid"], "uuid-") || body["receive_id"] != chat ||
		!strings.Contains(body["content"], "**完成**") || r.Header.Get("Authorization") != "Bearer test-token" {
		t.Errorf("unexpected SDK request: %v", err)
	}
	httpJSON(t, w, map[string]any{"code": 0, "data": map[string]string{"message_id": responseID}})
}

func TestSDKWebSocketEventsAndCallbackACK(t *testing.T) {
	upgrader := websocket.Upgrader{}
	finished := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc(larkws.GenEndpointUri, func(w http.ResponseWriter, r *http.Request) {
		var in larkws.BootstrapRequest
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.AppID != "cli_fixture" || in.AppSecret != fakeSecret {
			t.Errorf("invalid WS bootstrap request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		httpJSON(t, w, larkws.EndpointResp{Data: &larkws.Endpoint{
			Url:          "ws://" + r.Host + "/fixture?device_id=fixture&service_id=1",
			ClientConfig: &larkws.ClientConfig{PingInterval: 60, ReconnectCount: 1, ReconnectInterval: 1, ReconnectNonce: 1},
		}})
	})
	mux.HandleFunc("/fixture", func(w http.ResponseWriter, r *http.Request) {
		defer close(finished)
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() {
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		}()
		if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Error(err)
			return
		}
		sendFixtureFrame(t, conn, "in", `{"schema":"2.0","header":{"event_type":"im.message.receive_v1","app_id":"cli_fixture"},"event":{"message":{"message_id":"om_fixture"}}}`, "")
		sendFixtureFrame(t, conn, "card", `{"schema":"2.0","header":{"event_type":"card.action.trigger","app_id":"cli_fixture"},"event":{"operator":{"open_id":"ou_owner"}}}`, "accepted")
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	sdk := (sdkFactory{baseURL: srv.URL, client: srv.Client()}).open("cli_fixture", fakeSecret)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		sdk.listen(ctx, func(m *larkim.P2MessageReceiveV1) error {
			if get(m.Event.Message.MessageId) != "om_fixture" {
				t.Error("unexpected receive event")
			}
			return nil
		}, func(c *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
			if c.Event.Operator.OpenID != "ou_owner" {
				t.Error("unexpected callback operator")
			}
			return toast("info", "accepted"), nil
		}, func(bool) {})
	}()
	select {
	case <-finished:
	case <-ctx.Done():
		t.Error("websocket fixture did not finish")
	}
	cancel()
	<-done
}

func sendFixtureFrame(t *testing.T, conn *websocket.Conn, id, data, wantToast string) {
	t.Helper()
	headers := larkws.Headers{}
	headers.Add(larkws.HeaderType, string(larkws.MessageTypeEvent))
	headers.Add(larkws.HeaderMessageID, id)
	headers.Add(larkws.HeaderTraceID, "fixture")
	out := larkws.Frame{Method: int32(larkws.FrameTypeData), Headers: headers, Payload: []byte(data)}
	raw, err := out.Marshal()
	if err != nil {
		t.Error(err)
		return
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, raw); err != nil {
		t.Error(err)
		return
	}
	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			t.Error(err)
			return
		}
		var reply larkws.Frame
		if err := reply.Unmarshal(raw); err != nil {
			t.Error(err)
			return
		}
		if larkws.Headers(reply.Headers).GetString(larkws.HeaderMessageID) != id {
			continue
		}
		var result larkws.Response
		if err := json.Unmarshal(reply.Payload, &result); err != nil || result.StatusCode != http.StatusOK {
			t.Errorf("event was not acknowledged: %+v %v", result, err)
		}
		if wantToast != "" && !strings.Contains(string(result.Data), wantToast) {
			t.Errorf("callback response did not include %q", wantToast)
		}
		return
	}
}

func TestSDKSanitizesPlatformErrors(t *testing.T) {
	for _, caseData := range []struct {
		http int
		code int
		want string
	}{
		{http.StatusOK, 0, "uncertain"},
		{http.StatusGatewayTimeout, 0, "uncertain"},
		{http.StatusBadRequest, 230049, "uncertain"},
		{http.StatusBadRequest, 230020, "not_ready"},
		{http.StatusBadRequest, 230099, "card_rejected"},
	} {
		_, err := sendOutcome(caseData.http, caseData.code, "")
		if err == nil || err.Code != caseData.want {
			t.Fatalf("wrong outcome for %d/%d: %v", caseData.http, caseData.code, err)
		}
	}
}

func TestSDKSendRefreshesExpiredTokenOnceWithSameUUID(t *testing.T) {
	for _, repeatExpiry := range []bool{false, true} {
		t.Run(fmt.Sprint(repeatExpiry), func(t *testing.T) {
			var tokens, sends atomic.Int32
			mux := http.NewServeMux()
			mux.HandleFunc("/open-apis/auth/v3/tenant_access_token/internal", func(w http.ResponseWriter, _ *http.Request) {
				token := "fixture-" + strconv.Itoa(int(tokens.Add(1)))
				httpJSON(t, w, map[string]any{"code": 0, "tenant_access_token": token, "expire": 7200})
			})
			mux.HandleFunc("/open-apis/im/v1/messages/om_anchor/reply", func(w http.ResponseWriter, r *http.Request) {
				n := sends.Add(1)
				var body map[string]string
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body["uuid"] != "stable-uuid" ||
					r.Header.Get("Authorization") != fmt.Sprintf("Bearer fixture-%d", n) {
					t.Errorf("retry changed UUID or did not refresh token: %v", err)
				}
				w.Header().Set("Content-Type", "application/json")
				if n == 1 || repeatExpiry {
					w.WriteHeader(http.StatusUnauthorized)
					httpJSON(t, w, map[string]int{"code": 99991663})
					return
				}
				httpJSON(t, w, map[string]any{"code": 0, "data": map[string]string{"message_id": "om_success"}})
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()
			sdk := (sdkFactory{baseURL: srv.URL, client: srv.Client()}).open("cli_fixture", fakeSecret)
			id, err := sdk.send(context.Background(), "oc_private", "om_anchor", "stable-uuid", payload{"text", `{"text":"hello"}`})
			if repeatExpiry {
				if err == nil || err.Code != "not_ready" {
					t.Fatalf("second expiry returned %v", err)
				}
			} else if err != nil || id != "om_success" {
				t.Fatalf("fresh token did not finish send: %s %v", id, err)
			}
			if tokens.Load() != 2 || sends.Load() != 2 {
				t.Fatalf("incorrect retry count: %d tokens / %d sends", tokens.Load(), sends.Load())
			}
		})
	}
}

func TestSDKUploadsMultipartResources(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/open-apis/auth/v3/tenant_access_token/internal", func(w http.ResponseWriter, _ *http.Request) {
		httpJSON(t, w, map[string]any{"code": 0, "tenant_access_token": "test-token", "expire": 7200})
	})
	for _, kind := range []string{"image", "file"} {
		mux.HandleFunc("/open-apis/im/v1/"+kind+"s", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer test-token" {
				t.Error("resource request used wrong method or credentials")
			}
			if err := r.ParseMultipartForm(1024); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			defer func() {
				if err := r.MultipartForm.RemoveAll(); err != nil {
					t.Error(err)
				}
			}()
			part, _, err := r.FormFile(kind)
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			data, readErr := io.ReadAll(part)
			if err := part.Close(); err != nil {
				t.Error(err)
			}
			if readErr != nil || string(data) != "hello" {
				t.Errorf("multipart data differs: %q %v", data, readErr)
			}
			if kind == "image" && r.FormValue("image_type") != "message" ||
				kind == "file" && (r.FormValue("file_type") != "stream" || r.FormValue("file_name") != "test.txt") {
				t.Error("multipart resource metadata differs")
			}
			httpJSON(t, w, map[string]any{"code": 0, "data": map[string]string{kind + "_key": kind + "_key_fixture"}})
		})
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()
	sdk := (sdkFactory{baseURL: srv.URL, client: srv.Client()}).open("cli_fixture", fakeSecret)
	for _, kind := range []string{"image", "file"} {
		key, err := sdk.upload(context.Background(), attachment{kind: kind, name: "test.txt", data: "aGVsbG8="})
		if err != nil || key != kind+"_key_fixture" {
			t.Fatalf("failed to upload %s: %v", kind, err)
		}
	}
}

func TestWebSocketBackoffResetsAfterConnection(t *testing.T) {
	delay, next := wsBackoff(32*time.Second, true)
	if delay != 2*time.Second || next != 4*time.Second {
		t.Fatalf("successful connection did not reset backoff: %v, %v", delay, next)
	}
	delay, next = wsBackoff(32*time.Second, false)
	if delay != 32*time.Second || next != time.Minute {
		t.Fatalf("failed connection did not retain capped backoff: %v, %v", delay, next)
	}
}

func TestApplicationCreatorRetainsSafePlatformDiagnostics(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"HTTP rejection", http.StatusForbidden, `{"code":210508,"msg":"untrusted-ou_private"}`, "reason=http_error http_status=403 platform_code=210508"},
		{"platform rejection", http.StatusOK, `{"code":210503,"msg":"untrusted-ou_private"}`, "reason=platform_error http_status=200 platform_code=210503"},
		{"another application", http.StatusOK, `{"code":0,"data":{"app":{"app_id":"cli_untrusted","creator_id":"ou_private"}}}`, "reason=unexpected_application http_status=200 platform_code=0"},
		{"non-JSON", http.StatusBadGateway, "untrusted-ou_private", "reason=http_error http_status=502 platform_code=unavailable"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/open-apis/auth/v3/tenant_access_token/internal" {
					httpJSON(t, w, map[string]any{"code": 0, "tenant_access_token": "fixture-token", "expire": 7200})
					return
				}
				if r.URL.Path != "/open-apis/application/v6/applications/cli_fixture" {
					t.Error("creator lookup did not address the new application")
				}
				w.WriteHeader(tc.status)
				if _, err := io.WriteString(w, tc.body); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			sdk := (sdkFactory{baseURL: server.URL, client: server.Client()}).open("cli_fixture", fakeSecret)
			if id, err := sdk.applicationCreator(context.Background()); id != "" || err == nil || err.Error() != tc.want {
				t.Fatal("creator lookup did not return safe diagnostics")
			}
		})
	}
}
