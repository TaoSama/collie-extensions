package main

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/url"
	"unicode"
	"unicode/utf8"

	larkregistration "github.com/larksuite/oapi-sdk-go/v3/scene/registration"
)

const maxBotName = 64

func validBotName(name string) bool {
	return utf8.ValidString(name) && utf8.RuneCountInString(name) <= maxBotName &&
		!containsControl(name)
}

func containsControl(value string) bool {
	for _, r := range value {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}

func validAvatarURL(value string) bool {
	u, err := url.Parse(value)
	return len(value) <= 512 && err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil
}

func registrationLink(raw, userCode, name, avatar string) (string, error) {
	if raw == "" {
		raw = registrationPage
	}
	link, err := url.Parse(raw)
	if err != nil || link.Scheme != "https" || link.Host != "open.feishu.cn" || link.User != nil ||
		(link.Path != "/page/launcher" && link.Path != "/page/cli") || link.Fragment != "" {
		return "", errors.New("unexpected Feishu verification URL")
	}
	q := link.Query()
	if code := q.Get("user_code"); code != "" && code != userCode {
		return "", errors.New("verification URL has a different user code")
	}

	// Keep the platform's base template and add the permissions that the
	// connector needs. The confirmation page requests them from the user.
	addons := larkregistration.AppAddons{
		Scopes: larkregistration.AppAddonsScopes{Tenant: []string{
			"application:application:self_manage",
			"im:message:send_as_bot",
			"im:message.p2p_msg:readonly",
			"im:message.group_at_msg:readonly",
			"im:chat:read",
			"im:resource",
			"contact:contact.base:readonly",
			"contact:user.base:readonly",
		}},
		Events: larkregistration.AppAddonsEvents{Items: larkregistration.AppAddonsEventItems{
			Tenant: []string{"im.message.receive_v1"},
		}},
		Callbacks: larkregistration.AppAddonsCallbacks{Items: []string{"card.action.trigger"}},
	}
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	encodeErr := json.NewEncoder(gz).Encode(addons)
	if err := errors.Join(encodeErr, gz.Close()); err != nil {
		return "", err
	}
	q.Set("user_code", userCode)
	q.Set("from", "sdk")
	q.Set("tp", "sdk")
	q.Set("source", "go-sdk/collie")
	q.Set("createOnly", "true")
	q.Set("addons", base64.RawURLEncoding.EncodeToString(compressed.Bytes()))
	if name != "" {
		q.Set("name", name)
	}
	if avatar != "" {
		q.Set("avatar", avatar)
	}
	link.RawQuery = q.Encode()
	return link.String(), nil
}
