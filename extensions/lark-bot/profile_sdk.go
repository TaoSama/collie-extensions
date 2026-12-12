package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
)

const (
	chatMemberPageSize     = 100
	feishuPermissionDenied = 99991672
	// maxChatMemberPages bounds pagination for an unexpectedly large roster;
	// names collected so far remain usable.
	maxChatMemberPages = 100
)

// profileError carries only safe classification details for directory calls.
type profileError struct {
	reason  string
	status  int
	code    int
	hasCode bool
}

func (e *profileError) Error() string {
	if e.hasCode {
		return "profile lookup failed: " + e.reason + " (http " + strconv.Itoa(e.status) + ", code " + strconv.Itoa(e.code) + ")"
	}
	if e.status != 0 {
		return "profile lookup failed: " + e.reason + " (http " + strconv.Itoa(e.status) + ")"
	}
	return "profile lookup failed: " + e.reason
}

func isProfilePermissionDenied(err error) bool {
	var pe *profileError
	if errors.As(err, &pe) {
		return pe.status == http.StatusForbidden || pe.hasCode && pe.code == feishuPermissionDenied
	}
	return false
}

func profileCallError(reason string, status int, code *int) *profileError {
	e := &profileError{reason: reason, status: status}
	if code != nil {
		e.code, e.hasCode = *code, true
	}
	return e
}

// profileRequest performs one raw OpenAPI call and normalizes platform errors
// while preserving the HTTP status needed to detect missing scopes (403).
func (sdk *sdkBot) profileRequest(ctx context.Context, apiPath string, pathParams larkcore.PathParams, query larkcore.QueryParams) ([]byte, int, *int, error) {
	token, err := sdk.tenantToken(ctx)
	if err != nil {
		return nil, 0, nil, profileCallError("tenant_token_unavailable", 0, nil)
	}
	// A transport failure leaves resp nil; the normalized profileError is
	// returned to the resolver and cached. Platform rejections such as 403
	// still carry a response with the HTTP status below.
	resp, requestErr := larkcore.Request(ctx, &larkcore.ApiReq{
		HttpMethod:                http.MethodGet,
		ApiPath:                   apiPath,
		PathParams:                pathParams,
		QueryParams:               query,
		SupportedAccessTokenTypes: []larkcore.AccessTokenType{larkcore.AccessTokenTypeTenant},
	}, sdk.config, larkcore.WithTenantAccessToken(token))
	if requestErr != nil && resp == nil {
		return nil, 0, nil, profileCallError("request_transport_failed", 0, nil)
	}
	if resp == nil {
		return nil, 0, nil, profileCallError("request_failed", 0, nil)
	}
	var envelope struct {
		Code *int `json:"code"`
	}
	if decodeErr := json.Unmarshal(resp.RawBody, &envelope); decodeErr != nil {
		// The caller parses the full body; an unavailable code still lets the
		// HTTP status classify the failure.
		return resp.RawBody, resp.StatusCode, nil, nil
	}
	return resp.RawBody, resp.StatusCode, envelope.Code, nil
}

func profilePlatformError(status int, code *int) error {
	if status != http.StatusOK {
		return profileCallError("http_error", status, code)
	}
	return profileCallError("platform_error", status, code)
}

func decodeProfileResponse(raw []byte, status int, code *int, target any) error {
	if status != http.StatusOK || code == nil || *code != 0 {
		return profilePlatformError(status, code)
	}
	if err := json.Unmarshal(raw, target); err != nil {
		return profileCallError("invalid_response", status, code)
	}
	return nil
}

func (sdk *sdkBot) chatProfile(ctx context.Context, chatID string) (chatProfile, error) {
	query := larkcore.QueryParams{}
	query.Set("user_id_type", "open_id")
	raw, status, code, err := sdk.profileRequest(ctx, "/open-apis/im/v1/chats/:chat_id",
		larkcore.PathParams{"chat_id": chatID}, query)
	if err != nil {
		return chatProfile{}, err
	}
	var body struct {
		Data struct {
			Name   *string `json:"name"`
			Avatar *string `json:"avatar"`
		} `json:"data"`
	}
	if err := decodeProfileResponse(raw, status, code, &body); err != nil {
		return chatProfile{}, err
	}
	value := chatProfile{Name: cleanProfileName(get(body.Data.Name)), Avatar: cleanProfileAvatar(get(body.Data.Avatar))}
	if value.Name == "" && value.Avatar == "" {
		return chatProfile{}, profileCallError("empty_profile", status, code)
	}
	return value, nil
}

type contactAvatarInfo struct {
	Avatar72     *string `json:"avatar_72"`
	Avatar240    *string `json:"avatar_240"`
	Avatar640    *string `json:"avatar_640"`
	AvatarOrigin *string `json:"avatar_origin"`
}

func contactAvatar(avatar contactAvatarInfo) string {
	for _, candidate := range []*string{avatar.Avatar240, avatar.Avatar640, avatar.AvatarOrigin, avatar.Avatar72} {
		if url := cleanProfileAvatar(get(candidate)); url != "" {
			return url
		}
	}
	return ""
}

// userProfiles fetches at most 50 open IDs in one directory request. The
// response omits fields the app is not allowed to see; callers fall back to
// the group roster for names without treating empty optional fields as fatal.
func (sdk *sdkBot) userProfiles(ctx context.Context, userIDs []string) (map[string]userProfile, error) {
	if len(userIDs) == 0 {
		return map[string]userProfile{}, nil
	}
	if len(userIDs) > maxBatchUsers {
		return nil, profileCallError("too_many_users", 0, nil)
	}
	query := larkcore.QueryParams{}
	query.Set("user_id_type", "open_id")
	for _, userID := range userIDs {
		query.Add("user_ids", userID)
	}
	raw, status, code, err := sdk.profileRequest(ctx, "/open-apis/contact/v3/users/batch", nil, query)
	if err != nil {
		return nil, err
	}
	var body struct {
		Data struct {
			Items []struct {
				OpenID *string           `json:"open_id"`
				Name   *string           `json:"name"`
				Avatar contactAvatarInfo `json:"avatar"`
			} `json:"items"`
		} `json:"data"`
	}
	if err := decodeProfileResponse(raw, status, code, &body); err != nil {
		return nil, err
	}
	profiles := make(map[string]userProfile, len(body.Data.Items))
	for _, item := range body.Data.Items {
		userID := get(item.OpenID)
		if !platformID(userID, "ou_") {
			continue
		}
		profiles[userID] = userProfile{
			Name:   cleanProfileName(get(item.Name)),
			Avatar: contactAvatar(item.Avatar),
		}
	}
	return profiles, nil
}

// chatMemberNames pages through the roster. It only retains open_id -> name
// pairs; member entries never carry avatars.
func (sdk *sdkBot) chatMemberNames(ctx context.Context, chatID string) (map[string]string, error) {
	names := make(map[string]string)
	pageToken := ""
	for page := 0; page < maxChatMemberPages; page++ {
		query := larkcore.QueryParams{}
		query.Set("member_id_type", "open_id")
		query.Set("page_size", strconv.Itoa(chatMemberPageSize))
		if pageToken != "" {
			query.Set("page_token", pageToken)
		}
		raw, status, code, err := sdk.profileRequest(ctx, "/open-apis/im/v1/chats/:chat_id/members",
			larkcore.PathParams{"chat_id": chatID}, query)
		if err != nil {
			return names, err
		}
		var body struct {
			Data struct {
				Items []struct {
					MemberID *string `json:"member_id"`
					Name     *string `json:"name"`
				} `json:"items"`
				HasMore   *bool   `json:"has_more"`
				PageToken *string `json:"page_token"`
			} `json:"data"`
		}
		if err := decodeProfileResponse(raw, status, code, &body); err != nil {
			return names, err
		}
		for _, member := range body.Data.Items {
			id := get(member.MemberID)
			name := cleanProfileName(get(member.Name))
			if platformID(id, "ou_") && name != "" {
				names[id] = name
			}
		}
		if body.Data.HasMore == nil || !*body.Data.HasMore {
			break
		}
		pageToken = get(body.Data.PageToken)
		if pageToken == "" {
			break
		}
	}
	return names, nil
}
