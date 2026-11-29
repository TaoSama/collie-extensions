package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"net/http"
	"strings"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkapp "github.com/larksuite/oapi-sdk-go/v3/service/application/v7"
)

const (
	maxProfileAvatarBytes  = 2 << 20
	minProfileAvatarPixels = 240
)

type botProfileUpdate struct {
	Name   string `json:"name"`
	Avatar []byte `json:"avatar"`
}

type botProfileEditor interface {
	updateProfile(context.Context, botProfileUpdate) *rpcError
}

func (b *bot) updateBotProfile(ctx context.Context, req botProfileUpdate) *rpcError {
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" && len(req.Avatar) == 0 {
		return failure("invalid_params", "请填写机器人名称或选择头像")
	}
	if !validBotName(req.Name) {
		return failure("invalid_params", "机器人名称最多 64 个字符")
	}
	if len(req.Avatar) != 0 {
		if len(req.Avatar) > maxProfileAvatarBytes {
			return failure("invalid_params", "头像不能超过 2 MiB")
		}
		imageConfig, format, err := image.DecodeConfig(bytes.NewReader(req.Avatar))
		if err != nil || (format != "jpeg" && format != "png") ||
			imageConfig.Width <= minProfileAvatarPixels || imageConfig.Height <= minProfileAvatarPixels {
			return failure("invalid_params", "请选择宽高均大于 240 像素的 PNG 或 JPEG 图片")
		}
	}
	if !b.control.TryLock() {
		return failure("not_ready", "接入操作进行中")
	}
	defer b.control.Unlock()
	active := b.current()
	if active == nil {
		return failure("not_signed_in", "请先登录飞书机器人")
	}
	if active.RegisteredApp || active.RegisteredOwner {
		return failure("not_supported", "扫码创建的应用请在飞书侧查看可用的资料编辑入口")
	}
	editor, ok := active.endpoint.api.(botProfileEditor)
	if !ok {
		return failure("not_supported", "当前机器人不支持更新资料")
	}
	return editor.updateProfile(ctx, req)
}

func (sdk *sdkBot) updateProfile(ctx context.Context, req botProfileUpdate) *rpcError {
	token, err := sdk.tenantToken(ctx)
	if err != nil {
		return failure("platform_error", "无法获取飞书应用访问凭证")
	}
	auth := larkcore.WithTenantAccessToken(token)
	application := larkapp.New(sdk.config)
	body := &larkapp.PatchApplicationBaseReqBody{}
	if req.Name != "" {
		locale := "zh_cn"
		body.I18ns = []*larkapp.AppI18nInfo{{I18nKey: &locale, Name: &req.Name}}
	}
	if len(req.Avatar) != 0 {
		upload, err := application.AppAvatarUpload.Create(ctx,
			larkapp.NewCreateAppAvatarUploadReqBuilder().Body(&larkapp.CreateAppAvatarUploadReqBody{
				Avatar: bytes.NewReader(req.Avatar),
			}).Build(), auth)
		if err != nil || upload == nil {
			return profileFailure("上传应用头像失败", 0)
		}
		code, ok := appProfileResult(upload.ApiResp)
		if !ok || upload.Data == nil || upload.Data.Url == nil || !validAvatarURL(*upload.Data.Url) {
			return profileFailure("上传应用头像失败", code)
		}
		body.AvatarUrl = upload.Data.Url
	}
	patched, err := application.ApplicationBase.Patch(ctx,
		larkapp.NewPatchApplicationBaseReqBuilder().AppId(sdk.config.AppId).Body(body).Build(), auth)
	if err != nil || patched == nil {
		return profileFailure("更新应用资料失败", 0)
	}
	if code, ok := appProfileResult(patched.ApiResp); !ok {
		return profileFailure("更新应用资料失败", code)
	}
	return nil
}

func appProfileResult(response *larkcore.ApiResp) (int, bool) {
	var payload struct {
		Code *int `json:"code"`
	}
	if response == nil || json.Unmarshal(response.RawBody, &payload) != nil || payload.Code == nil {
		return 0, false
	}
	return *payload.Code, response.StatusCode == http.StatusOK && *payload.Code == 0
}

func profileFailure(message string, code int) *rpcError {
	switch code {
	case 210005, 210021:
		return failure("not_supported", "此应用的创建渠道不支持通过接口更新资料")
	case 210010:
		return failure("not_ready", "应用正在审核，请在审核后重试")
	case 210006, 210007, 99991672, 99991679:
		return failure("platform_error", "请核对应用的「修改应用信息」权限及发布状态")
	case 0:
		return failure("platform_error", message)
	default:
		return failure("platform_error", fmt.Sprintf("%s（飞书错误码 %d）", message, code))
	}
}
