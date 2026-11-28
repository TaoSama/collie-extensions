package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"path"
	"strings"
	"unicode"
)

const (
	maxImageBytes = 10_000_000
	maxFileBytes  = 30_000_000
)

type blob struct {
	Name string `json:"name,omitempty"`
	Mime string `json:"mime"`
	Data string `json:"data"`
}

type attachment struct {
	kind string
	name string
	data string
}

func (a attachment) reader() io.Reader {
	return base64.NewDecoder(base64.StdEncoding.Strict(), strings.NewReader(a.data))
}

func mediaPlan(req sendRequest) ([]attachment, *rpcError) {
	var parts []attachment
	for _, blobs := range []struct {
		kind  string
		items []blob
	}{{"image", req.Images}, {"file", req.Files}} {
		for _, blob := range blobs.items {
			media := attachment{kind: blobs.kind, name: attachmentName(blob.Name), data: blob.Data}
			size, err := io.Copy(io.Discard, io.LimitReader(media.reader(), maxFileBytes+1))
			switch {
			case size > maxFileBytes:
				return nil, failure("cannot_send", "附件超过飞书 30 MB 上限，请改用下载链接")
			case err != nil || size == 0:
				return nil, failure("invalid_params", "附件为空或编码无效")
			case size > maxImageBytes || media.kind == "image" && !inlineImage(blob.Mime):
				media.kind = "file"
			}
			parts = append(parts, media)
		}
	}
	return parts, nil
}

func inlineImage(mime string) bool {
	kind, _, _ := strings.Cut(strings.ToLower(mime), ";")
	switch strings.TrimSpace(kind) {
	case "", "image/jpeg", "image/jpg", "image/png", "image/webp", "image/gif", "image/bmp",
		"image/vnd.microsoft.icon", "image/x-icon", "image/tiff", "image/heic":
		return true
	default:
		return false
	}
}

func attachmentName(name string) string {
	name = path.Base(strings.ReplaceAll(name, "\\", "/"))
	name = strings.TrimSpace(strings.Map(func(c rune) rune {
		if unicode.IsControl(c) {
			return -1
		}
		return c
	}, name))
	if name == "" || name == "." || name == ".." || name == "/" {
		return "attachment"
	}
	return name
}

func mediaPayload(kind, key string) (payload, error) {
	if key == "" {
		return payload{}, errors.New("飞书资源凭证为空")
	}
	raw, err := json.Marshal(map[string]string{kind + "_key": key})
	return payload{kind, string(raw)}, err
}
