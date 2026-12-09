package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	bolt "go.etcd.io/bbolt"
)

type sendRecord struct {
	Digest    string    `json:"digest"`
	InFlight  bool      `json:"in_flight,omitempty"`
	Fallback  bool      `json:"fallback,omitempty"`
	Parts     int       `json:"parts,omitempty"`
	MessageID string    `json:"message_id,omitempty"`
	Done      bool      `json:"done,omitempty"`
	Error     *rpcError `json:"error,omitempty"`
	MediaKeys []string  `json:"media_keys,omitempty"`
}

func sendDigest(req sendRequest) (string, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func digest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func (b *bot) reserveSend(ctx context.Context, key string) (func(), bool) {
	for ctx.Err() == nil {
		done := make(chan struct{})
		previous, waiting := b.sends.LoadOrStore(key, done)
		if !waiting {
			return func() {
				b.sends.Delete(key)
				close(done)
			}, true
		}
		select {
		case <-ctx.Done():
		case <-previous.(chan struct{}):
		}
	}
	return nil, false
}

func (b *bot) send(ctx context.Context, req sendRequest) (sendResult, *rpcError) {
	b.mu.RLock()
	a, restoring := b.active, b.restoring
	b.mu.RUnlock()
	if a == nil {
		if restoring {
			return sendResult{}, failure("not_ready", "机器人正在启动")
		}
		return sendResult{}, failure("not_signed_in", "请先完成机器人配对")
	}
	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	stop := context.AfterFunc(a.ctx, cancel)
	defer cancel()
	defer stop()
	release, ok := b.reserveSend(ctx, a.Binding.ID+"/"+req.Ref)
	if !ok {
		return sendResult{}, failure("not_ready", "等待同一发信请求完成")
	}
	defer release()
	chat, err := b.validateRoute(req, a)
	if err != nil {
		return sendResult{}, err
	}
	key, hashErr := sendDigest(req)
	if hashErr != nil {
		return sendResult{}, internalError("无法计算发信请求摘要")
	}
	rec, found, readErr := getRecord[sendRecord](b.store, bucketSends, req.Ref)
	if readErr != nil {
		return sendResult{}, internalError("无法读取发信回执")
	}
	if found && rec.Digest != key {
		return sendResult{}, failure("invalid_params", "同一发信标识对应了不同请求")
	}
	if rec.InFlight {
		return sendResult{}, failure("uncertain", "上次发信结果不明")
	}
	if rec.Error != nil {
		return sendResult{}, rec.Error
	}
	if rec.Done {
		return sendResult{MessageID: rec.MessageID}, nil
	}
	rec.Digest = key
	if req.Decision != nil {
		if !time.Now().Before(req.Decision.ExpiresAt) {
			return sendResult{}, failure("cannot_send", "确认卡已过期")
		}
		return b.sendDecision(ctx, a, chat, req, rec)
	}
	media, mediaErr := mediaPlan(req)
	if mediaErr != nil {
		return sendResult{}, mediaErr
	}
	text := replyText(req)
	if strings.TrimSpace(text) == "" {
		return b.transmit(ctx, a, chat, req, rec, nil, media, nil)
	}
	if !rec.Fallback {
		card, err := renderMarkdownCardV2(text)
		if err != nil {
			return sendResult{}, internalError("无法构建飞书卡片")
		}
		if payloadFits(card, maxCardBody) {
			res, err := b.transmit(ctx, a, chat, req, rec, []payload{card}, media, nil)
			if err == nil || err.Code != "card_rejected" {
				return res, err
			}
		}
		rec.Fallback = true
	}
	parts, partErr := textParts(text)
	if partErr != nil {
		return sendResult{}, internalError("无法构建飞书文本消息")
	}
	return b.transmit(ctx, a, chat, req, rec, parts, media, nil)
}

func (b *bot) validateRoute(req sendRequest, a *session) (string, *rpcError) {
	if len(req.Text)+len(req.Link) > maxReplyBytes || !safeID(req.Ref) ||
		req.ReplyMode != "" {
		return "", failure("cannot_send", "发信参数或附件超出支持范围")
	}
	switch req.Kind {
	case "answer", "progress", "push", "result":
	default:
		return "", failure("invalid_params", "不支持的消息用途")
	}
	gen, chat, ok := strings.Cut(req.Chat, "/")
	if !ok || gen != a.Binding.ID || !platformID(chat, "oc_") {
		return "", failure("cannot_send", "会话不属于当前机器人绑定")
	}
	route, known, err := getRecord[route](b.store, bucketChats, req.Chat)
	if err != nil {
		return "", internalError("无法读取飞书会话归属")
	}
	if !known && chat != a.OwnerChat {
		return "", failure("cannot_send", "未知的飞书会话")
	}
	if req.ReplyTo != "" {
		anchor, found, err := getRecord[inboundReceipt](b.store, bucketSeen, gen+"/"+req.ReplyTo)
		if err != nil {
			return "", internalError("无法读取被回复消息的归属")
		}
		if !found || anchor.Route != req.Chat {
			return "", failure("cannot_send", "被回复消息不属于目标会话")
		}
	}
	hasMedia := len(req.Images)+len(req.Files) != 0
	if hasMedia && (chat != a.OwnerChat || known && route.Kind != "dm" || req.Decision != nil) {
		return "", failure("cannot_send", "附件仅支持发送至绑定私聊")
	}
	if req.Decision != nil {
		card := req.Decision
		if !b.decisions || chat != a.OwnerChat || known && route.Kind != "dm" ||
			req.Kind != "push" || req.ReplyTo == "" || card.ID == "" || card.Ticket != req.Ref ||
			len(card.Options) == 0 || len(card.Options) > maxDecisionOptions || card.ExpiresAt.IsZero() {
			return "", failure("cannot_send", "会话或宿主不支持此确认卡")
		}
		for _, option := range card.Options {
			if strings.TrimSpace(option) == "" || len(option) > 768 {
				return "", failure("cannot_send", "确认卡选项无效")
			}
		}
	} else if !hasMedia && strings.TrimSpace(req.Text+req.Link) == "" {
		return "", failure("invalid_params", "飞书消息正文为空")
	}
	return chat, nil
}

func (b *bot) sendDecision(ctx context.Context, a *session, chat string, req sendRequest, rec sendRecord) (sendResult, *rpcError) {
	var full bool
	if err := b.store.db.View(func(tx *bolt.Tx) error {
		full = tx.Bucket([]byte(bucketClicks)).Stats().KeyN >= maxClicks
		return nil
	}); err != nil {
		return sendResult{}, internalError("无法检查确认卡队列")
	}
	if full {
		return sendResult{}, failure("not_ready", "确认卡队列已满")
	}
	card := cardRecord{BindingID: a.Binding.ID, Chat: req.Chat, Decision: *req.Decision, Text: replyText(req)}
	input, err := renderDecision(a, card)
	if err != nil || !payloadFits(input, maxCardBody) {
		return sendResult{}, failure("cannot_send", "确认卡内容超出飞书大小限制")
	}
	return b.transmit(ctx, a, chat, req, rec, []payload{input}, nil, &card)
}

func (b *bot) transmit(ctx context.Context, a *session, chat string, req sendRequest, rec sendRecord, parts []payload, media []attachment, card *cardRecord) (sendResult, *rpcError) {
	total := len(parts) + len(media)
	for index := rec.Parts; index < total; index++ {
		if ctx.Err() != nil {
			return sendResult{}, failure("not_ready", "发信等待续传")
		}
		var part payload
		if index < len(parts) {
			part = parts[index]
		} else {
			mediaIndex := index - len(parts)
			var err *rpcError
			part, err = b.uploadPart(ctx, a, req.Ref, &rec, media[mediaIndex], mediaIndex)
			if err != nil {
				return sendResult{}, err
			}
		}
		variant := part.kind + "/" + strconv.Itoa(index)
		uuid := digest(extensionID + "/" + a.AppID + "/" + a.Binding.ID + "/" + req.Ref + "/" + variant)[:48]
		rec.InFlight = true
		if err := b.bindingPut(a, bucketSends, req.Ref, rec); err != nil {
			return sendResult{}, internalError("无法预留发信标识")
		}
		callCtx, cancel := context.WithTimeout(ctx, apiTimeout)
		id, sendErr := a.endpoint.api.send(callCtx, chat, req.ReplyTo, uuid, part)
		cancel()
		rec.InFlight = false
		if sendErr != nil {
			switch sendErr.Code {
			case "not_ready":
			case "card_rejected":
				if card != nil || part.kind != "interactive" {
					sendErr = failure("cannot_send", "飞书拒绝消息内容")
					rec.Error = sendErr
				} else {
					rec.Fallback = true
				}
			default:
				rec.Error = sendErr
			}
			if err := b.bindingPut(a, bucketSends, req.Ref, rec); err != nil {
				logFailure("无法保存发信失败状态")
				return sendResult{}, failure("uncertain", "无法确认发信回执")
			}
			return sendResult{}, sendErr
		}
		rec.Parts++
		rec.MessageID = id
		rec.Done = rec.Parts == total
		if rec.Done {
			rec.MediaKeys = nil
		}
		if err := b.bindingWrite(a, func(tx *bolt.Tx) error {
			if card != nil {
				card.MessageID = id
				if err := putRecord(tx, bucketCards, req.Ref, card); err != nil {
					return err
				}
				if err := putRecord(tx, bucketClicks, req.Ref, clickJob{Next: card.Decision.ExpiresAt}); err != nil {
					return err
				}
			}
			return putRecord(tx, bucketSends, req.Ref, rec)
		}); err != nil {
			logFailure("无法保存飞书发信回执")
			return sendResult{}, failure("uncertain", "无法确认发信回执")
		}
	}
	return sendResult{MessageID: rec.MessageID}, nil
}

func (b *bot) uploadPart(ctx context.Context, a *session, ref string, rec *sendRecord, media attachment, index int) (payload, *rpcError) {
	if index >= len(rec.MediaKeys) {
		callCtx, cancel := context.WithTimeout(ctx, apiTimeout)
		key, uploadErr := a.endpoint.api.upload(callCtx, media)
		cancel()
		if uploadErr != nil {
			return payload{}, uploadErr
		}
		rec.MediaKeys = append(rec.MediaKeys, key)
		if err := b.bindingPut(a, bucketSends, ref, rec); err != nil {
			return payload{}, internalError("无法保存飞书附件上传结果")
		}
	}
	part, err := mediaPayload(media.kind, rec.MediaKeys[index])
	if err != nil {
		return payload{}, internalError("无法构建飞书附件消息")
	}
	return part, nil
}
