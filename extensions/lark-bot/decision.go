package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	bolt "go.etcd.io/bbolt"
)

const cardUpdateWindow = 30 * time.Minute

type cardRecord struct {
	BindingID string          `json:"binding_id"`
	Chat      string          `json:"chat"`
	MessageID string          `json:"message_id"`
	Decision  decisionCard    `json:"decision"`
	Text      string          `json:"text,omitempty"`
	Receipt   decisionReceipt `json:"receipt"`
}

type clickJob struct {
	Option   int       `json:"option,omitempty"`
	Attempts int       `json:"attempts,omitempty"`
	Next     time.Time `json:"next"`
	Shown    string    `json:"shown,omitempty"`
}

func signedTicket(a *session, card cardRecord, option string) string {
	mac := hmac.New(sha256.New, []byte(a.CardKey))
	for _, part := range []string{a.AppID, a.Tenant, card.BindingID, card.Chat, a.Binding.Owner, card.Decision.Ticket, option} {
		mac.Write([]byte(part))
		mac.Write([]byte{0})
	}
	return card.Decision.Ticket + "." + hex.EncodeToString(mac.Sum(nil))
}

func renderDecision(a *session, card cardRecord) (payload, error) {
	var buttons []button
	var footer string
	if card.Receipt.State == "" {
		for i, label := range card.Decision.Options {
			option := strconv.Itoa(i + 1)
			buttons = append(buttons, button{
				Tag: "button", Text: displayText{"plain_text", label}, Type: "default",
				Value: &buttonValue{signedTicket(a, card, option), option},
			})
		}
	} else {
		footer = decisionLabel(card.Receipt.State)
		if n := card.Receipt.Option; card.Receipt.State == "resolved" && n > 0 && n <= len(card.Decision.Options) {
			footer += "（选项 " + strconv.Itoa(n) + "）"
		}
	}
	if link := decisionLink(card.Decision.URL); link != "" {
		buttons = append(buttons, button{Tag: "button", Text: displayText{"plain_text", "在 Collie 查看"}, Type: "default", URL: link})
	}
	return renderCard(card.Text, buttons, footer)
}

func decisionLabel(state string) string {
	switch state {
	case "resolved":
		return "已处理"
	case "expired":
		return "确认已过期，请在 Collie 查看"
	case "uncertain":
		return "结果未确认，请在 Collie 查看"
	default:
		return "正在处理，请稍候"
	}
}

func toast(kind, text string) *callback.CardActionTriggerResponse {
	return &callback.CardActionTriggerResponse{Toast: &callback.Toast{Type: kind, Content: text}}
}

func (b *bot) onClick(ep *endpoint, event *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
	denied := toast("warning", "此确认卡无法在当前会话或账号中使用")
	if !b.decisions || event == nil || event.EventV2Base == nil || event.EventV2Base.Header == nil || event.Event == nil {
		return denied, nil
	}
	click := event.Event
	if click.Host != "im_message" || click.Operator == nil || click.Context == nil || click.Action == nil || click.Action.Tag != "button" ||
		len(click.Action.Value) != 2 {
		return denied, nil
	}
	token, _ := click.Action.Value["ticket"].(string)
	value, _ := click.Action.Value["option"].(string)
	ref, _, ok := strings.Cut(token, ".")
	option, convErr := strconv.Atoi(value)
	if !ok || convErr != nil || option < 1 || len(token) > 250 || value != strconv.Itoa(option) || !safeID(ref) {
		return denied, nil
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	a := b.active
	if a == nil || a.OwnerChat == "" || ep != a.endpoint || event.EventV2Base.Header.AppID != a.AppID || event.EventV2Base.Header.TenantKey != a.Tenant ||
		click.Operator.OpenID != a.Binding.Owner || click.Context.OpenChatID != a.OwnerChat ||
		get(click.Operator.TenantKey) != "" && a.OwnerTenant != "" && get(click.Operator.TenantKey) != a.OwnerTenant {
		return denied, nil
	}
	reply := denied
	queued := false
	err := b.store.db.Update(func(tx *bolt.Tx) error {
		card, found, err := readRecord[cardRecord](tx, bucketCards, ref)
		if err != nil || !found {
			return err
		}
		if card.BindingID != a.Binding.ID || card.Chat != a.Binding.ID+"/"+click.Context.OpenChatID ||
			card.MessageID != click.Context.OpenMessageID || option > len(card.Decision.Options) ||
			!hmac.Equal([]byte(token), []byte(signedTicket(a, card, value))) {
			return nil
		}
		if card.Receipt.State != "" && card.Receipt.State != "applying" {
			reply = toast("info", decisionLabel(card.Receipt.State))
			return nil
		}
		pending, _, err := readRecord[clickJob](tx, bucketClicks, ref)
		if err != nil {
			return err
		}
		if pending.Option != 0 {
			reply = toast("info", decisionLabel("applying"))
			return nil
		}
		now := time.Now()
		if !now.Before(card.Decision.ExpiresAt) {
			reply = toast("info", decisionLabel("expired"))
			return nil
		}
		reply = toast("info", decisionLabel("applying"))
		pending.Option, pending.Next = option, now
		queued = true
		return putRecord(tx, bucketClicks, ref, pending)
	})
	if err != nil {
		logFailure("无法保存卡片点击")
		return toast("error", "暂时无法保存确认，请重试"), nil
	}
	if queued {
		signal(b.clickWake)
	}
	return reply, nil
}

func (b *bot) deliverDecisions() {
	a := b.current()
	if a == nil || !b.decisions {
		return
	}
	jobs, err := records[clickJob](b.store, bucketClicks)
	if err != nil {
		logFailure("无法读取确认卡队列")
		return
	}
	for _, entry := range jobs {
		if a.ctx.Err() != nil {
			return
		}
		if time.Now().Before(entry.value.Next) {
			continue
		}
		if err := b.deliverDecision(a, entry.key); err != nil && a.ctx.Err() == nil {
			logFailure("无法处理确认卡队列")
		}
	}
}

func (b *bot) deliverDecision(a *session, ref string) error {
	card, found, err := getRecord[cardRecord](b.store, bucketCards, ref)
	if err != nil {
		return err
	}
	if !found || card.BindingID != a.Binding.ID {
		return b.finishCard(a, ref)
	}
	job, found, err := getRecord[clickJob](b.store, bucketClicks, ref)
	if err != nil || !found || time.Now().Before(job.Next) {
		return err
	}
	if card.Receipt.State == "" || card.Receipt.State == "applying" {
		switch {
		case !time.Now().Before(card.Decision.ExpiresAt) && job.Option == 0:
			card.Receipt = decisionReceipt{State: "expired"}
		case !time.Now().Before(card.Decision.ExpiresAt.Add(cardUpdateWindow)):
			// The host may already have applied a submitted click.
			card.Receipt = decisionReceipt{State: "uncertain"}
		case job.Option > 0:
			req := decisionResponse{contribution{extensionID}, ref, card.Chat, card.MessageID, a.Binding.Owner, job.Option}
			var receipt decisionReceipt
			if err := b.hostCall(a.ctx, "channel.decision.respond", req, &receipt); err != nil {
				if !transient(err) {
					card.Receipt = decisionReceipt{State: "uncertain"}
					break
				}
				return b.reschedule(a, ref, job)
			}
			switch receipt.State {
			case "resolved", "expired", "uncertain", "applying":
				card.Receipt = receipt
			default:
				return errors.New("宿主确认回执无效")
			}
		default:
			return nil
		}
		if err := b.bindingPut(a, bucketCards, ref, card); err != nil {
			return err
		}
	}
	if a.ctx.Err() != nil {
		return a.ctx.Err()
	}
	if card.Receipt.State == "applying" && job.Shown == "applying" {
		return b.reschedule(a, ref, job)
	}
	content, err := renderDecision(a, card)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(a.ctx, apiTimeout)
	defer cancel()
	updateErr := a.endpoint.api.update(ctx, card.MessageID, content)
	if updateErr == nil {
		job.Shown = card.Receipt.State
	}
	if card.Receipt.State == "applying" || updateErr != nil && time.Now().Before(card.Decision.ExpiresAt.Add(cardUpdateWindow)) {
		return b.reschedule(a, ref, job)
	}
	if updateErr != nil {
		logFailure("确认卡更新重试已到期")
	}
	return b.finishCard(a, ref)
}

func (b *bot) reschedule(a *session, ref string, job clickJob) error {
	job.Attempts++
	job.Next = time.Now().Add(time.Second * time.Duration(1<<min(job.Attempts, 5)))
	return b.bindingPut(a, bucketClicks, ref, job)
}

func (b *bot) finishCard(a *session, ref string) error {
	return b.bindingWrite(a, func(tx *bolt.Tx) error {
		if err := tx.Bucket([]byte(bucketClicks)).Delete([]byte(ref)); err != nil {
			return err
		}
		card, found, err := readRecord[cardRecord](tx, bucketCards, ref)
		if err != nil || !found {
			return err
		}
		// Keep only what is needed to authenticate stale clicks and return the result.
		card.Text, card.Decision.URL = "", ""
		for i := range card.Decision.Options {
			card.Decision.Options[i] = ""
		}
		return putRecord(tx, bucketCards, ref, card)
	})
}
