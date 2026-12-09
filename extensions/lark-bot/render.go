package main

import (
	"encoding/json"
	"net/url"
	"regexp"
	"unicode/utf8"
)

const (
	maxCardBody        = 28_000
	maxTextBody        = 145_000
	maxReplyBytes      = 1 << 20
	maxDecisionOptions = 12
)

var atMarkup = regexp.MustCompile(`(?i)<(/?at)([[:space:]>])`)

type payload struct {
	kind    string
	content string
}

type displayText struct {
	Tag     string `json:"tag"`
	Content string `json:"content"`
}

type button struct {
	Tag   string       `json:"tag"`
	Text  displayText  `json:"text"`
	Type  string       `json:"type"`
	Value *buttonValue `json:"value,omitempty"`
	URL   string       `json:"url,omitempty"`
}

type buttonValue struct {
	Ticket string `json:"ticket"`
	Option string `json:"option"`
}

type cardElement struct {
	Tag     string   `json:"tag"`
	Content string   `json:"content,omitempty"`
	Actions []button `json:"actions,omitempty"`
}

func renderMarkdownCardV2(text string) (payload, error) {
	card := struct {
		Schema string `json:"schema"`
		Config struct {
			UpdateMulti bool   `json:"update_multi"`
			WidthMode   string `json:"width_mode"`
		} `json:"config"`
		Body struct {
			Elements []cardElement `json:"elements"`
		} `json:"body"`
	}{}
	card.Schema = "2.0"
	card.Config.UpdateMulti = true
	card.Config.WidthMode = "fill"
	card.Body.Elements = []cardElement{{Tag: "markdown", Content: text}}
	encoded, err := json.Marshal(card)
	return payload{"interactive", string(encoded)}, err
}

func renderCard(text string, options []button, footer string) (payload, error) {
	card := struct {
		Config struct {
			UpdateMulti bool `json:"update_multi"`
		} `json:"config"`
		Elements []cardElement `json:"elements"`
	}{}
	card.Config.UpdateMulti = true
	if text != "" {
		card.Elements = append(card.Elements, cardElement{Tag: "markdown", Content: text})
	}
	if footer != "" {
		card.Elements = append(card.Elements, cardElement{Tag: "markdown", Content: footer})
	}
	if len(options) > 0 {
		// Keep rows readable even with several or long option labels.
		for _, option := range options {
			card.Elements = append(card.Elements, cardElement{Tag: "action", Actions: []button{option}})
		}
	}
	encoded, err := json.Marshal(card)
	return payload{"interactive", string(encoded)}, err
}

func renderText(text string) (payload, error) {
	raw, err := json.Marshal(struct {
		Text string `json:"text"`
	}{text})
	return payload{"text", string(raw)}, err
}

func payloadFits(p payload, limit int) bool {
	quoted, err := json.Marshal(p.content)
	// Includes room for all other fields in the outer OpenAPI request.
	return err == nil && len(quoted)+1024 <= limit
}

func textParts(text string) ([]payload, error) {
	var parts []payload
	for len(text) > 0 {
		cut := min(len(text), maxTextBody-1024)
		for {
			for cut < len(text) && !utf8.RuneStart(text[cut]) {
				cut--
			}
			part, err := renderText(text[:cut])
			if err != nil {
				return nil, err
			}
			if payloadFits(part, maxTextBody) {
				parts = append(parts, part)
				text = text[cut:]
				break
			}
			cut /= 2
		}
	}
	return parts, nil
}

func decisionLink(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil {
		return ""
	}
	return u.String()
}

func replyText(req sendRequest) string {
	if req.Link != "" {
		return atMarkup.ReplaceAllString(req.Text+"\n\n"+req.Link, "‹${1}${2}")
	}
	return atMarkup.ReplaceAllString(req.Text, "‹${1}${2}")
}
