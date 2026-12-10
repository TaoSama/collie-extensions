package main

import (
	"encoding/json"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxCardBody        = 28_000
	maxTextBody        = 145_000
	maxReplyBytes      = 1 << 20
	maxDecisionOptions = 12
)

var atMarkup = regexp.MustCompile(`(?i)<(/?at)([[:space:]>])`)

// externalImageRe matches Markdown images whose destination is an absolute
// http(s) URL. Card 2.0 parses ![alt](url) as an internal img_key reference
// and rejects external URLs with error 230099, so those embeds are downgraded
// to ordinary links before serialization.
var externalImageRe = regexp.MustCompile(`!\[([^\]]*)\]\(\s*((?i:https?)://[^\s)]+)(\s+(?:"[^"]*"|'[^']*'))?\s*\)`)

// Placeholders mask inline code spans during rewriting. NUL bytes never occur
// in normal Markdown text, so they cannot collide with the surrounding content.
const (
	inlineCodePlaceholderPrefix = "\x00duomu-inline-code-"
	inlineCodePlaceholderSuffix = "\x00"
)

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
	card.Body.Elements = []cardElement{{Tag: "markdown", Content: neutralizeExternalImages(text)}}
	encoded, err := json.Marshal(card)
	return payload{"interactive", string(encoded)}, err
}

// neutralizeExternalImages rewrites external http(s) image embeds into ordinary
// links. Fenced code blocks (``` or ~~~) and inline code spans are preserved
// verbatim; img_key destinations such as img_v3_... do not match the http(s)
// pattern and are left untouched.
func neutralizeExternalImages(text string) string {
	lines := strings.Split(text, "\n")
	inFence := false
	var fenceChar byte
	fenceLen := 0
	for i, line := range lines {
		if char, length, rest, ok := fenceMarker(line); ok {
			switch {
			case !inFence:
				// CommonMark: a backtick fence info string must not contain a
				// backtick; a line like "```code```" is inline code instead, so
				// it must not lock the scanner into a fence until end of input.
				if char == '`' && strings.ContainsRune(rest, '`') {
					lines[i] = neutralizeLine(line)
					continue
				}
				inFence = true
				fenceChar, fenceLen = char, length
			case char == fenceChar && length >= fenceLen && strings.TrimSpace(rest) == "":
				inFence = false
			}
			continue
		}
		if inFence {
			continue
		}
		lines[i] = neutralizeLine(line)
	}
	return strings.Join(lines, "\n")
}

// fenceMarker reports whether line opens or closes a fenced code block. The
// returned rest is the text following the fence run (info string or trailing
// whitespace).
func fenceMarker(line string) (char byte, length int, rest string, ok bool) {
	s := strings.TrimLeft(line, " \t")
	if s == "" {
		return 0, 0, "", false
	}
	char = s[0]
	if char != '`' && char != '~' {
		return 0, 0, "", false
	}
	length = 1
	for length < len(s) && s[length] == char {
		length++
	}
	if length < 3 {
		return 0, 0, "", false
	}
	return char, length, s[length:], true
}

func neutralizeLine(line string) string {
	masked, codes := maskInlineCode(line)
	masked = externalImageRe.ReplaceAllString(masked, `[$1]($2$3)`)
	for i, code := range codes {
		masked = strings.ReplaceAll(masked, inlineCodePlaceholder(i), code)
	}
	return masked
}

func inlineCodePlaceholder(index int) string {
	return inlineCodePlaceholderPrefix + strconv.Itoa(index) + inlineCodePlaceholderSuffix
}

// maskInlineCode replaces every inline code span with a placeholder and
// returns the full original spans, delimiters included, in order. Backtick
// runs are matched by equal length so spans delimited by doubled backticks
// (which may contain single backticks) are handled correctly.
func maskInlineCode(line string) (string, []string) {
	var codes []string
	var masked strings.Builder
	for i := 0; i < len(line); {
		if line[i] != '`' {
			masked.WriteByte(line[i])
			i++
			continue
		}
		openStart := i
		openEnd := i + 1
		for openEnd < len(line) && line[openEnd] == '`' {
			openEnd++
		}
		runLen := openEnd - openStart

		closeStart, closeEnd := -1, -1
		for j := openEnd; j < len(line); {
			if line[j] != '`' {
				j++
				continue
			}
			k := j + 1
			for k < len(line) && line[k] == '`' {
				k++
			}
			if k-j == runLen {
				closeStart, closeEnd = j, k
				break
			}
			j = k
		}
		if closeStart == -1 {
			// An unmatched backtick run is literal text; keep scanning so a
			// later valid code span on the same line is still masked.
			masked.WriteString(line[openStart:openEnd])
			i = openEnd
			continue
		}
		codes = append(codes, line[openStart:closeEnd])
		masked.WriteString(inlineCodePlaceholder(len(codes) - 1))
		i = closeEnd
	}
	return masked.String(), codes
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
