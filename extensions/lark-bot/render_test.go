package main

import (
	"encoding/json"
	"testing"
)

func TestRenderMarkdownCardV2PreservesMarkdown(t *testing.T) {
	markdown := "# 标题\n\n> 引用\n\n```go\nfmt.Println(\"ok\")\n```\n\n| 名称 | 状态 |\n| :--- | :--- |\n| 构建 | 通过 |"
	p, err := renderMarkdownCardV2(markdown)
	if err != nil {
		t.Fatal(err)
	}
	if p.kind != "interactive" {
		t.Fatalf("unexpected payload kind: %s", p.kind)
	}
	var card struct {
		Schema string `json:"schema"`
		Config struct {
			UpdateMulti bool   `json:"update_multi"`
			WidthMode   string `json:"width_mode"`
		} `json:"config"`
		Body struct {
			Elements []cardElement `json:"elements"`
		} `json:"body"`
		LegacyElements json.RawMessage `json:"elements"`
	}
	if err := json.Unmarshal([]byte(p.content), &card); err != nil {
		t.Fatal(err)
	}
	if card.Schema != "2.0" || !card.Config.UpdateMulti || card.Config.WidthMode != "fill" || card.LegacyElements != nil {
		t.Fatalf("unexpected Card 2.0 envelope: %s", p.content)
	}
	if len(card.Body.Elements) != 1 || card.Body.Elements[0].Tag != "markdown" || card.Body.Elements[0].Content != markdown {
		t.Fatalf("Markdown was not preserved: %s", p.content)
	}
}

func TestRenderDecisionCardKeepsV1Layout(t *testing.T) {
	options := []button{{Tag: "button", Text: displayText{Tag: "plain_text", Content: "同意"}, Type: "default"}}
	p, err := renderCard("请确认", options, "已处理")
	if err != nil {
		t.Fatal(err)
	}
	var card struct {
		Schema string          `json:"schema"`
		Body   json.RawMessage `json:"body"`
		Config struct {
			UpdateMulti bool `json:"update_multi"`
		} `json:"config"`
		Elements []cardElement `json:"elements"`
	}
	if err := json.Unmarshal([]byte(p.content), &card); err != nil {
		t.Fatal(err)
	}
	if card.Schema != "" || card.Body != nil || !card.Config.UpdateMulti || len(card.Elements) != 3 {
		t.Fatalf("decision card changed its Card 1.0 envelope: %s", p.content)
	}
	if card.Elements[0].Content != "请确认" || card.Elements[1].Content != "已处理" ||
		card.Elements[2].Tag != "action" || len(card.Elements[2].Actions) != 1 || card.Elements[2].Actions[0].Text.Content != "同意" {
		t.Fatalf("decision text, footer, or action was lost: %s", p.content)
	}
}
