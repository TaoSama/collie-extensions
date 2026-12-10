package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func renderedMarkdownContent(t *testing.T, markdown string) string {
	t.Helper()
	p, err := renderMarkdownCardV2(markdown)
	if err != nil {
		t.Fatal(err)
	}
	var card struct {
		Body struct {
			Elements []cardElement `json:"elements"`
		} `json:"body"`
	}
	if err := json.Unmarshal([]byte(p.content), &card); err != nil {
		t.Fatal(err)
	}
	if len(card.Body.Elements) != 1 || card.Body.Elements[0].Tag != "markdown" {
		t.Fatalf("want one markdown element, got %s", p.content)
	}
	return card.Body.Elements[0].Content
}

func TestExternalImagesDowngradedToLinks(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"https", "![截图](https://example.com/a.png)", "[截图](https://example.com/a.png)"},
		{"http", "![图](http://example.com/b.jpg)", "[图](http://example.com/b.jpg)"},
		{
			"double quoted title",
			`![a](https://example.com/a.png "标题")`,
			`[a](https://example.com/a.png "标题")`,
		},
		{
			"single quoted title",
			`![a](https://example.com/a.png '标题')`,
			`[a](https://example.com/a.png '标题')`,
		},
		{
			"multiple images",
			"![a](https://x/1.png) and ![b](http://y/2.png)",
			"[a](https://x/1.png) and [b](http://y/2.png)",
		},
		{"ordinary link untouched", "[文档](https://example.com/doc)", "[文档](https://example.com/doc)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := renderedMarkdownContent(t, tc.in)
			if got != tc.want {
				t.Fatalf("content = %q, want %q", got, tc.want)
			}
			if strings.Contains(got, "![") {
				t.Fatalf("rewritten content still contains image syntax: %q", got)
			}
		})
	}
}

func TestExternalImageCardHasNoImageMarkup(t *testing.T) {
	for _, markdown := range []string{
		"![a](https://example.com/a.png)",
		"![b](http://example.com/b.png)",
	} {
		got := renderedMarkdownContent(t, markdown)
		if strings.Contains(got, "![") {
			t.Fatalf("external image was not downgraded: %q", got)
		}
	}
}

func TestImgKeyImagePreserved(t *testing.T) {
	markdown := "![image](img_v3_0000abcdef1234567890)"
	got := renderedMarkdownContent(t, markdown)
	if got != markdown {
		t.Fatalf("img_key image changed:\n got %q\nwant %q", got, markdown)
	}
}

func TestFencedCodeBlockImagesPreserved(t *testing.T) {
	markdown := "```go\n![code](https://example.com/inside.png)\n```"
	got := renderedMarkdownContent(t, markdown)
	if got != markdown {
		t.Fatalf("fenced code block changed:\n got %q\nwant %q", got, markdown)
	}

	tilde := "~~~\n![code](https://example.com/tilde.png)\n~~~"
	if got := renderedMarkdownContent(t, tilde); got != tilde {
		t.Fatalf("tilde fence changed:\n got %q\nwant %q", got, tilde)
	}
}

func TestInlineCodeImagesPreserved(t *testing.T) {
	markdown := "调用 `![x](https://example.com/a.png)` 即可"
	got := renderedMarkdownContent(t, markdown)
	if got != markdown {
		t.Fatalf("inline code changed:\n got %q\nwant %q", got, markdown)
	}

	mixed := "![real](https://example.com/real.png) 与 `![fake](https://example.com/fake.png)`"
	want := "[real](https://example.com/real.png) 与 `![fake](https://example.com/fake.png)`"
	if got := renderedMarkdownContent(t, mixed); got != want {
		t.Fatalf("mixed inline code:\n got %q\nwant %q", got, want)
	}
}

func TestMixedProseImageAndFencedImage(t *testing.T) {
	markdown := "前文 ![before](https://example.com/before.png)。\n\n```sh\ncurl https://example.com\n![code](https://example.com/code.png)\n```\n\n后文 ![after](http://example.com/after.png)。"
	want := "前文 [before](https://example.com/before.png)。\n\n```sh\ncurl https://example.com\n![code](https://example.com/code.png)\n```\n\n后文 [after](http://example.com/after.png)。"
	got := renderedMarkdownContent(t, markdown)
	if got != want {
		t.Fatalf("mixed content mismatch:\n got %q\nwant %q", got, want)
	}
	if !strings.Contains(got, "![code](https://example.com/code.png)") {
		t.Fatalf("code-block image must remain: %q", got)
	}
}

func TestNeutralizeHandlesUnclosedFenceAndBackticks(t *testing.T) {
	// An unclosed fence treats the remainder as code.
	unclosed := "```\n![still-code](https://example.com/x.png)"
	if got := neutralizeExternalImages(unclosed); got != unclosed {
		t.Fatalf("unclosed fence changed: %q", got)
	}

	// Doubled-backtick code span can contain single backticks.
	doubled := "``use `![x](https://example.com/x.png)` here``"
	if got := neutralizeExternalImages(doubled); got != doubled {
		t.Fatalf("doubled code span changed: %q", got)
	}
}

func TestSingleLineBacktickFenceDoesNotLockScanner(t *testing.T) {
	// CommonMark: a backtick fence info string cannot contain a backtick, so
	// "```code```" is inline code rather than a fence opener. The next line's
	// external image must still be downgraded.
	markdown := "```code```\n![x](https://example.com/x.png)"
	want := "```code```\n[x](https://example.com/x.png)"
	if got := renderedMarkdownContent(t, markdown); got != want {
		t.Fatalf("single-line backtick fence locked the scanner:\n got %q\nwant %q", got, want)
	}

	// Tilde fences have no info-string backtick restriction, so a backtick in
	// the info string still opens a fence that protects its contents.
	tilde := "~~~ `info`\n![x](https://example.com/x.png)\n~~~"
	if got := renderedMarkdownContent(t, tilde); got != tilde {
		t.Fatalf("tilde fence with backtick in info string changed:\n got %q\nwant %q", got, tilde)
	}
}

func TestUnmatchedBacktickRunKeepsScanningLine(t *testing.T) {
	// An unmatched doubled backtick run is literal text; the later valid
	// single-backtick span stays protected while the image outside it is
	// still downgraded.
	markdown := "``前缀 `![x](https://example.com/a.png)` 后文 ![y](https://example.com/b.png)"
	want := "``前缀 `![x](https://example.com/a.png)` 后文 [y](https://example.com/b.png)"
	if got := renderedMarkdownContent(t, markdown); got != want {
		t.Fatalf("unmatched backtick run broke later code span handling:\n got %q\nwant %q", got, want)
	}
}

func TestUppercaseSchemeImageDowngraded(t *testing.T) {
	markdown := "![A](HTTPS://example.com/a.png) and ![B](HTTP://example.com/b.png)"
	want := "[A](HTTPS://example.com/a.png) and [B](HTTP://example.com/b.png)"
	if got := renderedMarkdownContent(t, markdown); got != want {
		t.Fatalf("uppercase scheme not downgraded:\n got %q\nwant %q", got, want)
	}
}
