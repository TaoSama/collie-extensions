package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestGitHubDetailBodyLimit(t *testing.T) {
	atLimit := strings.Repeat("a", githubDetailBodyLimit)
	beforeRune := atLimit[:githubDetailBodyLimit-1]
	for _, tc := range []struct {
		name, path, kind, body, want string
		truncated                    bool
	}{
		{"exact limit", "issues/1", "Issue", atLimit, atLimit, false},
		{"multibyte boundary", "issues/1", "Issue", beforeRune + "正文", beforeRune, true},
		{"release notes", "releases/1", "Release", "## Changes", "## Changes", false},
		{"long release", "releases/1", "Release", atLimit + "extra", atLimit, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			item := githubItem{ID: "o/repo/" + tc.path, Repo: "o/repo", Number: 1, Type: tc.kind}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var payload any
				switch r.URL.Path {
				case item.apiPath():
					payload = map[string]string{"body": tc.body}
				case "/repos/o/repo/issues/1/timeline":
					if tc.kind == "Release" {
						t.Error("release should read its notes without an Issue timeline")
					}
					payload = []githubTimelineEvent{}
				default:
					t.Errorf("unexpected GitHub request: %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if err := json.NewEncoder(w).Encode(payload); err != nil {
					t.Errorf("write GitHub fixture: %v", err)
				}
			}))
			defer server.Close()
			client := &githubClient{base: server.URL, http: server.Client()}
			detail, err := githubReadDetail(t.Context(), client, item, "owner")
			if err != nil {
				t.Fatal(err)
			}
			if detail.Body != tc.want || detail.BodyTruncated != tc.truncated || !utf8.ValidString(detail.Body) {
				t.Fatalf("body length = %d, truncated = %t, valid UTF-8 = %t", len(detail.Body), detail.BodyTruncated, utf8.ValidString(detail.Body))
			}
		})
	}
}
