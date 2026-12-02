package main

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"os"
	"testing"
	"time"
)

func TestNDJSONHandshakeAndNestedSecretsRPC(t *testing.T) {
	manifestJSON, err := os.ReadFile("collie-extension.json")
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(manifestJSON, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.Version == "" {
		t.Fatal("manifest has no version")
	}

	hostSide, program := net.Pipe()
	deadline := time.Now().Add(5 * time.Second)
	if err := hostSide.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := program.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	w := newWire(program)
	b := newBotManager(w, &fixturePlatform{})
	done := make(chan error, 1)
	go func() {
		done <- w.serve(context.Background(), program, b.handle)
		b.close()
		close(done)
	}()
	t.Cleanup(func() {
		if err := hostSide.Close(); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
		for range done {
		}
		if err := program.Close(); err != nil {
			t.Error(err)
		}
	})
	out := json.NewEncoder(hostSide)
	in := bufio.NewReader(hostSide)
	write := func(f frame) {
		t.Helper()
		if err := out.Encode(f); err != nil {
			t.Fatal(err)
		}
	}
	read := func() (string, frame) {
		t.Helper()
		raw, err := in.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		var f frame
		if err := json.Unmarshal([]byte(raw), &f); err != nil {
			t.Fatalf("non-protocol output: %v", err)
		}
		return raw, f
	}
	write(frame{ID: "h1", Method: "ping"})
	raw, f := read()
	if f.Error == nil || f.Error.Code != "not_initialized" {
		t.Fatalf("unexpected pre-initialize reply: %s", raw)
	}
	write(frame{ID: "h2", Method: "initialize", Params: json.RawMessage(`{"protocol":2}`)})
	raw, f = read()
	if f.Error == nil || f.Error.Code != "wrong_protocol" {
		t.Fatalf("unexpected wrong-protocol reply: %s", raw)
	}
	params, err := json.Marshal(map[string]any{
		"protocol":  1,
		"hub":       map[string]any{"name": "collie", "version": "fixture", "capabilities": []string{capDecision}},
		"extension": map[string]any{"id": extensionID, "version": "host-fixture", "data_dir": t.TempDir()},
		"config":    map[string]string{"app_id": "cli_fixture"},
	})
	if err != nil {
		t.Fatal(err)
	}
	write(frame{ID: "h3", Method: "initialize", Params: params})
	waitForPending := map[string]bool{"h3": false, "p1": false}
	for !waitForPending["h3"] || !waitForPending["p1"] {
		raw, f := read()
		switch f.ID {
		case "h3":
			if raw != "{\"id\":\"h3\",\"result\":{\"protocol\":1,\"id\":\"lark-bot\",\"version\":\""+manifest.Version+"\"}}\n" {
				t.Fatalf("unexpected initialize result: %s", raw)
			}
		case "p1":
			if raw != "{\"id\":\"p1\",\"method\":\"connector.secrets.load\",\"params\":{\"contribution\":\"lark-bot\"}}\n" {
				t.Fatalf("unexpected secrets call: %s", raw)
			}
		default:
			t.Fatalf("unexpected initialize frame: %s", raw)
		}
		waitForPending[f.ID] = true
	}
	write(frame{ID: "p1", Result: json.RawMessage("{}")})
	write(frame{ID: "h4", Method: "ping"})
	write(frame{ID: "h5", Method: "connector.status", Params: json.RawMessage(`{"contribution":"lark-bot"}`)})
	pending := map[string]string{
		"h4": "{\"id\":\"h4\",\"result\":{}}\n",
		"h5": "{\"id\":\"h5\",\"result\":{\"state\":\"not_signed_in\"}}\n",
	}
	for len(pending) > 0 {
		raw, f := read()
		if f.Event == "connector.changed" {
			continue
		}
		if want := pending[f.ID]; want == "" || (raw != want && f.ID != "h5") {
			t.Fatalf("unexpected status or health frame: %s", raw)
		}
		if f.ID == "h5" {
			var st status
			if err := json.Unmarshal(f.Result, &st); err != nil || st.State != "not_signed_in" || st.Binding != nil {
				t.Fatalf("unexpected status: %s", raw)
			}
		}
		delete(pending, f.ID)
	}
}
