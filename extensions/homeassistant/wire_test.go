package main

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
)

func TestNDJSONHandshakeReportsManifestVersion(t *testing.T) {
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

	var out bytes.Buffer
	p := newPeer(&out)
	a := newApp(t.Context(), p, t.Log)
	in := bytes.NewBufferString(`{"id":"h1","method":"initialize","params":{"protocol":1,"extension":{"id":"homeassistant","version":"host-fixture"},"config":{"base_url":"file:///example"}}}` + "\n")
	if err := p.serve(t.Context(), in, a); err != nil {
		t.Fatal(err)
	}
	want := `{"id":"h1","result":{"protocol":1,"id":"homeassistant","version":"` + manifest.Version + `"}}` + "\n"
	if out.String() != want {
		t.Fatalf("initialize reply = %q, want %q", out.String(), want)
	}
}
