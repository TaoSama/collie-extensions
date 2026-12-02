package main

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
)

func TestNDJSONHandshakeReportsManifestVersion(t *testing.T) {
	raw, err := os.ReadFile("collie-extension.json")
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.Version == "" {
		t.Fatal("manifest has no version")
	}

	t.Setenv("PATH", t.TempDir())
	params, err := json.Marshal(map[string]any{
		"protocol":  1,
		"extension": map[string]string{"id": "github", "version": "host-fixture", "data_dir": t.TempDir()},
		"config":    map[string]bool{"review": false},
	})
	if err != nil {
		t.Fatal(err)
	}
	var in, out bytes.Buffer
	if err := json.NewEncoder(&in).Encode(frame{ID: "h1", Method: "initialize", Params: params}); err != nil {
		t.Fatal(err)
	}
	if err := serve(&in, &out); err != nil {
		t.Fatal(err)
	}
	var reply struct {
		ID     string
		Error  *rpcError
		Result struct {
			Protocol int
			ID       string
			Version  string
		}
	}
	if err := json.Unmarshal(out.Bytes(), &reply); err != nil {
		t.Fatal(err)
	}
	if reply.ID != "h1" || reply.Error != nil || reply.Result.Protocol != 1 ||
		reply.Result.ID != "github" || reply.Result.Version != manifest.Version {
		t.Fatalf("initialize reply = %s, want manifest version %q", out.Bytes(), manifest.Version)
	}
}
