package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func serveRegistration(t *testing.T, b *bot, respond func(url.Values) (int, any)) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil || r.Method != http.MethodPost {
			t.Errorf("invalid registration request: method=%s err=%v", r.Method, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		status, body := respond(r.Form)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if err := json.NewEncoder(w).Encode(body); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	b.registrar = appRegistrar{endpoint: server.URL, client: server.Client()}
}

func allowRegistrationPoll(b *bot) {
	b.control.Lock()
	defer b.control.Unlock()
	b.pairing.registration.nextPoll = time.Time{}
}
