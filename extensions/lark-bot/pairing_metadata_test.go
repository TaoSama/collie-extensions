package main

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type pairingMetadataPlatform struct {
	*fixturePlatform
	connected chan func(bool)
	reads     atomic.Int32
}

func (p *pairingMetadataPlatform) open(string, string) platform { return p }

func (p *pairingMetadataPlatform) botInfo(context.Context) (botInfo, error) {
	name := "Initial profile"
	if p.reads.Add(1) > 1 {
		name = "Refreshed profile"
	}
	return botInfo{OpenID: "ou_robot", Name: name}, nil
}

func (p *pairingMetadataPlatform) listen(ctx context.Context, _ func(*larkim.P2MessageReceiveV1) error,
	_ func(*callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error), online func(bool)) {
	p.connected <- online
	<-ctx.Done()
}

func TestRegisteredPairingReusesProfileOnFirstConnection(t *testing.T) {
	p := &pairingMetadataPlatform{fixturePlatform: &fixturePlatform{creator: "ou_owner"}, connected: make(chan func(bool), 1)}
	b := newBot(&fixtureHost{}, p)
	t.Cleanup(b.close)
	initializeFixture(t, b, t.TempDir(), "", nil)
	poll := startRegisteredOwner(t, b)
	step, err := b.login(t.Context(), poll)
	if err != nil || !step.Done {
		t.Fatalf("pairing did not complete: %+v %v", step, err)
	}
	waitFor(t, func() bool { return len(p.connected) != 0 })
	online := <-p.connected
	online(true)
	b.mu.RLock()
	name := b.metadata.Name
	b.mu.RUnlock()
	if name != "Initial profile" || !b.current().endpoint.online.Load() {
		t.Fatalf("first connection did not use the verified profile: %q", name)
	}

	online(false)
	online(true)
	waitFor(t, func() bool {
		b.mu.RLock()
		defer b.mu.RUnlock()
		return b.metadata.Name == "Refreshed profile"
	})
	b.cancel()
	b.bg.Wait()
	if reads := p.reads.Load(); reads != 2 {
		t.Fatalf("profile reads = %d, want one during verification and one on reconnect", reads)
	}
}
