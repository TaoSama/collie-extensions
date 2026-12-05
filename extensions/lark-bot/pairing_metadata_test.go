package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type pairingMetadataPlatform struct {
	*fixturePlatform
	connected     chan func(bool)
	reads         atomic.Int32
	initial       botInfo
	beforeRefresh func(context.Context) error
}

func (p *pairingMetadataPlatform) open(app, secret string) platform {
	if secret != fakeSecret {
		return p.fixturePlatform.open(app, secret)
	}
	return p
}

const fixtureBotAvatar = "https://images.feishucdn.com/profile.png"

func (p *pairingMetadataPlatform) botInfo(ctx context.Context) (botInfo, error) {
	if p.reads.Add(1) == 1 {
		return p.initial, nil
	}
	if p.beforeRefresh != nil {
		if err := p.beforeRefresh(ctx); err != nil {
			return botInfo{}, err
		}
	}
	return botInfo{OpenID: "ou_robot", Name: "Refreshed profile", AvatarURL: fixtureBotAvatar}, nil
}

func (p *pairingMetadataPlatform) listen(ctx context.Context, _ func(*larkim.P2MessageReceiveV1) error,
	_ func(*callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error), online func(bool)) {
	p.connected <- online
	<-ctx.Done()
}

func TestRegisteredPairingReusesProfileOnFirstConnection(t *testing.T) {
	p := &pairingMetadataPlatform{
		fixturePlatform: &fixturePlatform{creator: "ou_owner"},
		connected:       make(chan func(bool), 1),
		initial:         botInfo{OpenID: "ou_robot", Name: "Initial profile", AvatarURL: fixtureBotAvatar},
	}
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

func TestPairingRefreshesIncompleteProfileOnFirstConnection(t *testing.T) {
	for _, tc := range []struct {
		name       string
		initial    botInfo
		registered bool
	}{
		{"registered without name", botInfo{OpenID: "ou_robot", AvatarURL: fixtureBotAvatar}, true},
		{"registered without avatar", botInfo{OpenID: "ou_robot", Name: "Initial profile"}, true},
		{"manual already online", botInfo{OpenID: "ou_robot"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &pairingMetadataPlatform{
				fixturePlatform: &fixturePlatform{creator: "ou_owner"},
				connected:       make(chan func(bool), 1),
				initial:         tc.initial,
			}
			b := newBot(&fixtureHost{}, p)
			t.Cleanup(b.close)
			initializeFixture(t, b, t.TempDir(), "", nil)
			if tc.registered {
				step, err := b.login(t.Context(), startRegisteredOwner(t, b))
				if err != nil || !step.Done {
					t.Fatalf("pairing did not complete: %+v %v", step, err)
				}
				waitFor(t, func() bool { return len(p.connected) != 0 })
				(<-p.connected)(true)
			} else {
				proof, ep := pairStart(t, b, "cli_fixture")
				waitFor(t, func() bool { return len(p.connected) != 0 })
				(<-p.connected)(true)
				pairFinish(t, b, proof, ep, "ou_owner", "oc_owner")
			}
			waitFor(t, func() bool {
				b.mu.RLock()
				defer b.mu.RUnlock()
				return b.metadata.Name == "Refreshed profile" && b.metadata.AvatarURL == fixtureBotAvatar
			})
			if reads := p.reads.Load(); reads != 2 {
				t.Fatalf("profile reads = %d, want verification and one refresh", reads)
			}
		})
	}
}

func TestFirstOwnerMessageKeepsPendingProfileRefresh(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	p := &pairingMetadataPlatform{
		fixturePlatform: &fixturePlatform{creator: "ou_owner"},
		connected:       make(chan func(bool), 1),
		initial:         botInfo{OpenID: "ou_robot"},
		beforeRefresh: func(ctx context.Context) error {
			close(started)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	b := newBot(&fixtureHost{}, p)
	t.Cleanup(b.close)
	initializeFixture(t, b, t.TempDir(), "", nil)
	step, err := b.login(t.Context(), startRegisteredOwner(t, b))
	if err != nil || !step.Done {
		t.Fatalf("pairing did not complete: %+v %v", step, err)
	}
	waitFor(t, func() bool { return len(p.connected) != 0 })
	(<-p.connected)(true)
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("first connection did not start metadata refresh")
	}
	a := b.current()
	event := imEvent(a.AppID, "p2p", "oc_owner", "om_owner", "ou_owner", "普通消息", a.PairedAt.Add(time.Second))
	if err := b.onMessage(a.endpoint, event); err != nil {
		t.Fatal(err)
	}
	if b.current().OwnerChat != "oc_owner" {
		t.Fatal("first owner message did not establish the personal route")
	}

	close(release)
	waitFor(t, func() bool {
		b.mu.RLock()
		defer b.mu.RUnlock()
		return b.metadata.Name == "Refreshed profile"
	})
	saved, found, loadErr := getRecord[botMetadata](b.store, bucketMeta, metadataKey)
	if loadErr != nil || !found || saved.Name != "Refreshed profile" || saved.AvatarURL != fixtureBotAvatar {
		t.Fatalf("pending profile refresh was not saved: %+v, found=%v, err=%v", saved, found, loadErr)
	}
}
