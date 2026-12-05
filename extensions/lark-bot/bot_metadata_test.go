package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

type delayedMetadataPlatform struct {
	*fixturePlatform
	reads                      atomic.Int32
	staleStarted, releaseStale chan struct{}
}

func (p *delayedMetadataPlatform) botInfo(ctx context.Context) (botInfo, error) {
	if p.reads.Add(1) == 1 {
		close(p.staleStarted)
		select {
		case <-p.releaseStale:
		case <-ctx.Done():
			return botInfo{}, ctx.Err()
		}
		return botInfo{OpenID: "ou_robot", Name: "Old profile"}, nil
	}
	return botInfo{OpenID: "ou_robot", Name: "Updated profile"}, nil
}

func (*delayedMetadataPlatform) updateProfile(context.Context, botProfileUpdate) *rpcError {
	return nil
}

func TestReconnectCannotOverwriteUpdatedBotProfile(t *testing.T) {
	p := &delayedMetadataPlatform{
		fixturePlatform: &fixturePlatform{},
		staleStarted:    make(chan struct{}), releaseStale: make(chan struct{}),
	}
	b := newBot(&fixtureHost{}, nil)
	t.Cleanup(b.close)
	var err error
	b.store, err = openStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ep := b.createEndpoint("cli_fixture", p)
	b.installLocked(credentials{AppID: ep.appID, BotID: "ou_robot"}, ep)
	ep.online.Store(true)
	b.connectionChanged(ep, false)
	b.connectionChanged(ep, true)
	select {
	case <-p.staleStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("reconnect did not start metadata refresh")
	}
	if err := b.updateBotProfile(t.Context(), botProfileUpdate{Name: "Updated profile"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		b.mu.RLock()
		defer b.mu.RUnlock()
		return b.metadata.Name == "Updated profile"
	})
	close(p.releaseStale)
	b.bg.Wait()
	if got := b.metadata.Name; got != "Updated profile" {
		t.Fatalf("late reconnect restored stale metadata: %q", got)
	}
}
