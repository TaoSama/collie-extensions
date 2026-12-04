package main

import (
	"testing"
	"time"
)

func TestPairingExpiryWakesForDeadlineAndQRRecovery(t *testing.T) {
	b := fixtureBot(t, t.TempDir(), "", nil, &fixtureHost{}, &fixturePlatform{})
	defer b.close()

	if deadline := b.pairingDeadline(); !deadline.IsZero() {
		t.Fatalf("idle pairing has a deadline: %v", deadline)
	}
	startRegisteredOwner(t, b)
	shorten := func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.setPairingExpiryLocked(b.pairing, time.Now().Add(20*time.Millisecond))
	}
	b.control.Lock()
	shorten()
	time.Sleep(40 * time.Millisecond)
	b.control.Unlock()

	await := func(description string, ready func() bool) {
		t.Helper()
		// A scheduled expiry must happen within the old two-second interval.
		timeout := time.NewTimer(time.Second)
		defer timeout.Stop()
		probe := time.NewTicker(time.Millisecond)
		defer probe.Stop()
		for !ready() {
			select {
			case <-timeout.C:
				t.Fatalf("timed out waiting for %s", description)
			case <-probe.C:
			}
		}
	}
	await("QR fallback", func() bool {
		b.mu.RLock()
		defer b.mu.RUnlock()
		p := b.pairing
		return p != nil && p.registration == nil && p.fallback != "" && time.Until(p.expires) > time.Minute
	})
	shorten()
	await("manual pairing cleanup", func() bool { return b.pairingDeadline().IsZero() })
}
