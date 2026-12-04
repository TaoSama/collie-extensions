package main

import "time"

func (b *bot) setPairingLocked(p *pairing) {
	b.pairing = p
	signal(b.pairingWake)
}

func (b *bot) setPairingExpiryLocked(p *pairing, deadline time.Time) {
	p.expires = deadline
	signal(b.pairingWake)
}

func (b *bot) pairingDeadline() time.Time {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.pairing == nil {
		return time.Time{}
	}
	return b.pairing.expires
}

func (b *bot) watchPairingExpiry() {
	for b.ctx.Err() == nil {
		var timer *time.Timer
		var expiry <-chan time.Time
		if deadline := b.pairingDeadline(); !deadline.IsZero() {
			timer = time.NewTimer(time.Until(deadline))
			expiry = timer.C
		}
		select {
		case <-b.ctx.Done():
		case <-b.pairingWake:
		case <-expiry:
			b.expirePairing()
		}
		if timer != nil {
			timer.Stop()
		}
	}
}
