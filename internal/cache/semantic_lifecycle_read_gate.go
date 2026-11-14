package cache

import (
	"context"
	"time"
)

// Unlock first, then broadcast under mu. Readers obtain the current channel
// before trying RLock, so an intervening unlock cannot become a lost wakeup.
func (l *semanticLifecycle) unlockGate() {
	l.gate.Unlock()
	l.mu.Lock()
	if l.gateChanged != nil {
		close(l.gateChanged)
		l.gateChanged = nil
	}
	l.mu.Unlock()
}

func (l *semanticLifecycle) lockReadGate(ctx context.Context, capacity int) bool {
	if ctx.Err() != nil {
		return false
	}
	if l.gate.TryRLock() {
		return true
	}
	l.mu.Lock()
	l.stats.MaintenanceBusy++
	if !l.opts.PublicationWait || capacity <= 0 {
		l.mu.Unlock()
		return false
	}
	if l.readWaiters == nil {
		l.readWaiters = make(chan struct{}, capacity)
	}
	waiters, generation := l.readWaiters, l.generation
	l.mu.Unlock()
	select {
	case waiters <- struct{}{}:
	default:
		l.mu.Lock()
		l.stats.ReadWaitRejected++
		l.mu.Unlock()
		return false
	}
	began := time.Now()
	l.mu.Lock()
	l.stats.ReadWaits++
	l.mu.Unlock()
	defer func() {
		<-waiters
		l.mu.Lock()
		if generation == l.generation {
			l.stats.ReadWaitNS += time.Since(began).Nanoseconds()
		}
		l.mu.Unlock()
	}()
	for {
		if ctx.Err() != nil {
			l.mu.Lock()
			if generation == l.generation {
				l.stats.ReadWaitCanceled++
			}
			l.mu.Unlock()
			return false
		}
		l.mu.Lock()
		if l.gateChanged == nil {
			l.gateChanged = make(chan struct{})
		}
		changed := l.gateChanged
		l.mu.Unlock()
		if l.gate.TryRLock() {
			return true
		}
		select {
		case <-changed:
		case <-ctx.Done():
		}
	}
}
