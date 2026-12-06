package mux

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/errors"
)

const warmPingInterval = 5 * time.Second
const warmReplyTimeout = 10 * time.Second

type warmConnection struct {
	mu           sync.Mutex
	ready        chan struct{}
	acknowledged bool
	retained     atomic.Bool
	retired      atomic.Bool
	sequence     uint64
	pending      uint64
	sent         time.Time
}

func (w *ClientWorker) warmReady() bool {
	if w.warm == nil || w.Closed() || w.warm.retired.Load() {
		return false
	}
	w.warm.mu.Lock()
	defer w.warm.mu.Unlock()
	return w.warm.acknowledged && (w.warm.pending == 0 || time.Since(w.warm.sent) < warmReplyTimeout)
}
func (w *ClientWorker) acceptWarmHeartbeat(sequence uint64) {
	if w.warm == nil {
		return
	}
	w.warm.mu.Lock()
	defer w.warm.mu.Unlock()
	if w.warm.pending == 0 || sequence != w.warm.pending {
		return
	}
	w.warm.pending = 0
	if !w.warm.acknowledged {
		w.warm.acknowledged = true
		close(w.warm.ready)
		errors.LogInfo(context.Background(), "warm mux ready")
	}
}
func (w *ClientWorker) checkWarmHealth(now time.Time) {
	if w.warm.retired.Load() {
		if w.ActiveConnections() == 0 {
			w.Close()
		}
		return
	}
	w.warm.mu.Lock()
	expired := w.warm.pending != 0 && now.Sub(w.warm.sent) >= warmReplyTimeout
	w.warm.mu.Unlock()
	if expired {
		w.warm.retired.Store(true)
		errors.LogInfo(context.Background(), "warm mux heartbeat timed out; draining active sessions")
		if w.ActiveConnections() == 0 {
			w.Close()
		}
	}
}
func (w *ClientWorker) sendWarmHeartbeat() {
	if w.warm.retired.Load() {
		return
	}
	w.warm.mu.Lock()
	if w.warm.pending != 0 {
		w.warm.mu.Unlock()
		return
	}
	w.warm.sequence++
	w.warm.pending = w.warm.sequence
	w.warm.sent = time.Now()
	sequence := w.warm.pending
	w.warm.mu.Unlock()
	if err := writeWarmHeartbeat(w.link.Writer, sequence); err != nil {
		w.Close()
	}
}
func (w *ClientWorker) runWarmHeartbeat() {
	// The watchdog must remain independent of a blocked physical write.
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-w.done.Wait():
				return
			case now := <-ticker.C:
				w.checkWarmHealth(now)
			}
		}
	}()
	w.sendWarmHeartbeat()
	ticker := time.NewTicker(warmPingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-w.done.Wait():
			return
		case <-ticker.C:
			w.sendWarmHeartbeat()
		}
	}
}

// WarmWorkerPicker keeps a small reserve of authenticated Mux carriers.
// Business streams are never replayed or migrated between carriers.
type WarmWorkerPicker struct {
	factory     ClientWorkerFactory
	reserve     int
	mu          sync.Mutex
	workers     []*ClientWorker
	changed     chan struct{}
	wake        chan struct{}
	stop        chan struct{}
	started     bool
	closed      bool
	retryDelay  time.Duration
	nextAttempt time.Time
}

func NewWarmWorkerPicker(factory ClientWorkerFactory, reserve int) *WarmWorkerPicker {
	return &WarmWorkerPicker{factory: factory, reserve: reserve, changed: make(chan struct{}), wake: make(chan struct{}, 1), stop: make(chan struct{})}
}
func (p *WarmWorkerPicker) Start() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return io.ErrClosedPipe
	}
	if !p.started {
		p.started = true
		go p.run()
	}
	return nil
}
func (p *WarmWorkerPicker) notifyLocked() {
	if p.closed {
		return
	}
	close(p.changed)
	p.changed = make(chan struct{})
	select {
	case p.wake <- struct{}{}:
	default:
	}
}
func (p *WarmWorkerPicker) PickAvailable() (*ClientWorker, error) {
	return p.PickAvailableContext(context.Background())
}
func (p *WarmWorkerPicker) PickAvailableContext(ctx context.Context) (*ClientWorker, error) {
	ctx, cancel := context.WithTimeout(ctx, warmReplyTimeout+time.Second)
	defer cancel()
	if err := p.Start(); err != nil {
		return nil, err
	}
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, io.ErrClosedPipe
		}
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return nil, err
		}
		var selected *ClientWorker
		for _, w := range p.workers {
			if !w.IsFull() && w.warmReady() {
				if selected == nil || w.ActiveConnections() < selected.ActiveConnections() {
					selected = w
				}
			}
		}
		if selected != nil {
			p.mu.Unlock()
			return selected, nil
		}
		changed := p.changed
		select {
		case p.wake <- struct{}{}:
		default:
		}
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}
func (p *WarmWorkerPicker) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	close(p.stop)
	close(p.changed)
	workers := append([]*ClientWorker(nil), p.workers...)
	p.mu.Unlock()
	for _, w := range workers {
		w.Close()
	}
	return nil
}
func (p *WarmWorkerPicker) watch(w *ClientWorker) {
	confirmed := false
	select {
	case <-w.warm.ready:
		confirmed = true
		p.mu.Lock()
		p.retryDelay = 0
		p.nextAttempt = time.Time{}
		p.notifyLocked()
		p.mu.Unlock()
		<-w.WaitClosed()
	case <-w.WaitClosed():
	}
	p.mu.Lock()
	if !confirmed && !p.closed {
		if p.retryDelay == 0 {
			p.retryDelay = time.Second
		} else {
			p.retryDelay = min(2*p.retryDelay, 30*time.Second)
		}
		p.nextAttempt = time.Now().Add(p.retryDelay)
	}
	p.notifyLocked()
	p.mu.Unlock()
}
func (p *WarmWorkerPicker) replenish() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	active := p.workers[:0]
	available := 0
	for _, w := range p.workers {
		if w.Closed() {
			continue
		}
		active = append(active, w)
		retain := !w.IsFull() && available < p.reserve
		w.warm.retained.Store(retain)
		if !w.IsFull() {
			available++
		}
	}
	p.workers = active
	missing := p.reserve - available
	if time.Now().Before(p.nextAttempt) {
		missing = 0
	}
	p.mu.Unlock()
	for range missing {
		w, err := p.factory.Create()
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			if w != nil {
				w.Close()
			}
			return
		}
		if err != nil {
			if p.retryDelay == 0 {
				p.retryDelay = time.Second
			} else {
				p.retryDelay = min(2*p.retryDelay, 30*time.Second)
			}
			p.nextAttempt = time.Now().Add(p.retryDelay)
			p.mu.Unlock()
			return
		}
		w.warm.retained.Store(true)
		p.workers = append(p.workers, w)
		p.mu.Unlock()
		go p.watch(w)
	}
}
func (p *WarmWorkerPicker) run() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		p.replenish()
		select {
		case <-p.stop:
			return
		case <-p.wake:
		case <-ticker.C:
		}
	}
}
