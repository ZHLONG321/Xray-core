package mux

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

type warmTestFactory struct {
	mu      sync.Mutex
	workers []*ClientWorker
	reply   bool
}

func (f *warmTestFactory) Create() (*ClientWorker, error) {
	upR, upW := pipe.New(pipe.WithSizeLimit(65536))
	downR, downW := pipe.New(pipe.WithSizeLimit(65536))
	w, err := NewClientWorker(transport.Link{Reader: downR, Writer: upW}, ClientStrategy{MaxConcurrency: 8, MaxConnection: 128, Warm: true})
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.workers = append(f.workers, w)
	f.mu.Unlock()
	go func() {
		defer downW.Close()
		r := &buf.BufferedReader{Reader: upR}
		for {
			var meta FrameMetadata
			if err := meta.Unmarshal(r, false); err != nil {
				return
			}
			if meta.SessionStatus != SessionStatusKeepAlive || !meta.Option.Has(OptionData) {
				return
			}
			seq, ok, err := readWarmHeartbeat(r)
			if err != nil {
				return
			}
			if ok && f.reply {
				if err := writeWarmHeartbeat(downW, seq); err != nil {
					return
				}
			}
		}
	}()
	return w, nil
}
func TestWarmPoolPreparesBeforeTrafficAndCloses(t *testing.T) {
	f := &warmTestFactory{reply: true}
	p := NewWarmWorkerPicker(f, 2)
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	w, err := p.PickAvailableContext(ctx)
	if err != nil || !w.warmReady() {
		t.Fatalf("ready worker: %v", err)
	}
	deadline := time.After(3 * time.Second)
	for {
		f.mu.Lock()
		n := len(f.workers)
		f.mu.Unlock()
		if n == 2 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("pool did not prepare the spare")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, worker := range f.workers {
		select {
		case <-worker.WaitClosed():
		case <-time.After(time.Second):
			t.Fatal("worker survived pool close")
		}
	}
	if _, err := p.PickAvailableContext(context.Background()); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("closed pool: %v", err)
	}
}
func TestWarmPoolDoesNotAdmitUnconfirmedConnection(t *testing.T) {
	f := &warmTestFactory{}
	p := NewWarmWorkerPicker(f, 2)
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := p.PickAvailableContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unconfirmed connection admitted: %v", err)
	}
}
func TestWarmHeartbeatExpiryAndMismatchedReply(t *testing.T) {
	f := &warmTestFactory{}
	w, err := f.Create()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	deadline := time.Now().Add(time.Second)
	for {
		w.warm.mu.Lock()
		pending := w.warm.pending
		w.warm.mu.Unlock()
		if pending != 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no initial heartbeat")
		}
		time.Sleep(time.Millisecond)
	}
	w.warm.mu.Lock()
	seq := w.warm.pending
	w.warm.mu.Unlock()
	w.acceptWarmHeartbeat(seq + 1)
	if w.warmReady() {
		t.Fatal("mismatched reply accepted")
	}
	w.warm.mu.Lock()
	w.warm.sent = time.Now().Add(-31 * time.Second)
	w.warm.mu.Unlock()
	w.checkWarmHealth(time.Now())
	if !w.Closed() {
		t.Fatal("unresponsive connection retained")
	}
}
