package sqs

import (
	"context"
	"sync"
	"time"

	loafergo "github.com/josuedeavila/loafer-go/v2"
)

// receiveBatch holds the deletes of the messages of one ReceiveMessage call, so they leave
// together in a single DeleteMessageBatch request instead of one request each.
//
// A message settles when its handler is done: committed (its delete is held here), failed
// or backed off (nothing to delete). The held deletes are released when every message of the
// receive has settled, or once the route delete window has passed since the first delete was
// held, whichever comes first. The window bounds how long a slow or failing sibling delays
// the others.
//
// In a FIFO queue a message group is not served again while any of its messages is in
// flight, so holding the delete of a message until its group siblings of the same receive
// are done costs that group nothing: the window only delays groups waiting on a sibling of
// another group.
type receiveBatch struct {
	route   *route
	timer   *time.Timer
	held    []loafergo.Message
	mu      sync.Mutex
	pending int
}

func newReceiveBatch(r *route, size int) *receiveBatch {
	return &receiveBatch{route: r, pending: size}
}

// settle marks one message as done. A non-nil msg is a delete to hold; nil means the message
// leaves nothing to delete, as when its handler failed or backed it off.
func (b *receiveBatch) settle(msg loafergo.Message) {
	b.mu.Lock()
	b.pending--
	if msg != nil {
		b.held = append(b.held, msg)
	}

	var release []loafergo.Message
	switch {
	case b.pending <= 0:
		release = b.takeLocked()
	case msg != nil && b.timer == nil:
		b.timer = time.AfterFunc(b.route.deleteWindow, b.expire)
		b.route.trackHeld(b)
	}
	b.mu.Unlock()

	b.route.sendDeletes(release)
}

// expire releases whatever is held when the window closes. Messages of the receive still
// being handled open a new window when they commit.
func (b *receiveBatch) expire() {
	b.mu.Lock()
	release := b.takeLocked()
	b.mu.Unlock()

	b.route.sendDeletes(release)
}

// takeLocked empties the batch and stops its window. b.mu must be held. A non-empty result
// is counted in route.sending before the batch leaves the held set, so Close, which waits on
// it, cannot miss deletes taken by a window closing concurrently; the caller must hand it to
// sendDeletes.
func (b *receiveBatch) takeLocked() []loafergo.Message {
	release := b.held
	b.held = nil
	if len(release) > 0 {
		b.route.sending.Add(1)
	}
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
		b.route.untrackHeld(b)
	}
	return release
}

// trackHeld registers a batch holding deletes, so Close can release it.
func (r *route) trackHeld(b *receiveBatch) {
	r.heldMu.Lock()
	r.held[b] = struct{}{}
	r.heldMu.Unlock()
}

func (r *route) untrackHeld(b *receiveBatch) {
	r.heldMu.Lock()
	delete(r.held, b)
	r.heldMu.Unlock()
}

// releaseHeld sends every delete still held, without waiting for their windows.
func (r *route) releaseHeld() {
	r.heldMu.Lock()
	batches := make([]*receiveBatch, 0, len(r.held))
	for b := range r.held {
		batches = append(batches, b)
	}
	r.heldMu.Unlock()

	for _, b := range batches {
		b.expire()
	}
}

// sendDeletes hands released deletes to the batcher as one unit. Once the batcher is shut
// down, or saturated, they are deleted right here, still batched, so none is dropped.
func (r *route) sendDeletes(msgs []loafergo.Message) {
	if len(msgs) == 0 {
		return
	}
	defer r.sending.Done()
	if r.batcher.enqueue(msgs...) {
		return
	}
	r.batcher.flushPending(context.Background(), msgs)
}

// receiveBatchOf returns the receive batch a message belongs to, or nil when its deletes are
// not held.
func receiveBatchOf(m loafergo.Message) *receiveBatch {
	if msg, ok := m.(*message); ok {
		return msg.receiveBatch
	}
	return nil
}
