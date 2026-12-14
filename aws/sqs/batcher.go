package sqs

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	loafergo "github.com/josuedeavila/loafer-go/v2"
)

const (
	// maxDeleteBatchSize is the AWS hard limit of entries accepted by DeleteMessageBatch.
	// It matches the ReceiveMessage MaxNumberOfMessages ceiling, so a full receive batch
	// collapses into a single delete call.
	maxDeleteBatchSize = 10
	// deleteRetryLimit is how many extra attempts a batch gets after a retryable failure:
	// a server side error or throttling.
	deleteRetryLimit = 5
	// deleteRetryBackoff is the delay ceiling before the first retry. It doubles on each
	// attempt, up to maxDeleteRetryBackoff, so a throttled queue gets ~1.5s to recover.
	deleteRetryBackoff = 50 * time.Millisecond
	// maxDeleteRetryBackoff caps a single delay between delete attempts.
	maxDeleteRetryBackoff = 800 * time.Millisecond
	// flushTimeout bounds one request of up to maxDeleteBatchSize entries, retries included.
	// Flushes run detached from the route context, so this is what keeps a hung request from
	// stalling the batcher forever. Each request gets its own budget: the retries of one do
	// not eat into the next.
	flushTimeout = 5 * time.Second
	// singleDeleteTimeout bounds each DeleteMessage of the throttling fallback. It starts
	// fresh, since the fallback only runs after the batch retries spent part of flushTimeout.
	singleDeleteTimeout = 2 * time.Second
	// messageGroupIDAttr is the FIFO group system attribute, used only for logging.
	messageGroupIDAttr = "MessageGroupId"
)

// deleteBatcher groups DeleteMessage calls into DeleteMessageBatch requests.
//
// Batching is opportunistic: there is no timer. The batcher blocks for the first pending
// delete, takes whatever else is already queued - up to 10 - and sends it right away. Under
// load the deletes committed while a request is in flight pile up and the next request goes
// out full; under light load a request carries a single entry, so no delete ever waits for
// another message and FIFO groups pay no added latency.
//
// A single goroutine owns the pending batch, so no locking is needed around it. The mutex
// only guards the closed flag, which makes enqueue safe against a concurrent shutdown.
type deleteBatcher struct {
	sqs      loafergo.SQSClient
	logger   loafergo.Logger
	in       chan []loafergo.Message
	done     chan struct{}
	queueURL string
	mu       sync.RWMutex
	closed   bool
}

func newDeleteBatcher(
	client loafergo.SQSClient,
	logger loafergo.Logger,
	queueURL string,
	capacity int,
) *deleteBatcher {
	return &deleteBatcher{
		sqs:      client,
		logger:   logger,
		queueURL: queueURL,
		in:       make(chan []loafergo.Message, capacity),
		done:     make(chan struct{}),
	}
}

// enqueue hands messages to the batcher as one unit, so they are not split across requests
// by a flush racing the handover. It never blocks: it reports false when the batcher is
// already shut down or its buffer is saturated, and the caller is then expected to delete
// the messages itself.
func (b *deleteBatcher) enqueue(msgs ...loafergo.Message) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if b.closed {
		return false
	}

	select {
	case b.in <- msgs:
		return true
	default:
		return false
	}
}

// run sends deletes until ctx is canceled. It must be started exactly once.
func (b *deleteBatcher) run(ctx context.Context) {
	defer close(b.done)

	batch := make([]loafergo.Message, 0, maxDeleteBatchSize)
	var next []loafergo.Message
	for {
		if next == nil {
			select {
			case <-ctx.Done():
				b.shutdown(ctx)
				return
			case next = <-b.in:
			}
		}
		batch, next = b.collect(append(batch[:0], next...))
		b.flushDetached(ctx, batch)
	}
}

// collect adds to batch whatever is already queued, without blocking, until it fills a
// request. A unit that does not fit whole is returned as next, to open the following request,
// rather than being split from its siblings.
func (b *deleteBatcher) collect(batch []loafergo.Message) (full, next []loafergo.Message) {
	for len(batch) < maxDeleteBatchSize {
		select {
		case msgs := <-b.in:
			if len(batch)+len(msgs) > maxDeleteBatchSize {
				return batch, msgs
			}
			batch = append(batch, msgs...)
		default:
			return batch, nil
		}
	}
	return batch, nil
}

// shutdown drains whatever is still queued and flushes it, so pending deletes are not
// silently lost.
func (b *deleteBatcher) shutdown(ctx context.Context) {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()

	// Every enqueue either observed closed and fell back to a single delete, or already
	// landed in the buffer and is picked up here. There is no third case.
	if batch := b.drainAll(); len(batch) > 0 {
		b.flushDetached(ctx, batch)
	}
}

// drainAll takes every message already queued, without blocking.
func (b *deleteBatcher) drainAll() []loafergo.Message {
	var batch []loafergo.Message
	for {
		select {
		case msgs := <-b.in:
			batch = append(batch, msgs...)
		default:
			return batch
		}
	}
}

// flushDetached flushes on a context detached from ctx: a delete already taken off the queue
// must not be aborted by the route shutting down, or the message is redelivered.
func (b *deleteBatcher) flushDetached(ctx context.Context, batch []loafergo.Message) {
	b.flushPending(context.WithoutCancel(ctx), batch)
}

// flushPending deletes every pending message, splitting it into requests of at most
// maxDeleteBatchSize entries.
func (b *deleteBatcher) flushPending(ctx context.Context, batch []loafergo.Message) {
	for len(batch) > 0 {
		n := len(batch)
		if n > maxDeleteBatchSize {
			n = maxDeleteBatchSize
		}
		b.flushWithTimeout(ctx, batch[:n])
		batch = batch[n:]
	}
}

func (b *deleteBatcher) flushWithTimeout(ctx context.Context, batch []loafergo.Message) {
	flushCtx, cancel := context.WithTimeout(ctx, flushTimeout)
	defer cancel()
	b.flush(flushCtx, batch)
}

// flush issues a single DeleteMessageBatch, retrying the entries that failed for server
// side reasons. Every message reaches a terminal state - and is dispatched - before it
// returns, so the visibility watchdog is never left running.
func (b *deleteBatcher) flush(ctx context.Context, batch []loafergo.Message) {
	pending := b.discardInvalid(batch)

	for attempt := 0; len(pending) > 0; attempt++ {
		if attempt > 0 {
			b.backoff(ctx, attempt)
		}
		pending = b.deleteOnce(ctx, pending, attempt >= deleteRetryLimit)
	}
}

// deleteOnce performs one delete round and returns the messages worth retrying.
// When last is set nothing is returned: every message is resolved and dispatched.
func (b *deleteBatcher) deleteOnce(ctx context.Context, pending []loafergo.Message, last bool) []loafergo.Message {
	out, err := b.sqs.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{
		QueueUrl: &b.queueURL,
		Entries:  buildDeleteEntries(pending),
	})
	if err != nil {
		if !last {
			return pending
		}
		b.logger.Log(fmt.Sprintf(
			"delete_message_batch_error: %v; queueUrl: %s; count: %d",
			err, b.queueURL, len(pending),
		))
		dispatchAll(pending)
		return nil
	}

	return b.resolve(ctx, out, pending, last)
}

// resolve dispatches the messages the batch settled and returns the retryable ones.
func (b *deleteBatcher) resolve(
	ctx context.Context,
	out *sqs.DeleteMessageBatchOutput,
	pending []loafergo.Message,
	last bool,
) []loafergo.Message {
	failed := make(map[int]types.BatchResultErrorEntry, len(out.Failed))
	for _, f := range out.Failed {
		if f.Id == nil {
			continue
		}
		i, err := strconv.Atoi(*f.Id)
		if err != nil || i < 0 || i >= len(pending) {
			continue
		}
		failed[i] = f
	}

	var retry, throttled []loafergo.Message
	for i, msg := range pending {
		f, bad := failed[i]
		switch {
		case !bad:
			msg.Dispatch()
		case last && isThrottling(deref(f.Code)):
			throttled = append(throttled, msg)
		case !retryable(f) || last:
			// A sender fault (an invalid receipt handle, for instance) will not heal on a
			// retry, and a retryable failure that outlasted the retries is given up too. The
			// message is left to the queue visibility timeout, as it already is today when
			// DeleteMessage fails.
			b.logEntryError(msg, f)
			msg.Dispatch()
		default:
			retry = append(retry, msg)
		}
	}

	b.deleteEach(ctx, throttled)
	return retry
}

// deleteEach is the way out for entries still throttled after every batch retry: the same
// queue that throttles DeleteMessageBatch entries keeps accepting DeleteMessage, so each one
// is deleted on its own instead of being left to the visibility timeout and redelivered.
func (b *deleteBatcher) deleteEach(ctx context.Context, msgs []loafergo.Message) {
	if len(msgs) == 0 {
		return
	}
	b.logger.Log(fmt.Sprintf(
		"delete_message_batch_throttled_fallback: queueUrl: %s; count: %d", b.queueURL, len(msgs),
	))
	for _, msg := range msgs {
		handle := msg.Identifier()
		err := b.deleteOne(ctx, handle)
		if err != nil {
			b.logger.Log(fmt.Sprintf(
				"commit_message_error: %v; queueUrl: %s; message: %s; group_id: %s; identifier: %s",
				err, b.queueURL, msg.Body(), msg.SystemAttributeByKey(messageGroupIDAttr), handle,
			))
		}
		msg.Dispatch()
	}
}

// deleteOne runs on its own deadline, detached from the flush one, which the batch retries
// may have nearly spent: a fallback cut short leaves the message to be redelivered.
func (b *deleteBatcher) deleteOne(ctx context.Context, handle string) error {
	deleteCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), singleDeleteTimeout)
	defer cancel()
	_, err := b.sqs.DeleteMessage(deleteCtx, &sqs.DeleteMessageInput{QueueUrl: &b.queueURL, ReceiptHandle: &handle})
	return err
}

// discardInvalid drops messages without a receipt handle, which AWS would reject for the
// whole request, taking the valid entries down with them.
func (b *deleteBatcher) discardInvalid(batch []loafergo.Message) []loafergo.Message {
	valid := make([]loafergo.Message, 0, len(batch))
	for _, msg := range batch {
		if msg.Identifier() == "" {
			b.logger.Log(fmt.Sprintf(
				"delete_message_batch_skipped: empty receipt handle; queueUrl: %s; group_id: %s",
				b.queueURL, msg.SystemAttributeByKey(messageGroupIDAttr),
			))
			msg.Dispatch()
			continue
		}
		valid = append(valid, msg)
	}
	return valid
}

// retryable reports whether a failed entry is worth another attempt. Throttling comes back
// with SenderFault set, but it heals on its own: giving up on it leaves the message to the
// visibility timeout, and an already processed message is redelivered.
func retryable(f types.BatchResultErrorEntry) bool {
	return !f.SenderFault || isThrottling(deref(f.Code))
}

func isThrottling(code string) bool {
	switch code {
	case "RequestThrottled", "ThrottlingException", "Throttling", "TooManyRequestsException":
		return true
	}
	return false
}

// retryDelay is an exponential backoff with equal jitter: half of the ceiling is fixed and
// the other half random, so pods throttled at the same moment do not retry in lockstep.
func retryDelay(attempt int) time.Duration {
	// Doubling stops at the cap, which also keeps a large attempt from overflowing.
	ceiling := deleteRetryBackoff
	for i := 1; i < attempt && ceiling < maxDeleteRetryBackoff; i++ {
		ceiling *= 2
	}
	ceiling = min(ceiling, maxDeleteRetryBackoff)
	half := ceiling / 2
	return half + rand.N(half+1)
}

func (b *deleteBatcher) backoff(ctx context.Context, attempt int) {
	timer := time.NewTimer(retryDelay(attempt))
	defer timer.Stop()

	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}

// logEntryError mirrors the commit_message_error log emitted by the manager when Commit
// is synchronous, so switching to batch deletes does not lose observability.
func (b *deleteBatcher) logEntryError(msg loafergo.Message, f types.BatchResultErrorEntry) {
	b.logger.Log(fmt.Sprintf(
		"commit_message_error: %s %s; sender_fault: %t; queueUrl: %s; message: %s; group_id: %s; identifier: %s",
		deref(f.Code), deref(f.Message), f.SenderFault, b.queueURL,
		msg.Body(), msg.SystemAttributeByKey(messageGroupIDAttr), msg.Identifier(),
	))
}

func buildDeleteEntries(pending []loafergo.Message) []types.DeleteMessageBatchRequestEntry {
	entries := make([]types.DeleteMessageBatchRequestEntry, 0, len(pending))
	for i, msg := range pending {
		// Ids only need to be unique within the request, and the index is what maps a
		// result entry back to its message - sqs.Message does not expose the MessageId.
		id := strconv.Itoa(i)
		handle := msg.Identifier()
		entries = append(entries, types.DeleteMessageBatchRequestEntry{
			Id:            &id,
			ReceiptHandle: &handle,
		})
	}
	return entries
}

func dispatchAll(msgs []loafergo.Message) {
	for _, msg := range msgs {
		msg.Dispatch()
	}
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
