package sqs

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsSqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	loafergo "github.com/josuedeavila/loafer-go/v2"
	"github.com/josuedeavila/loafer-go/v2/fake"
)

// recordBatches makes every DeleteMessageBatch succeed and reports its entries.
func recordBatches(client *fake.SQSClient) <-chan []string {
	calls := make(chan []string, 16)
	client.On("DeleteMessageBatch", mock.Anything, mock.Anything).Return(
		func(_ context.Context, in *awsSqs.DeleteMessageBatchInput,
			_ ...func(*awsSqs.Options)) (*awsSqs.DeleteMessageBatchOutput, error) {
			calls <- entryHandles(in.Entries)
			return allSuccessful(in), nil
		})
	return calls
}

func receive(t *testing.T, r *route, client *fake.SQSClient, n int) []loafergo.Message {
	t.Helper()
	client.On("ReceiveMessage", mock.Anything, mock.Anything).Return(receiveOutput(n), nil).Once()
	msgs, err := r.GetMessages(context.Background(), loafergo.NoOpLogger{})
	require.NoError(t, err)
	require.Len(t, msgs, n)
	return msgs
}

func nextBatch(t *testing.T, calls <-chan []string, within time.Duration) []string {
	t.Helper()
	select {
	case handles := <-calls:
		return handles
	case <-time.After(within):
		t.Fatal("no DeleteMessageBatch was sent")
		return nil
	}
}

func assertNoBatch(t *testing.T, calls <-chan []string, during time.Duration) {
	t.Helper()
	select {
	case handles := <-calls:
		t.Fatalf("unexpected DeleteMessageBatch with %v", handles)
	case <-time.After(during):
	}
}

func TestRouteWithDeleteBatchWindow(t *testing.T) {
	cfg := loadDefaultRouteConfig()
	RouteWithDeleteBatchWindow(200 * time.Millisecond)(cfg)
	assert.True(t, cfg.deleteBatchEnabled)
	assert.Equal(t, 200*time.Millisecond, cfg.deleteWindow)

	// zero is the off switch: the route keeps whatever it had
	cfg = loadDefaultRouteConfig()
	RouteWithDeleteBatchWindow(0)(cfg)
	assert.False(t, cfg.deleteBatchEnabled)
	assert.Zero(t, cfg.deleteWindow)
}

// The deletes of one receive leave in a single request once every message is committed.
func TestRoute_DeleteBatchWindowSendsTheReceiveTogether(t *testing.T) {
	r, client := newTestRoute(t, "test-queue", RouteWithDeleteBatchWindow(time.Minute))
	calls := recordBatches(client)
	msgs := receive(t, r, client, 3)

	ctx := context.Background()
	require.NoError(t, r.Commit(ctx, msgs[0]))
	require.NoError(t, r.Commit(ctx, msgs[1]))
	assertNoBatch(t, calls, 50*time.Millisecond)

	require.NoError(t, r.Commit(ctx, msgs[2]))
	assert.Equal(t, []string{"handle-a", "handle-b", "handle-c"}, nextBatch(t, calls, time.Second))
	client.AssertNotCalled(t, "DeleteMessage", mock.Anything, mock.Anything)
}

// A slow sibling holds the others back for at most the window; the rest of the receive
// opens a new window when it commits.
func TestRoute_DeleteBatchWindowBoundsTheWaitForSlowSiblings(t *testing.T) {
	r, client := newTestRoute(t, "test-queue", RouteWithDeleteBatchWindow(30*time.Millisecond))
	calls := recordBatches(client)
	msgs := receive(t, r, client, 3)

	ctx := context.Background()
	require.NoError(t, r.Commit(ctx, msgs[0]))
	assert.Equal(t, []string{"handle-a"}, nextBatch(t, calls, time.Second))

	require.NoError(t, r.Commit(ctx, msgs[1]))
	require.NoError(t, r.Commit(ctx, msgs[2]))
	assert.Equal(t, []string{"handle-b", "handle-c"}, nextBatch(t, calls, time.Second))
}

// A failed or backed off message has nothing to delete, and must not keep its siblings
// waiting for the window.
func TestRoute_DeleteBatchWindowReleasesWhenTheLastMessageFailsOrBacksOff(t *testing.T) {
	r, client := newTestRoute(t, "test-queue", RouteWithDeleteBatchWindow(time.Minute))
	r.handler = func(context.Context, loafergo.Message) error { return errors.New("boom") }
	client.On("ChangeMessageVisibility", mock.Anything, mock.Anything).
		Return(&awsSqs.ChangeMessageVisibilityOutput{}, nil).Maybe()
	calls := recordBatches(client)
	msgs := receive(t, r, client, 3)

	ctx := context.Background()
	require.NoError(t, r.Commit(ctx, msgs[0]))

	msgs[1].Backoff(time.Second)
	require.NoError(t, r.Commit(ctx, msgs[1]))
	require.Error(t, r.HandlerMessage(ctx, msgs[2]))

	assert.Equal(t, []string{"handle-a"}, nextBatch(t, calls, 500*time.Millisecond))
}

// A receive of a single message has no sibling to wait for.
func TestRoute_DeleteBatchWindowDoesNotHoldASingleMessageReceive(t *testing.T) {
	r, client := newTestRoute(t, "test-queue", RouteWithDeleteBatchWindow(time.Minute))
	calls := recordBatches(client)
	msgs := receive(t, r, client, 1)

	require.NoError(t, r.Commit(context.Background(), msgs[0]))
	assert.Equal(t, []string{"handle-a"}, nextBatch(t, calls, 500*time.Millisecond))
}

// On shutdown Close sends the held deletes at once, still batched, and returns only after
// they were sent.
func TestRoute_CloseSendsHeldDeletesBeforeReturning(t *testing.T) {
	client := new(fake.SQSClient)
	client.On("GetQueueUrl", mock.Anything, mock.Anything).
		Return(&awsSqs.GetQueueUrlOutput{QueueUrl: aws.String(testQueueURL)}, nil)
	calls := recordBatches(client)

	r, ok := NewRoute(&Config{
		SQSClient: client,
		QueueName: "test-queue",
		Handler:   func(context.Context, loafergo.Message) error { return nil },
	}, RouteWithDeleteBatchWindow(time.Minute)).(*route)
	require.True(t, ok)

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, r.Configure(ctx))
	msgs := receive(t, r, client, 3)

	require.NoError(t, r.Commit(context.Background(), msgs[0]))
	require.NoError(t, r.Commit(context.Background(), msgs[1]))
	cancel()
	r.Close()

	select {
	case handles := <-calls:
		assert.Equal(t, []string{"handle-a", "handle-b"}, handles)
	default:
		t.Fatal("Close returned before sending the held deletes")
	}
	assert.Empty(t, r.held)

	// a late commit after Close is still deleted, in a batch of its own
	require.NoError(t, r.Commit(context.Background(), msgs[2]))
	assert.Equal(t, []string{"handle-c"}, nextBatch(t, calls, time.Second))
	client.AssertNotCalled(t, "DeleteMessage", mock.Anything, mock.Anything)
}

// The batcher keeps a released receive in one request: a unit that does not fit in the
// request being filled opens the next one instead of being split.
func TestDeleteBatcher_KeepsAUnitTogether(t *testing.T) {
	h := newHarness(t, 8, succeedAll)
	unit := func(prefix string, n int) []loafergo.Message {
		msgs := make([]loafergo.Message, 0, n)
		for i := 0; i < n; i++ {
			msgs = append(msgs, testMessage(prefix+string(rune('a'+i))))
		}
		return msgs
	}
	require.True(t, h.batcher.enqueue(unit("x", 4)...))
	require.True(t, h.batcher.enqueue(unit("y", 4)...))
	require.True(t, h.batcher.enqueue(unit("z", 4)...))
	h.start()
	h.waitForCalls(2)

	assert.Equal(t, [][]string{
		{"xa", "xb", "xc", "xd", "ya", "yb", "yc", "yd"},
		{"za", "zb", "zc", "zd"},
	}, handlesOf(h.calls()))
}

func handlesOf(calls [][]types.DeleteMessageBatchRequestEntry) [][]string {
	out := make([][]string, 0, len(calls))
	for _, c := range calls {
		out = append(out, entryHandles(c))
	}
	return out
}

// A window that closes after the batcher shut down deletes on its timer goroutine: Close must
// wait for that delete, or the process exits in the middle of it and the messages come back.
func TestRoute_CloseWaitsForADeleteReleasedByTheWindow(t *testing.T) {
	client := new(fake.SQSClient)
	client.On("GetQueueUrl", mock.Anything, mock.Anything).
		Return(&awsSqs.GetQueueUrlOutput{QueueUrl: aws.String(testQueueURL)}, nil)

	var deleted atomic.Bool
	started := make(chan struct{})
	client.On("DeleteMessageBatch", mock.Anything, mock.Anything).Return(
		func(_ context.Context, in *awsSqs.DeleteMessageBatchInput,
			_ ...func(*awsSqs.Options)) (*awsSqs.DeleteMessageBatchOutput, error) {
			close(started)
			time.Sleep(100 * time.Millisecond)
			deleted.Store(true)
			return allSuccessful(in), nil
		}).Once()

	r, ok := NewRoute(&Config{
		SQSClient: client,
		QueueName: "test-queue",
		Handler:   func(context.Context, loafergo.Message) error { return nil },
	}, RouteWithDeleteBatchWindow(10*time.Millisecond)).(*route)
	require.True(t, ok)

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, r.Configure(ctx))
	msgs := receive(t, r, client, 2)
	cancel()
	<-r.batcher.done

	require.NoError(t, r.Commit(context.Background(), msgs[0]))
	<-started
	r.Close()

	assert.True(t, deleted.Load(), "Close returned before the delete released by the window")
	msgs[1].Dispatch()
}

// A message still being handled after shutdown keeps its visibility watchdog: a backoff
// requested then is applied, not failed on the canceled receive context.
func TestRoute_VisibilityWatchdogOutlivesTheReceiveContext(t *testing.T) {
	r, client := newTestRoute(t, "test-queue", RouteWithDeleteBatch())
	client.On("ReceiveMessage", mock.Anything, mock.Anything).Return(receiveOutput(1), nil).Once()

	liveCtx := make(chan bool, 1)
	client.On("ChangeMessageVisibility", mock.Anything, mock.Anything).Return(
		func(ctx context.Context, _ *awsSqs.ChangeMessageVisibilityInput,
			_ ...func(*awsSqs.Options)) (*awsSqs.ChangeMessageVisibilityOutput, error) {
			liveCtx <- ctx.Err() == nil
			return &awsSqs.ChangeMessageVisibilityOutput{}, nil
		}).Once()

	ctx, cancel := context.WithCancel(context.Background())
	msgs, err := r.GetMessages(ctx, loafergo.NoOpLogger{})
	require.NoError(t, err)
	cancel()

	msgs[0].Backoff(time.Second)
	select {
	case live := <-liveCtx:
		assert.True(t, live, "ChangeMessageVisibility ran on a canceled context")
	case <-time.After(time.Second):
		t.Fatal("the backoff was not applied")
	}
	msgs[0].Dispatch()
}
