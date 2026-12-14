package loafergo_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	loafergo "github.com/josuedeavila/loafer-go/v2"
	"github.com/josuedeavila/loafer-go/v2/fake"
)

func TestManager_Run_NoRoutes(t *testing.T) {
	m := loafergo.NewManager(nil)
	err := m.Run(context.Background())
	assert.Equal(t, loafergo.ErrNoRoute, err)
}

func TestManager_RegisterRoute_And_GetRoutes(t *testing.T) {
	m := loafergo.NewManager(nil)
	r := new(fake.Router)
	m.RegisterRoute(r)

	routes := m.GetRoutes()
	assert.Len(t, routes, 1)
	assert.Equal(t, r, routes[0])
}

func TestManager_RegisterRoutes(t *testing.T) {
	m := loafergo.NewManager(nil)
	r1 := new(fake.Router)
	r2 := new(fake.Router)

	m.RegisterRoutes([]loafergo.Router{r1, r2})

	routes := m.GetRoutes()
	assert.Len(t, routes, 2)
}

func TestManager_Run_StandardMessages(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	router := new(fake.Router)
	message := new(fake.Message)

	logger := new(fake.Logger)
	logger.On("Log", mock.Anything).Return()

	router.On("Configure", mock.Anything).Return(nil)
	router.On("WorkerPoolSize", mock.Anything).Return(int32(1))
	router.On("RunMode", mock.Anything).Return(loafergo.Parallel)
	router.On("GetMessages", mock.Anything, logger).Return([]loafergo.Message{message}, nil).Once()
	router.On("GetMessages", mock.Anything, logger).Return(nil, context.Canceled).Maybe()
	router.On("HandlerMessage", mock.Anything, message).Return(nil)
	router.On("Commit", mock.Anything, message).Return(nil)

	manager := loafergo.NewManager(&loafergo.Config{
		Logger:       logger,
		RetryTimeout: 1 * time.Second,
	})

	manager.RegisterRoute(router)

	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	err := manager.Run(ctx)
	assert.NoError(t, err)

	router.AssertExpectations(t)
}

func TestManager_Run_FIFO_With_GroupKey(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := new(fake.Logger)
	logger.On("Log", mock.Anything).Return()

	message := new(fake.Message)
	message.On("SystemAttributeByKey", "MessageGroupId").Return("group1")
	message.On("Attribute", "seller_id").Return("123")

	router := new(fake.Router)
	router.On("Configure", mock.Anything).Return(nil)
	router.On("WorkerPoolSize", mock.Anything).Return(int32(1))
	router.On("RunMode", mock.Anything).Return(loafergo.PerGroupID)
	router.On("CustomGroupFields", mock.Anything).Return([]string{"seller_id"})
	router.On("GetMessages", mock.Anything, logger).Return([]loafergo.Message{message}, nil).Once()
	router.On("GetMessages", mock.Anything, logger).Return(nil, context.Canceled).Maybe()
	router.On("HandlerMessage", mock.Anything, message).Return(nil)
	router.On("Commit", mock.Anything, message).Return(nil)

	manager := loafergo.NewManager(&loafergo.Config{
		Logger:       logger,
		RetryTimeout: 1 * time.Second,
	})
	manager.RegisterRoute(router)

	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	err := manager.Run(ctx)
	assert.NoError(t, err)

	router.AssertExpectations(t)
	message.AssertExpectations(t)
}

func TestManager_Run_RouteConfigurationError(t *testing.T) {
	router := new(fake.Router)
	router.On("Configure", mock.Anything).Return(errors.New("config error"))

	logger := new(fake.Logger)
	logger.On("Log", mock.Anything, mock.Anything).Return()

	manager := loafergo.NewManager(&loafergo.Config{
		Logger: logger,
	})
	manager.RegisterRoute(router)

	err := manager.Run(context.Background())
	assert.EqualError(t, err, "config error")
}

// A route that fails to configure stops Run before any route starts receiving.
func TestManager_Run_ConfigurationErrorStartsNoRoute(t *testing.T) {
	first := new(fake.Router)
	first.On("Configure", mock.Anything).Return(nil)
	second := new(fake.Router)
	second.On("Configure", mock.Anything).Return(errors.New("config error"))

	logger := new(fake.Logger)
	logger.On("Log", mock.Anything, mock.Anything).Return()

	manager := loafergo.NewManager(&loafergo.Config{Logger: logger})
	manager.RegisterRoutes([]loafergo.Router{first, second})

	assert.EqualError(t, manager.Run(context.Background()), "config error")
	time.Sleep(20 * time.Millisecond)
	first.AssertNotCalled(t, "GetMessages", mock.Anything, mock.Anything)
	first.AssertNotCalled(t, "WorkerPoolSize", mock.Anything)
}

func TestManager_Run_HandlerMessageError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	message := new(fake.Message)

	logger := new(fake.Logger)
	logger.On("Log", mock.Anything).Return()

	router := new(fake.Router)
	router.On("Configure", mock.Anything).Return(nil)
	router.On("WorkerPoolSize", mock.Anything).Return(int32(1))
	router.On("RunMode", mock.Anything).Return(loafergo.Parallel).Maybe()
	router.On("GetMessages", mock.Anything, logger).Return([]loafergo.Message{message}, nil).Once()
	router.On("GetMessages", mock.Anything, logger).Return(nil, context.Canceled).Maybe()
	router.On("HandlerMessage", mock.Anything, message).Return(errors.New("handler failed"))
	router.On("Commit", mock.Anything, message).Return(nil).Maybe()
	message.On("SystemAttributeByKey", "MessageGroupId").Return("group1").Maybe()
	message.On("Body").Return([]byte("body")).Maybe()
	message.On("Identifier").Return("id").Maybe()

	manager := loafergo.NewManager(&loafergo.Config{
		Logger:       logger,
		RetryTimeout: time.Second,
	})
	manager.RegisterRoute(router)

	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	err := manager.Run(ctx)
	assert.NoError(t, err)
	router.AssertExpectations(t)
}

func TestManager_Run_CommitError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	message := new(fake.Message)
	logger := new(fake.Logger)
	logger.On("Log", mock.Anything).Return()

	router := new(fake.Router)
	router.On("Configure", mock.Anything).Return(nil)
	router.On("WorkerPoolSize", mock.Anything).Return(int32(1))
	router.On("RunMode", mock.Anything).Return(loafergo.Parallel)
	router.On("GetMessages", mock.Anything, logger).Return([]loafergo.Message{message}, nil).Once()
	router.On("GetMessages", mock.Anything, logger).Return(nil, context.Canceled).Maybe()
	router.On("HandlerMessage", mock.Anything, message).Return(nil)
	router.On("Commit", mock.Anything, message).Return(errors.New("commit failed"))
	message.On("SystemAttributeByKey", "MessageGroupId").Return("group1").Maybe()
	message.On("Body").Return([]byte("body")).Maybe()
	message.On("Identifier").Return("id").Maybe()

	manager := loafergo.NewManager(&loafergo.Config{
		Logger:       logger,
		RetryTimeout: time.Second,
	})
	manager.RegisterRoute(router)

	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	err := manager.Run(ctx)
	assert.NoError(t, err)
	router.AssertExpectations(t)
}

func TestManager_Run_GetMessagesTemporaryError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := new(fake.Logger)
	logger.On("Log", mock.Anything).Return()

	router := new(fake.Router)
	router.On("Configure", mock.Anything).Return(nil)
	router.On("WorkerPoolSize", mock.Anything).Return(int32(1))
	router.On("RunMode", mock.Anything).Return(loafergo.Parallel).Maybe()
	router.On("GetMessages", mock.Anything, logger).Return(nil, errors.New("temporary error")).Once()
	router.On("GetMessages", mock.Anything, logger).Return(nil, context.Canceled).Maybe()

	manager := loafergo.NewManager(&loafergo.Config{
		Logger:       logger,
		RetryTimeout: 50 * time.Millisecond,
	})
	manager.RegisterRoute(router)

	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	err := manager.Run(ctx)
	assert.NoError(t, err)
	router.AssertExpectations(t)
}

// closingRouter is a fake.Router that also implements loafergo.RouteCloser.
type closingRouter struct {
	*fake.Router
	closed chan struct{}
}

func (r *closingRouter) Close() { close(r.closed) }

// Canceling ctx stops receiving, but a message a worker already took is handled to the end
// on a live context and committed, and the route is closed only after that.
func TestManager_Run_DrainsInFlightMessagesBeforeClosingTheRoute(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	router := &closingRouter{Router: new(fake.Router), closed: make(chan struct{})}
	message := new(fake.Message)
	logger := new(fake.Logger)
	logger.On("Log", mock.Anything).Return()

	handling := make(chan struct{})
	var handlerCtxErr, committedBeforeClose error
	router.On("Configure", mock.Anything).Return(nil)
	router.On("WorkerPoolSize", mock.Anything).Return(int32(1))
	router.On("RunMode", mock.Anything).Return(loafergo.Parallel)
	router.On("GetMessages", mock.Anything, logger).Return([]loafergo.Message{message}, nil).Once()
	router.On("GetMessages", mock.Anything, logger).Return(nil, context.Canceled).Maybe()
	router.On("HandlerMessage", mock.Anything, message).Run(func(args mock.Arguments) {
		close(handling)
		<-ctx.Done()
		time.Sleep(20 * time.Millisecond)
		handlerCtxErr = args.Get(0).(context.Context).Err()
	}).Return(nil).Once()
	router.On("Commit", mock.Anything, message).Run(func(mock.Arguments) {
		select {
		case <-router.closed:
			committedBeforeClose = errors.New("route closed before the commit")
		default:
		}
	}).Return(nil).Once()

	manager := loafergo.NewManager(&loafergo.Config{Logger: logger, RetryTimeout: time.Second})
	manager.RegisterRoute(router)

	go func() {
		<-handling
		cancel()
	}()

	assert.NoError(t, manager.Run(ctx))
	assert.NoError(t, handlerCtxErr, "the handler context was canceled")
	assert.NoError(t, committedBeforeClose)
	select {
	case <-router.closed:
	default:
		t.Fatal("Run returned without closing the route")
	}
	router.AssertExpectations(t)
}

// A handler that only stops on ctx.Done must not hold Run forever: past the DrainTimeout the
// workers context is canceled and Run returns.
func TestManager_Run_DrainTimeoutCancelsTheWorkers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	router := &closingRouter{Router: new(fake.Router), closed: make(chan struct{})}
	message := new(fake.Message)
	logger := new(fake.Logger)
	logger.On("Log", mock.Anything).Return()

	handling := make(chan struct{})
	router.On("Configure", mock.Anything).Return(nil)
	router.On("WorkerPoolSize", mock.Anything).Return(int32(1))
	router.On("RunMode", mock.Anything).Return(loafergo.Parallel)
	router.On("GetMessages", mock.Anything, logger).Return([]loafergo.Message{message}, nil).Once()
	router.On("GetMessages", mock.Anything, logger).Return(nil, context.Canceled).Maybe()
	router.On("HandlerMessage", mock.Anything, message).Run(func(args mock.Arguments) {
		close(handling)
		<-args.Get(0).(context.Context).Done()
	}).Return(context.Canceled).Once()
	message.On("Body").Return([]byte("body")).Maybe()
	message.On("SystemAttributeByKey", mock.Anything).Return("").Maybe()
	message.On("Identifier").Return("id").Maybe()

	manager := loafergo.NewManager(&loafergo.Config{
		Logger:       logger,
		RetryTimeout: time.Second,
		DrainTimeout: 50 * time.Millisecond,
	})
	manager.RegisterRoute(router)

	go func() {
		<-handling
		cancel()
	}()

	returned := make(chan error, 1)
	go func() { returned <- manager.Run(ctx) }()

	select {
	case err := <-returned:
		assert.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after the drain timeout")
	}
	select {
	case <-router.closed:
	default:
		t.Fatal("Run returned without closing the route")
	}
}
