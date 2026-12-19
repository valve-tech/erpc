package data

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/erpc/erpc/util"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

type MockLock struct {
	mock.Mock
}

func (m *MockLock) IsNil() bool {
	return m == nil
}

func (m *MockLock) Unlock(ctx context.Context) error {
	args := m.Called(ctx)
	return args.Error(0)
}

func setupTest(clusterKey string) (*sharedStateRegistry, *MockConnector, context.Context) {
	connector := &MockConnector{}
	registry := &sharedStateRegistry{
		clusterKey:      clusterKey,
		appCtx:          context.Background(),
		logger:          &log.Logger,
		connector:       connector,
		fallbackTimeout: 500 * time.Millisecond,
		lockTtl:         2 * time.Second,
		lockMaxWait:     100 * time.Millisecond,
		updateMaxWait:   50 * time.Millisecond,
		initializer:     util.NewInitializer(context.Background(), &log.Logger, nil),
	}
	return registry, connector, context.Background()
}

// waitBackgroundPush waits until the counter's background push loop has
// ended with no push pending, so mock expectations on its remote calls hold
// however slowly the scheduler runs it.
func waitBackgroundPush(t *testing.T, c *counterInt64) {
	t.Helper()
	assert.Eventually(t, func() bool {
		if !c.bgPushInProgress.TryLock() {
			return false
		}
		c.bgPushInProgress.Unlock()
		return !c.bgPushRequested.Load()
	}, 10*time.Second, time.Millisecond, "background push never ended")
}

func TestSharedStateRegistry_UpdateCounter_Success(t *testing.T) {
	registry, connector, ctx := setupTest("my-dev")

	lock := &MockLock{}
	lock.On("Unlock", mock.Anything).Return(nil)

	connector.On("Lock", mock.Anything, "my-dev/test", mock.Anything, mock.Anything).Return(lock, nil)
	connector.On("Get", mock.Anything, ConnectorMainIndex, "my-dev/test", "value", nil).
		Return([]byte(`{"v":5,"t":1,"b":"test"}`), nil)
	connector.On("Set", mock.Anything, "my-dev/test", "value", mock.Anything, mock.Anything).Return(nil)
	connector.On("PublishCounterInt64", mock.Anything, "my-dev/test", mock.Anything).Return(nil)

	counter := &counterInt64{
		registry:         registry,
		key:              "my-dev/test",
		ignoreRollbackOf: 1024,
	}
	counter.storeValue(5)

	result := counter.TryUpdate(ctx, 10, time.Now())
	assert.Equal(t, int64(10), result)

	// Wait for background push goroutine to complete all operations (Lock, Get, Set, Unlock)
	// 10ms was too short for busy CI runners
	time.Sleep(100 * time.Millisecond)

	connector.AssertExpectations(t)
	lock.AssertExpectations(t)
}

func TestSharedStateRegistry_UpdateCounter_LockFailure(t *testing.T) {
	registry, connector, ctx := setupTest("my-dev")

	connector.On("Lock", mock.Anything, "my-dev/test", mock.Anything, mock.Anything).
		Return(nil, errors.New("lock acquisition failed"))
	// Background push now publishes the current value even if lock acquisition fails.
	connector.On("PublishCounterInt64", mock.Anything, "my-dev/test", mock.Anything).Return(nil)

	counter := &counterInt64{
		registry:         registry,
		key:              "my-dev/test",
		ignoreRollbackOf: 1024,
	}
	counter.storeValue(5)

	result := counter.TryUpdate(ctx, 10, time.Now())
	assert.Equal(t, int64(10), result) // Should fall back to local update

	// Remote push happens asynchronously.
	time.Sleep(50 * time.Millisecond)

	connector.AssertExpectations(t)
}

func TestSharedStateRegistry_UpdateCounter_GetFailure(t *testing.T) {
	registry, connector, ctx := setupTest("my-dev")

	lock := &MockLock{}
	lock.On("Unlock", mock.Anything).Return(nil)

	connector.On("Lock", mock.Anything, "my-dev/test", mock.Anything, mock.Anything).Return(lock, nil)
	connector.On("Get", mock.Anything, ConnectorMainIndex, "my-dev/test", "value", nil).
		Return([]byte(""), errors.New("get failed"))
	connector.On("Set", mock.Anything, "my-dev/test", "value", mock.Anything, mock.Anything).Return(nil)
	connector.On("PublishCounterInt64", mock.Anything, "my-dev/test", mock.Anything).Return(nil)

	counter := &counterInt64{
		registry:         registry,
		key:              "my-dev/test",
		ignoreRollbackOf: 1024,
	}
	counter.storeValue(5)

	result := counter.TryUpdate(ctx, 10, time.Now())
	assert.Equal(t, int64(10), result) // Should fall back to local update

	// Remote push happens asynchronously.
	time.Sleep(50 * time.Millisecond)

	connector.AssertExpectations(t)
	lock.AssertExpectations(t)
}

func TestSharedStateRegistry_UpdateCounter_SetFailure(t *testing.T) {
	registry, connector, ctx := setupTest("my-dev")

	lock := &MockLock{}
	lock.On("Unlock", mock.Anything).Return(nil)

	connector.On("Lock", mock.Anything, "my-dev/test", mock.Anything, mock.Anything).Return(lock, nil)
	connector.On("Get", mock.Anything, ConnectorMainIndex, "my-dev/test", "value", nil).
		Return([]byte(`{"v":5,"t":1,"b":"test"}`), nil)
	connector.On("Set", mock.Anything, "my-dev/test", "value", mock.Anything, mock.Anything).
		Return(errors.New("set failed"))
	// Background push now publishes the current value even if remote set fails.
	connector.On("PublishCounterInt64", mock.Anything, "my-dev/test", mock.Anything).Return(nil)

	counter := &counterInt64{
		registry:         registry,
		key:              "my-dev/test",
		ignoreRollbackOf: 1024,
	}
	counter.storeValue(5)

	result := counter.TryUpdate(ctx, 10, time.Now())
	assert.Equal(t, int64(10), result) // Should fall back to local update

	time.Sleep(10 * time.Millisecond)

	connector.AssertExpectations(t)
	lock.AssertExpectations(t)
}

func TestSharedStateRegistry_UpdateCounter_PublishFailure(t *testing.T) {
	registry, connector, ctx := setupTest("my-dev")

	lock := &MockLock{}
	lock.On("Unlock", mock.Anything).Return(nil)

	connector.On("Lock", mock.Anything, "my-dev/test", mock.Anything, mock.Anything).Return(lock, nil)
	connector.On("Get", mock.Anything, ConnectorMainIndex, "my-dev/test", "value", nil).
		Return([]byte(`{"v":5,"t":1,"b":"test"}`), nil)
	connector.On("Set", mock.Anything, "my-dev/test", "value", mock.Anything, mock.Anything).Return(nil)
	connector.On("PublishCounterInt64", mock.Anything, "my-dev/test", mock.Anything).
		Return(errors.New("publish failed"))

	counter := &counterInt64{
		registry:         registry,
		key:              "my-dev/test",
		ignoreRollbackOf: 1024,
	}
	counter.storeValue(5)

	result := counter.TryUpdate(ctx, 10, time.Now())
	assert.Equal(t, int64(10), result) // Should fall back to local update

	time.Sleep(10 * time.Millisecond)

	connector.AssertExpectations(t)
	lock.AssertExpectations(t)
}

func TestSharedStateRegistry_UpdateCounter_RemoteHigherValue(t *testing.T) {
	registry, connector, ctx := setupTest("my-dev")

	lock := &MockLock{}
	lock.On("Unlock", mock.Anything).Return(nil)

	remoteUpdatedAt := time.Now().UnixMilli() + 10_000
	connector.On("Lock", mock.Anything, "my-dev/test", mock.Anything, mock.Anything).Return(lock, nil)
	connector.On("Get", mock.Anything, ConnectorMainIndex, "my-dev/test", "value", nil).
		Return([]byte(fmt.Sprintf(`{"v":15,"t":%d,"b":"test"}`, remoteUpdatedAt)), nil)
	// Background publish is best-effort and may run multiple times.
	connector.On("PublishCounterInt64", mock.Anything, "my-dev/test", mock.Anything).Return(nil).Maybe()

	counter := &counterInt64{
		registry:         registry,
		key:              "my-dev/test",
		ignoreRollbackOf: 1024,
	}
	counter.storeValue(5)

	result := counter.TryUpdate(ctx, 10, time.Now())
	// Foreground path is local-only; remote reconciliation happens in background.
	assert.Equal(t, int64(10), result)

	// Allow background reconcile/push to run and adopt the higher remote value.
	assert.Eventually(t, func() bool {
		return counter.GetValue() == int64(15)
	}, 500*time.Millisecond, 10*time.Millisecond)
	// The remote writer's clock runs 10s ahead; freshness reads this
	// instance's receive time (spec §14).
	assert.WithinDuration(t, time.Now(), counter.ReportAt(), time.Second)
	assert.Less(t, counter.ReportAt().UnixMilli(), remoteUpdatedAt-5_000)

	connector.AssertExpectations(t)
	lock.AssertExpectations(t)
}

func TestSharedStateRegistry_UpdateCounter_ConcurrentUpdates(t *testing.T) {
	registry, connector, ctx := setupTest("my-dev")

	// Remote push is best-effort and deduped; for this test we only care about local correctness.
	// Provide an optional Lock expectation to avoid unexpected-call panics if a background push runs.
	connector.On("Lock", mock.Anything, "my-dev/test", mock.Anything, mock.Anything).
		Return(nil, errors.New("lock acquisition failed")).Maybe()
	// Background push also publishes best-effort for fast propagation.
	connector.On("PublishCounterInt64", mock.Anything, "my-dev/test", mock.Anything).
		Return(nil).Maybe()

	counter := &counterInt64{
		registry:         registry,
		key:              "my-dev/test",
		ignoreRollbackOf: 1024,
	}
	counter.storeValue(5)

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(val int64) {
			defer wg.Done()
			counter.TryUpdate(ctx, val, time.Now())
		}(int64(i + 10))
	}

	wg.Wait()

	assert.Equal(t, int64(19), counter.GetValue())
}

func TestSharedStateRegistry_GetCounterInt64_WatchSetup(t *testing.T) {
	registry, connector, _ := setupTest("my-dev")

	updates := make(chan CounterInt64State, 1)
	connector.On("WatchCounterInt64", mock.Anything, "my-dev/test").Return(updates, func() {}, nil)
	connector.On("Get", mock.Anything, ConnectorMainIndex, "my-dev/test", "value", nil).
		Return([]byte(`{"v":5,"t":1,"b":"test"}`), nil)

	counter := registry.GetCounterInt64("test", 1024)
	assert.NotNil(t, counter)

	// Simulate an update
	updates <- CounterInt64State{Value: 42, UpdatedAt: 2, UpdatedBy: "test"}
	time.Sleep(100 * time.Millisecond) // Give time for the update to process

	assert.Equal(t, int64(42), counter.GetValue())

	connector.AssertExpectations(t)
}

func TestSharedStateRegistry_GetCounterInt64_WatchFailure(t *testing.T) {
	registry, connector, _ := setupTest("my-dev")

	lock := &MockLock{}
	lock.On("Unlock", mock.Anything).Return(nil).Times(1)

	connector.On("Lock", mock.Anything, "my-dev/test", mock.Anything, mock.Anything).Return(lock, nil)
	connector.On("Get", mock.Anything, ConnectorMainIndex, "my-dev/test", "value", nil).
		Return([]byte(`{"v":5,"t":1,"b":"test"}`), nil)
	connector.On("Set", mock.Anything, "my-dev/test", "value", mock.Anything, mock.Anything).Return(nil)
	connector.On("PublishCounterInt64", mock.Anything, "my-dev/test", mock.Anything).Return(nil)

	connector.On("WatchCounterInt64", mock.Anything, "my-dev/test").
		Return(nil, nil, errors.New("watch setup failed"))

	counter := registry.GetCounterInt64("test", 1024)
	assert.NotNil(t, counter)
	counter.TryUpdate(context.Background(), 42, time.Now())
	assert.Equal(t, int64(42), counter.GetValue()) // Should still work with local value
}

// A held large drop is cleared by a remote reading at the head, not by an echo
// of a state this counter already had. Here the rise to 9000 was stamped, and
// the drop was held. A remote echo of 9000 with that old stamp must not clear
// the hold, so the next local reading of 2000 is admitted. Driving the
// updates directly makes the order deterministic, with no sleeps.
func TestCounterInt64_StaleRemoteEchoKeepsHeldRollback(t *testing.T) {
	registry, _, _ := setupTest("my-dev")
	counter := &counterInt64{
		registry:         registry,
		key:              "my-dev/finalized",
		ignoreRollbackOf: 1000,
	}

	counter.processNewValue(UpdateSourceTryUpdate, 9000, time.Now())
	stampOfRise := counter.updatedAtMs()

	counter.processNewValue(UpdateSourceTryUpdate, 1999, time.Now())
	assert.Equal(t, int64(9000), counter.GetValue(), "a first large drop is held")

	counter.processNewState("remote", CounterInt64State{Value: 9000, UpdatedAt: stampOfRise, UpdatedBy: "peer"})
	assert.Equal(t, int64(9000), counter.GetValue())

	counter.processNewValue(UpdateSourceTryUpdate, 2000, time.Now())
	assert.Equal(t, int64(2000), counter.GetValue(), "the stale echo must not clear the held drop")
}

// A peer can push a zero state before this counter has any state of its own.
// That must not panic, whatever the rollback tolerance.
func TestCounterInt64_RemoteStateOnFreshCounterDoesNotPanic(t *testing.T) {
	for _, ignoreRollbackOf := range []int64{0, 1000} {
		t.Run(fmt.Sprintf("ignoreRollbackOf=%d", ignoreRollbackOf), func(t *testing.T) {
			registry, _, _ := setupTest("my-dev")
			counter := &counterInt64{
				registry:         registry,
				key:              "my-dev/fresh",
				ignoreRollbackOf: ignoreRollbackOf,
			}
			assert.NotPanics(t, func() {
				counter.processNewState("remote", CounterInt64State{Value: 0, UpdatedAt: 1})
			})
			assert.Equal(t, int64(0), counter.GetValue())
		})
	}
}

// A held remote drop advances this counter's order key so its own bookkeeping
// wins the next reconcile. A push of the current value under that new key is an
// echo of this counter's own state, not a reading at the head, so it must not
// clear the hold. A reading from a peer newer than the hold still does. The local
// 8500 is a large drop from 10000 that only an intact hold (held 8000) admits.
func TestCounterInt64_OwnEchoAfterHeldRemoteDropKeepsHold(t *testing.T) {
	setup := func(t *testing.T) (*counterInt64, int64) {
		registry, _, _ := setupTest("my-dev")
		registry.instanceId = "self"
		counter := &counterInt64{registry: registry, key: "my-dev/echo", ignoreRollbackOf: 1000}
		counter.processNewValue(UpdateSourceTryUpdate, 10000, time.Now())
		riseStamp := counter.updatedAtMs()
		counter.processNewState("remote", CounterInt64State{Value: 8000, UpdatedAt: riseStamp + 10, UpdatedBy: "peer"})
		assert.Equal(t, int64(10000), counter.GetValue(), "the peer's drop is held")
		return counter, counter.updatedAtMs()
	}

	t.Run("this counter's own echo under the advanced key keeps the hold", func(t *testing.T) {
		counter, ownKey := setup(t)
		counter.processNewState("remote", CounterInt64State{Value: 10000, UpdatedAt: ownKey, UpdatedBy: "self"})
		counter.processNewValue(UpdateSourceTryUpdate, 8500, time.Now())
		assert.Equal(t, int64(8500), counter.GetValue(), "the hold survived the echo, so 8500 is admitted")
	})

	t.Run("a peer's reading newer than the hold clears it", func(t *testing.T) {
		counter, ownKey := setup(t)
		counter.processNewState("remote", CounterInt64State{Value: 10000, UpdatedAt: ownKey + 10, UpdatedBy: "peer"})
		counter.processNewValue(UpdateSourceTryUpdate, 8500, time.Now())
		assert.Equal(t, int64(10000), counter.GetValue(), "the head reading cleared the hold, so 8500 is held anew")
	})
}
