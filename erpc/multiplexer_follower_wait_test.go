package erpc

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/h2non/gock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const followerWaitBalanceBody = `{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","latest"]}`

// mockSlowBalanceUpstream answers every eth_getBalance after delay and counts the calls.
func mockSlowBalanceUpstream(delay time.Duration, calls *atomic.Int32) {
	gock.New("http://rpc1.localhost").
		Post("").
		Filter(func(r *http.Request) bool {
			body := util.SafeReadBody(r)
			if strings.Contains(body, "eth_getBalance") {
				calls.Add(1)
				return true
			}
			return false
		}).
		Persist().
		Reply(200).
		Delay(delay).
		JSON(map[string]interface{}{"jsonrpc": "2.0", "id": 1, "result": "0x10"})
}

// TestMultiplexerFollower_LeaderClientCancelled_FollowerGetsResult pins that a
// live follower is not failed by the leader's client cancelling. The leader
// is cancelled while its upstream call is in flight; the follower must still
// receive an answer, promptly after the upstream answers.
func TestMultiplexerFollower_LeaderClientCancelled_FollowerGetsResult(t *testing.T) {
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	util.SetupMocksForEvmStatePoller()

	var upstreamCalls atomic.Int32
	mockSlowBalanceUpstream(400*time.Millisecond, &upstreamCalls)

	bg, cancelBg := context.WithCancel(context.Background())
	defer cancelBg()
	network := setupTestNetworkForMultiplexer(t, bg)

	leaderCtx, cancelLeader := context.WithCancel(bg)
	leaderDone := make(chan error, 1)
	go func() {
		req := common.NewNormalizedRequest([]byte(followerWaitBalanceBody))
		_, err := network.Forward(leaderCtx, req)
		leaderDone <- err
	}()
	time.Sleep(50 * time.Millisecond)

	followerStart := time.Now()
	followerDone := make(chan struct{})
	var followerResp *common.NormalizedResponse
	var followerErr error
	go func() {
		defer close(followerDone)
		followerReq := common.NewNormalizedRequest([]byte(followerWaitBalanceBody))
		followerResp, followerErr = network.Forward(bg, followerReq)
	}()

	// Cancel the leader while its 400ms upstream call is still in flight.
	time.Sleep(100 * time.Millisecond)
	cancelLeader()
	<-leaderDone

	select {
	case <-followerDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("follower still waiting 5s after the leader's client cancelled")
	}
	followerElapsed := time.Since(followerStart)
	if followerResp != nil {
		followerResp.Release()
	}

	assert.NoError(t, followerErr, "a live follower must not inherit the leader's client cancel")
	assert.Less(t, followerElapsed, 2*time.Second, "follower waited %s", followerElapsed)
}

// TestMultiplexerFollower_LeaderEarlyRefusal_FollowersReleasedAtOnce pins that a
// leader which returns on an early error path releases its followers at once,
// not at the followers' own deadline. The upstream ignores the method, so the
// leader refuses before any dispatch.
func TestMultiplexerFollower_LeaderEarlyRefusal_FollowersReleasedAtOnce(t *testing.T) {
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	util.SetupMocksForEvmStatePoller()

	bg, cancelBg := context.WithCancel(context.Background())
	defer cancelBg()
	network := setupTestNetworkForMultiplexer(t, bg)

	const herd = 20
	var wg sync.WaitGroup
	elapsed := make([]time.Duration, herd)
	for i := 0; i < herd; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			deadline, cancel := context.WithTimeout(bg, 30*time.Second)
			defer cancel()
			start := time.Now()
			_, _ = network.Forward(deadline, common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":1,"method":"eth_madeUpMethod","params":[]}`)))
			elapsed[idx] = time.Since(start)
		}(i)
	}
	wg.Wait()

	for i, d := range elapsed {
		assert.Less(t, d, 2*time.Second, "request %d waited %s on an early refusal", i, d)
	}
}

// TestMultiplexerFollower_HerdReturnsInUpstreamTime pins that identical
// concurrent requests all return within the upstream's time plus a small
// margin, with one upstream call.
func TestMultiplexerFollower_HerdReturnsInUpstreamTime(t *testing.T) {
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	util.SetupMocksForEvmStatePoller()

	var upstreamCalls atomic.Int32
	mockSlowBalanceUpstream(200*time.Millisecond, &upstreamCalls)

	bg, cancelBg := context.WithCancel(context.Background())
	defer cancelBg()
	network := setupTestNetworkForMultiplexer(t, bg)

	const herd = 30
	var wg sync.WaitGroup
	elapsed := make([]time.Duration, herd)
	errs := make([]error, herd)
	for i := 0; i < herd; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			start := time.Now()
			resp, err := network.Forward(bg, common.NewNormalizedRequest([]byte(followerWaitBalanceBody)))
			elapsed[idx] = time.Since(start)
			errs[idx] = err
			if resp != nil {
				resp.Release()
			}
		}(i)
	}
	wg.Wait()

	for i := 0; i < herd; i++ {
		require.NoError(t, errs[i], "request %d", i)
		assert.Less(t, elapsed[i], 1500*time.Millisecond, "request %d took %s; upstream is 200ms", i, elapsed[i])
	}
	assert.LessOrEqual(t, int(upstreamCalls.Load()), 2, "identical herd should share one upstream call")
}
