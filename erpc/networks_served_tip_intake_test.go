package erpc

import (
	"context"
	"testing"
	"time"

	"github.com/erpc/erpc/architecture/evm"
	"github.com/erpc/erpc/upstream"
	"github.com/erpc/erpc/util"
	"github.com/stretchr/testify/require"
)

// voteBranch takes block of branch tag for u through intake as a poll, and
// waits until the counter holds it. It reports whether it does.
func voteBranch(t *testing.T, network *Network, u *upstream.Upstream, tag string, block int64) bool {
	t.Helper()
	h := polledHead(t, tag, uint64(block))
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		network.intake.Observe(evm.Observation{Upstream: u.Id(), Header: h, Kind: evm.HeaderPolled, SentAt: time.Now(), RecvAt: time.Now()})
		if u.EvmStatePoller().LatestBlock() >= block {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
	}
}

// TestServedTipReorg_StaleAnswerAfterRewindVotesNothing is the reorg trigger
// through intake: three nodes take branch a at 50008, the chain reorgs to
// branch b at 50007, and the counters rewind. Two answers for 50008 of branch
// a, sent before the rewind, then arrive. The counter ignores each rise, so
// the header must take no vote, and the view must stay on 50007.
func TestServedTipReorg_StaleAnswerAfterRewindVotesNothing(t *testing.T) {
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	util.SetupMocksForEvmStatePoller()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	network, ups := setupServedTipNetworkWith(t, ctx, []servedTipFixture{
		{id: "a", chainID: 123, latestBlock: 50_000},
		{id: "b", chainID: 123, latestBlock: 50_000},
		{id: "c", chainID: 123, latestBlock: 50_000},
	}, nil)
	for _, u := range ups {
		require.True(t, voteBranch(t, network, u, "a", 50_008), "%s takes branch a at 50008", u.Id())
	}

	// The drop is stamped in whole milliseconds, so the answers' evidence
	// must be a millisecond older than the rewind.
	sentBefore := time.Now()
	time.Sleep(3 * time.Millisecond)
	for _, u := range ups {
		u.EvmStatePoller().RewindLatestBlock(50_007)
	}
	for _, u := range ups {
		require.True(t, voteBranch(t, network, u, "b", 50_007), "%s takes branch b at 50007", u.Id())
	}
	for _, u := range ups[:2] {
		network.intake.Observe(evm.Observation{Upstream: u.Id(), Header: polledHead(t, "a", 50_008), Kind: evm.HeaderPolled, SentAt: sentBefore, RecvAt: time.Now()})
	}
	evm.SyncTrackersForTest(network.appCtx, network)

	for _, u := range ups[:2] {
		require.Equal(t, int64(50_007), u.EvmStatePoller().LatestBlock(), "%s's counter stays on 50007", u.Id())
		v, _ := network.metricsTracker.HashVote(u)
		require.LessOrEqual(t, v.Number, int64(50_007), "%s's stale answer for 50008 takes no vote", u.Id())
	}
	require.Equal(t, int64(50_007), servedHead(network, ctx).Latest, "the view stays on the reorged block, not the reverted 50008")
}

// TestServedTipRace_DuplicateWaitsForItsVote: a duplicate of a header whose
// vote is in flight must not raise the number before the vote. The test
// holds voteMu, which is how acceptVote holds it while it accepts and records
// a vote, so the header is accepted but not yet recorded. The duplicate is
// then taken; it must wait for the vote instead of raising the number.
func TestServedTipRace_DuplicateWaitsForItsVote(t *testing.T) {
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	util.SetupMocksForEvmStatePoller()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	network, ups := setupServedTipNetworkWith(t, ctx, []servedTipFixture{
		{id: "a", chainID: 123, latestBlock: 50_000},
		{id: "b", chainID: 123, latestBlock: 50_000},
	}, nil)
	u := ups[0]
	h := polledHead(t, "a", 50_001)
	in := network.intake

	in.voteMu.Lock()
	require.True(t, in.accept(u.Id(), h, false, false), "the first header is accepted")
	duplicate := make(chan struct{})
	go func() {
		defer close(duplicate)
		in.Observe(evm.Observation{Upstream: u.Id(), Header: h, Kind: evm.HeaderPolled, SentAt: time.Now(), RecvAt: time.Now()})
	}()
	select {
	case <-duplicate:
		in.voteMu.Unlock()
		t.Fatal("the duplicate finished while its vote was in flight, so it raised the number before the vote")
	case <-time.After(100 * time.Millisecond):
	}
	require.Less(t, u.EvmStatePoller().LatestBlock(), int64(50_001), "no number ahead of the vote")
	in.recordHashVote(u, h.Cursor(), false)
	in.voteMu.Unlock()
	<-duplicate
	require.Equal(t, int64(50_001), u.EvmStatePoller().LatestBlock(), "the duplicate raises the number once the vote is in")
}
