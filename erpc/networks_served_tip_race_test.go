package erpc

import (
	"context"
	"testing"
	"time"

	"github.com/erpc/erpc/architecture/evm"
	"github.com/erpc/erpc/health"
	"github.com/erpc/erpc/upstream"
	"github.com/erpc/erpc/util"
	"github.com/stretchr/testify/require"
)

// raceSteps is how many blocks the race tests run after their first honest
// vote for 50001.
const raceSteps = 40

// raceRogueAhead is the fixture the race tests share: two honest nodes and
// a rogue, all voting 50000. The rogue then votes 50001 through 50010 at
// one instant, and the clock moves past the freshness window W, so the
// rogue's first vote for 50001 is more than W old while no honest node has
// voted 50001. It returns the network, the two honest nodes, the rogue,
// and W as the network measured it.
func raceRogueAhead(t *testing.T, ctx context.Context, advance func(time.Duration)) (network *Network, honestA, honestB, rogue *upstream.Upstream, w time.Duration) {
	t.Helper()
	network, ups := setupServedTipNetworkWith(t, ctx, []servedTipFixture{
		{id: "a", chainID: 123, latestBlock: 50_000},
		{id: "b", chainID: 123, latestBlock: 50_000},
		{id: "rogue", chainID: 123, latestBlock: 50_000},
	}, nil)
	honestA, honestB, rogue = ups[0], ups[1], ups[2]
	for _, u := range ups {
		voteHead(t, network, u, 50_000)
	}
	for b := int64(50_001); b <= 50_010; b++ {
		voteHead(t, network, rogue, b)
	}
	w = health.FreshnessWindow(network.EvmBlockTime())
	advance(w + time.Second)
	return network, honestA, honestB, rogue, w
}

// raceVoteOf is one node's hash vote number and age.
func raceVoteOf(network *Network, u *upstream.Upstream) (number int64, age time.Duration) {
	v, _ := network.metricsTracker.HashVote(u)
	return v.Number, v.Age
}

// raceRunHonest moves the race on for raceSteps blocks, one second each.
// Each step both honest nodes vote every block up to 50000+k (a node that
// stayed behind the view would age and bench, which is the bug itself, not
// the race), and the rogue stays 10 blocks ahead.
func raceRunHonest(t *testing.T, network *Network, ctx context.Context, advance func(time.Duration), honestA, honestB, rogue *upstream.Upstream) {
	t.Helper()
	tr := network.metricsTracker
	rogueTop := int64(50_010)
	for k := int64(2); k <= raceSteps; k++ {
		advance(time.Second)
		for _, honest := range []*upstream.Upstream{honestA, honestB} {
			for blk := honest.EvmStatePoller().LatestBlock() + 1; blk <= 50_000+k; blk++ {
				voteHead(t, network, honest, blk)
			}
		}
		for ; rogueTop < 50_000+k+10; rogueTop++ {
			voteHead(t, network, rogue, rogueTop+1)
		}
		aNumber, aAge := raceVoteOf(network, honestA)
		bNumber, bAge := raceVoteOf(network, honestB)
		t.Logf("step %d: pinned=%d served=%d a(vote=%d age=%s benched=%v) b(vote=%d age=%s benched=%v)",
			k, pinned(network), servedHead(network, ctx).Latest, aNumber, aAge, tr.IsHeadBenched(honestA), bNumber, bAge, tr.IsHeadBenched(honestB))
	}
}

// raceAssertHonest is the end state the race must keep: the view follows the
// honest chain and neither honest node is benched.
func raceAssertHonest(t *testing.T, network *Network, ctx context.Context, honestA, honestB *upstream.Upstream) {
	t.Helper()
	tr := network.metricsTracker
	served := servedHead(network, ctx).Latest
	require.LessOrEqual(t, served, int64(50_000+raceSteps), "the view must follow the honest chain, not the rogue's lone head")
	require.False(t, tr.IsHeadBenched(honestA), "honest a at the tip is not benched")
	require.False(t, tr.IsHeadBenched(honestB), "honest b at the tip is not benched")
}

// voteHeadInGap takes block for u through intake with the test holding
// voteMu, the lock every vote takes. A header whose number rises before its
// vote (the old order) raises the number and then parks on voteMu, so the
// read below lands in the gap. Under the fix the header parks before any
// number moves, and the read sees the state before the header. Either way
// the read is the same, and the header is taken once voteMu is released.
func voteHeadInGap(t *testing.T, ctx context.Context, network *Network, u *upstream.Upstream, block int64, w time.Duration) {
	t.Helper()
	h := polledHead(t, "a", uint64(block))
	network.intake.voteMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		network.intake.Observe(evm.Observation{Upstream: u.Id(), Header: h, Kind: evm.HeaderPolled, SentAt: time.Now(), RecvAt: time.Now()})
	}()
	for deadline := time.Now().Add(100 * time.Millisecond); u.EvmStatePoller().LatestBlock() < block && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	_ = servedHead(network, ctx)
	_ = network.EvmHashVoters("", w)
	network.intake.voteMu.Unlock()
	<-done
	evm.SyncTrackersForTest(network.appCtx, network)
}

// TestServedTipRace_NumberBeforeVote is the gap through intake: honest a's
// header for 50001 is taken through intake with its vote held back. The old order set a's number
// before its vote, so a read in between aged both honest votes at once, and
// the rogue alone backed the view. The assertions state the right result.
func TestServedTipRace_NumberBeforeVote(t *testing.T) {
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	util.SetupMocksForEvmStatePoller()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	advance := pinServedTipClock(t)

	network, honestA, honestB, rogue, w := raceRogueAhead(t, ctx, advance)
	voteHeadInGap(t, ctx, network, honestA, 50_001, w)

	raceRunHonest(t, network, ctx, advance, honestA, honestB, rogue)
	raceAssertHonest(t, network, ctx, honestA, honestB)
}

// TestServedTipRace_Leapfrog is the leapfrog case through intake: honest a
// votes 50001 in full, then honest b skips from 50000 to 50002 with a
// its vote held back. The rogue's votes for 50002 are more than W old, so the
// old order aged b from them and benched it in the gap.
func TestServedTipRace_Leapfrog(t *testing.T) {
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	util.SetupMocksForEvmStatePoller()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	advance := pinServedTipClock(t)

	network, honestA, honestB, rogue, w := raceRogueAhead(t, ctx, advance)
	voteHead(t, network, honestA, 50_001)
	voteHeadInGap(t, ctx, network, honestB, 50_002, w)

	raceRunHonest(t, network, ctx, advance, honestA, honestB, rogue)
	raceAssertHonest(t, network, ctx, honestA, honestB)
}

// TestServedTipRace_SharedNumberRise is the route the vote order does not
// close (bug log 219, open). The rogue's votes for 50002 are more than W old,
// honest a and b both vote 50001, and then one honest number (a's) rises to
// 50002 from shared state with no vote. No honest node has voted 50002, and
// the leader is more than W ahead. The rise moves the lag reference, so both
// honest votes age from the rogue's old vote, and the rogue alone backs the
// view. The test logs the view in that state, then runs the honest chain on.
// Skipped while it is open; remove the skip to reproduce it.
func TestServedTipRace_SharedNumberRise(t *testing.T) {
	t.Skip("open, bug log 219: one honest number raised with no vote takes the view when no honest node has voted that block yet")
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	util.SetupMocksForEvmStatePoller()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	advance := pinServedTipClock(t)

	network, honestA, honestB, rogue, _ := raceRogueAhead(t, ctx, advance)
	voteHead(t, network, honestA, 50_001)
	voteHead(t, network, honestB, 50_001)
	honestA.EvmStatePoller().SuggestLatestBlock(50_002, time.Now())
	evm.SyncTrackersForTest(network.appCtx, network)
	aNumber, aAge := raceVoteOf(network, honestA)
	bNumber, bAge := raceVoteOf(network, honestB)
	t.Logf("a's number is 50002 with no vote: pinned=%d served=%d a(vote=%d age=%s) b(vote=%d age=%s)",
		pinned(network), servedHead(network, ctx).Latest, aNumber, aAge, bNumber, bAge)

	// The honest headers for 50002 arrive a moment later and vote it.
	advance(time.Second)
	voteHead(t, network, honestA, 50_002)
	voteHead(t, network, honestB, 50_002)
	t.Logf("after the honest headers for 50002: served=%d", servedHead(network, ctx).Latest)

	raceRunHonest(t, network, ctx, advance, honestA, honestB, rogue)
	raceAssertHonest(t, network, ctx, honestA, honestB)
}
