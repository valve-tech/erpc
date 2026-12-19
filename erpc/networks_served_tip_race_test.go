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

// TestServedTipRace_NumberBeforeVote reproduces the gap inside one head
// report: a node's number reaches the tracker (ObserveHead) before its hash
// vote for the same header (RecordHashVote). A chain tracker read in that
// gap sees the honest node behind the corroborated head, with its age
// backdated to the rogue's first vote. Both honest votes look stale, Need
// falls to one, and the rogue alone backs the view, which then stands at
// the rogue's head with the honest nodes benched. The assertions state the
// right result; on the current code they fail.
func TestServedTipRace_NumberBeforeVote(t *testing.T) {
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	util.SetupMocksForEvmStatePoller()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	advance := pinServedTipClock(t)

	network, honestA, honestB, rogue, w := raceRogueAhead(t, ctx, advance)
	tr := network.metricsTracker
	t.Logf("W = %s, block time = %s", w, network.EvmBlockTime())

	// The gap: a's number is set, the chain tracker reads the voters, and
	// only then does a's vote for 50001 arrive.
	require.True(t, honestA.EvmStatePoller().ObserveHead(50_001, servedTipClock()), "a's number is taken")
	evm.SyncTrackersForTest(network.appCtx, network)
	aNumber, aAge := raceVoteOf(network, honestA)
	bNumber, bAge := raceVoteOf(network, honestB)
	t.Logf("in the gap: pinned=%d a(vote=%d age=%s) b(vote=%d age=%s) rogue benched=%v",
		pinned(network), aNumber, aAge, bNumber, bAge, tr.IsHeadBenched(rogue))
	voteHead(t, network, honestA, 50_001)

	raceRunHonest(t, network, ctx, advance, honestA, honestB, rogue)
	raceAssertHonest(t, network, ctx, honestA, honestB)
}

// TestServedTipRace_LateSecondVoter is the wider case: honest a has
// reported and voted 50001 in full, and honest b is still at 50000 because
// its poll comes later. It logs b's age and the voters' Need at that
// moment, then runs the same race on.
func TestServedTipRace_LateSecondVoter(t *testing.T) {
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	util.SetupMocksForEvmStatePoller()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	advance := pinServedTipClock(t)

	network, honestA, honestB, rogue, w := raceRogueAhead(t, ctx, advance)
	tr := network.metricsTracker
	t.Logf("W = %s, block time = %s", w, network.EvmBlockTime())

	voteHead(t, network, honestA, 50_001)
	aNumber, aAge := raceVoteOf(network, honestA)
	bNumber, bAge := raceVoteOf(network, honestB)
	voters := network.EvmHashVoters("", w)
	t.Logf("a reported: pinned=%d a(vote=%d age=%s) b(vote=%d age=%s benched=%v) need=%d hash=%v",
		pinned(network), aNumber, aAge, bNumber, bAge, tr.IsHeadBenched(honestB), voters.Need, voters.Hash)

	raceRunHonest(t, network, ctx, advance, honestA, honestB, rogue)
	raceAssertHonest(t, network, ctx, honestA, honestB)
}
