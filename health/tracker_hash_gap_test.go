package health

import (
	"context"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
)

// hashGapBlockTimes are the block times the hash age tests run at.
var hashGapBlockTimes = []time.Duration{750 * time.Millisecond, 2 * time.Second, 12 * time.Second}

// hashGapChain drives a tracker on one chain under a pinned clock. Block n
// carries the header timestamp of its place on the chain's pace.
type hashGapChain struct {
	tracker   *Tracker
	clock     time.Time
	blockTime time.Duration
}

func newHashGapChain(blockTime time.Duration) *hashGapChain {
	tracker := NewTracker(&log.Logger, "test-project", 5*time.Minute)
	tracker.Bootstrap(context.Background())
	c := &hashGapChain{tracker: tracker, clock: time.Unix(1_700_000_000, 0), blockTime: blockTime}
	tracker.SetClockForTest(func() time.Time { return c.clock })
	return c
}

func (c *hashGapChain) ts(n int64) int64 {
	return 1_700_000_000 + int64(time.Duration(n)*c.blockTime/time.Second)
}

// report takes a poll of u at block n in intake's order: the vote, then the
// number of the same header.
func (c *hashGapChain) report(u common.Upstream, n int64) {
	c.tracker.RecordHashVote(u, n, false)
	c.tracker.SetLatestBlockNumber(u, n, c.ts(n))
}

// raise moves u's number to n with no vote: a client's answer or shared state.
func (c *hashGapChain) raise(u common.Upstream, n int64) {
	c.tracker.SetLatestBlockNumber(u, n, c.ts(n))
}

// warm has every node in all report each of blocks 1 through n.
func (c *hashGapChain) warm(all []common.Upstream, n int64) {
	for b := int64(1); b <= n; b++ {
		c.clock = c.clock.Add(c.blockTime)
		for _, u := range all {
			c.report(u, b)
		}
	}
}

// age is u's hash age now, failing the test when it has none.
func (c *hashGapChain) age(t *testing.T, u common.Upstream) time.Duration {
	t.Helper()
	v, ok := c.tracker.HashVote(u)
	require.True(t, ok, "%s has a hash age", u.Id())
	return v.Age
}

// TestTrackerHashAge_VoteBeforeNumber pins the order intake now takes: a
// node's vote for a header reaches the tracker before its number. A node
// that votes a block above the lag reference is not behind it, so its age
// stays zero at the read between the two calls and after the second.
func TestTrackerHashAge_VoteBeforeNumber(t *testing.T) {
	for _, blockTime := range hashGapBlockTimes {
		t.Run(blockTime.String()+" blocks", func(t *testing.T) {
			c := newHashGapChain(blockTime)
			live, trailing, rogue := common.NewFakeUpstream("live"), common.NewFakeUpstream("trailing"), common.NewFakeUpstream("rogue")
			const warm = 40
			c.warm([]common.Upstream{live, trailing, rogue}, warm)
			w := FreshnessWindow(c.tracker.GetNetworkBlockTime(live.NetworkId()))

			// The rogue's votes are more than W old when live reports the next block.
			c.clock = c.clock.Add(blockTime)
			for n := int64(warm + 1); n <= warm+10; n++ {
				c.report(rogue, n)
			}
			c.clock = c.clock.Add(w + time.Second)

			c.tracker.RecordHashVote(live, warm+1, false)
			require.Zero(t, c.age(t, live), "a vote above the reference has no age (W=%s)", w)
			c.tracker.SetLatestBlockNumber(live, warm+1, c.ts(warm+1))
			require.Zero(t, c.age(t, live), "a node that reported its number and vote has no age (W=%s)", w)
		})
	}
}

// TestTrackerHashAge_SilentNumberRise: a node stops voting at block warm,
// but its number keeps rising with the chain (a client's answers). It is
// behind the reference, so its hash age starts at the first vote above its
// own, and it stops being fresh within W of that vote. Its number rising
// must not restart the age.
func TestTrackerHashAge_SilentNumberRise(t *testing.T) {
	for _, blockTime := range hashGapBlockTimes {
		t.Run(blockTime.String()+" blocks", func(t *testing.T) {
			c := newHashGapChain(blockTime)
			live, trailing, silent := common.NewFakeUpstream("live"), common.NewFakeUpstream("trailing"), common.NewFakeUpstream("silent")
			const warm = 40
			c.warm([]common.Upstream{live, trailing, silent}, warm)
			w := FreshnessWindow(c.tracker.GetNetworkBlockTime(live.NetworkId()))

			var firstVote time.Time
			for k := int64(1); k <= 40; k++ {
				c.clock = c.clock.Add(blockTime)
				c.report(live, warm+k)
				c.report(trailing, warm+k)
				c.raise(silent, warm+k)
				if firstVote.IsZero() {
					firstVote = c.clock
				}
				if since := c.clock.Sub(firstVote); since > w {
					require.Greater(t, c.age(t, silent), w, "silent is stale %s after the first vote above it (W=%s)", since, w)
					return
				}
			}
			t.Fatalf("the window never passed")
		})
	}
}

// TestTrackerHashAge_ReorgKeepsSilentStale: two nodes. The live node keeps
// voting, the silent one stops at block warm but its number keeps rising. A
// reorg drops the first votes above a head that still keeps the votes that
// made the silent node stale. A reorg must not make it fresh again.
func TestTrackerHashAge_ReorgKeepsSilentStale(t *testing.T) {
	for _, blockTime := range hashGapBlockTimes {
		t.Run(blockTime.String()+" blocks", func(t *testing.T) {
			c := newHashGapChain(blockTime)
			live, silent := common.NewFakeUpstream("live"), common.NewFakeUpstream("silent")
			const warm = 40
			c.warm([]common.Upstream{live, silent}, warm)
			w := FreshnessWindow(c.tracker.GetNetworkBlockTime(live.NetworkId()))

			// Eight blocks on: the silent node is past W behind its first vote above warm.
			const steps = 8
			for k := int64(1); k <= steps; k++ {
				c.clock = c.clock.Add(blockTime)
				c.report(live, warm+k)
				c.raise(silent, warm+k)
			}
			require.Greater(t, c.age(t, silent), w, "precondition: silent is stale before the reorg (W=%s)", w)

			// The reorg rewinds to warm+3: votes above it go, the ones at or below stay.
			c.tracker.RewindFirstVotes(live.NetworkId(), warm+3)
			require.Greater(t, c.age(t, silent), w, "a reorg must not make a stale node fresh (W=%s)", w)
		})
	}
}
