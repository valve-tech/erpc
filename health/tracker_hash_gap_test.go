package health

import (
	"context"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
)

// TestTrackerHashAge_NumberBeforeVote is the gap inside one head report: a
// node's number reaches the tracker (SetLatestBlockNumber) before its hash
// vote for the same header (RecordHashVote). Its age must not start from
// the rogue's earlier vote for that header, which would make a node that
// is current look stale the moment it reports. The rogue votes one block
// more than W before the honest node's report, on a chain of blockTime
// blocks; W is the window the tracker measured.
func TestTrackerHashAge_NumberBeforeVote(t *testing.T) {
	for _, blockTime := range []time.Duration{750 * time.Millisecond, 2 * time.Second} {
		t.Run(blockTime.String()+" blocks", func(t *testing.T) {
			tracker := NewTracker(&log.Logger, "test-project", 5*time.Minute)
			tracker.Bootstrap(context.Background())
			clock := time.Unix(1_700_000_000, 0)
			tracker.SetClockForTest(func() time.Time { return clock })
			live := common.NewFakeUpstream("live")
			trailing := common.NewFakeUpstream("trailing")
			rogue := common.NewFakeUpstream("rogue")
			all := []common.Upstream{live, trailing, rogue}
			// ts is the header timestamp of block n on the chain's pace; a
			// poll reports it with its number and vote.
			ts := func(n int64) int64 { return 1_700_000_000 + int64(time.Duration(n)*blockTime/time.Second) }
			report := func(u common.Upstream, n int64) {
				tracker.SetLatestBlockNumber(u, n, ts(n))
				tracker.RecordHashVote(u, n, false)
			}

			// Warm-up: every node reports and votes each block, so the network
			// learns its block time.
			const warm = 40
			for n := int64(1); n <= warm; n++ {
				clock = clock.Add(blockTime)
				for _, u := range all {
					report(u, n)
				}
			}
			measured := tracker.GetNetworkBlockTime(live.NetworkId())
			require.InDelta(t, float64(blockTime), float64(measured), float64(blockTime)/4, "the measured block time follows the chain's pace")
			w := FreshnessWindow(measured)

			// The rogue votes warm+1 first, more than W before the honest node
			// reports it; the honest pair still stands at warm.
			clock = clock.Add(blockTime)
			for n := int64(warm + 1); n <= warm+10; n++ {
				report(rogue, n)
			}
			clock = clock.Add(w + time.Second)

			// The gap: live's number reaches the tracker, then the chain
			// tracker reads the ages, then live's vote arrives.
			tracker.SetLatestBlockNumber(live, warm+1, ts(warm+1))
			age := mustHashAge(t, tracker, live)
			require.Less(t, age, w, "a node's age must not start from the rogue's earlier vote for a block the node has just reported by number (W=%s)", w)

			tracker.RecordHashVote(live, warm+1, false)
			require.Zero(t, mustHashAge(t, tracker, live), "a node at the lag reference has no age")
		})
	}
}

// mustHashAge is ups's hash age, failing the test when it has none.
func mustHashAge(t *testing.T, tracker *Tracker, ups common.Upstream) time.Duration {
	t.Helper()
	v, ok := tracker.HashVote(ups)
	require.True(t, ok, "%s has a hash age", ups.Id())
	return v.Age
}
