package consensus

import (
	"testing"

	"github.com/erpc/erpc/common"
	"github.com/stretchr/testify/require"
)

func quotaUps(specs ...struct {
	id   string
	tags []string
}) []common.Upstream {
	out := make([]common.Upstream, len(specs))
	for i, s := range specs {
		out[i] = common.NewFakeUpstream(s.id, common.WithTags(s.tags...))
	}
	return out
}

func idsOf(ups []common.Upstream) []string {
	out := make([]string, len(ups))
	for i, u := range ups {
		out[i] = u.Id()
	}
	return out
}

func TestReorderForParticipantQuota(t *testing.T) {
	type spec = struct {
		id   string
		tags []string
	}

	t.Run("disabled: nil requirements is a no-op", func(t *testing.T) {
		ups := quotaUps(spec{"a", nil}, spec{"b", nil})
		got := reorderForParticipantQuota(ups, nil)
		require.Equal(t, []string{"a", "b"}, idsOf(got))
	})

	t.Run("promotes a tag match into the front window", func(t *testing.T) {
		// Selection order puts the us-east upstream last; a min-1 quota on
		// region:us must pull it forward so a small maxParticipants includes it.
		ups := quotaUps(
			spec{"fast-eu", []string{"region:eu"}},
			spec{"mid-eu", []string{"region:eu"}},
			spec{"slow-us", []string{"region:us"}},
		)
		reqs := []*common.ConsensusRequiredParticipant{{Tag: "region:us", MinParticipants: 1}}
		got := idsOf(reorderForParticipantQuota(ups, reqs))
		require.Equal(t, "slow-us", got[0], "the only region:us upstream must be front-loaded")
		require.ElementsMatch(t, []string{"fast-eu", "mid-eu", "slow-us"}, got, "no upstream lost or duplicated")
	})

	t.Run("preserves order when quota already satisfied at the front", func(t *testing.T) {
		ups := quotaUps(
			spec{"us1", []string{"region:us"}},
			spec{"eu1", []string{"region:eu"}},
			spec{"us2", []string{"region:us"}},
		)
		reqs := []*common.ConsensusRequiredParticipant{{Tag: "region:us", MinParticipants: 1}}
		// us1 already matches at position 0 → no reordering needed.
		require.Equal(t, []string{"us1", "eu1", "us2"}, idsOf(reorderForParticipantQuota(ups, reqs)))
	})

	t.Run("min>1 promotes multiple matches in incoming order", func(t *testing.T) {
		ups := quotaUps(
			spec{"eu1", []string{"region:eu"}},
			spec{"us1", []string{"region:us"}},
			spec{"eu2", []string{"region:eu"}},
			spec{"us2", []string{"region:us"}},
		)
		reqs := []*common.ConsensusRequiredParticipant{{Tag: "region:us", MinParticipants: 2}}
		got := idsOf(reorderForParticipantQuota(ups, reqs))
		require.Equal(t, []string{"us1", "us2", "eu1", "eu2"}, got)
	})

	t.Run("best-effort when group smaller than min", func(t *testing.T) {
		ups := quotaUps(
			spec{"eu1", []string{"region:eu"}},
			spec{"us1", []string{"region:us"}},
		)
		reqs := []*common.ConsensusRequiredParticipant{{Tag: "region:us", MinParticipants: 3}}
		got := idsOf(reorderForParticipantQuota(ups, reqs))
		require.Equal(t, []string{"us1", "eu1"}, got, "promotes the one match it has; rest follow")
	})

	t.Run("multiple requirements front-load both groups", func(t *testing.T) {
		ups := quotaUps(
			spec{"public1", []string{"tier:public"}},
			spec{"public2", []string{"tier:public"}},
			spec{"paid1", []string{"tier:paid"}},
			spec{"region-us", []string{"region:us", "tier:public"}},
		)
		reqs := []*common.ConsensusRequiredParticipant{
			{Tag: "tier:paid", MinParticipants: 1},
			{Tag: "region:us", MinParticipants: 1},
		}
		got := idsOf(reorderForParticipantQuota(ups, reqs))
		// paid1 promoted for the first req, region-us for the second; the two
		// tier:public upstreams keep their order behind them.
		require.Equal(t, []string{"paid1", "region-us", "public1", "public2"}, got)
	})

	t.Run("glob tag pattern matches", func(t *testing.T) {
		ups := quotaUps(
			spec{"eu", []string{"region:eu-west"}},
			spec{"us", []string{"region:us-east"}},
		)
		reqs := []*common.ConsensusRequiredParticipant{{Tag: "region:us-*", MinParticipants: 1}}
		require.Equal(t, []string{"us", "eu"}, idsOf(reorderForParticipantQuota(ups, reqs)))
	})

	t.Run("no match leaves the list untouched", func(t *testing.T) {
		ups := quotaUps(spec{"a", []string{"region:eu"}}, spec{"b", []string{"region:eu"}})
		reqs := []*common.ConsensusRequiredParticipant{{Tag: "region:ap", MinParticipants: 1}}
		require.Equal(t, []string{"a", "b"}, idsOf(reorderForParticipantQuota(ups, reqs)))
	})
}

// The pool is the first maxParticipants routed upstreams, the ones the slots
// draw. A zero or negative maxParticipants still spawns one slot, so the pool
// keeps one.
func TestParticipantPool(t *testing.T) {
	ups := quotaUps(
		struct {
			id   string
			tags []string
		}{"a", nil},
		struct {
			id   string
			tags []string
		}{"b", nil},
		struct {
			id   string
			tags []string
		}{"c", nil},
	)
	for _, tc := range []struct {
		name string
		max  int
		want []string
	}{
		{"fewer slots than upstreams", 2, []string{"a", "b"}},
		{"slots cover every upstream", 5, []string{"a", "b", "c"}},
		{"zero slots still keeps the first", 0, []string{"a"}},
		{"negative slots still keeps the first", -3, []string{"a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := participantPool(ups, tc.max)
			require.Len(t, pool, len(tc.want))
			for _, id := range tc.want {
				require.Contains(t, pool, id)
			}
		})
	}
	require.Empty(t, participantPool(nil, 3), "no routed upstreams, no pool")
}
