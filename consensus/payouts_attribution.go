package consensus

import (
	"context"
	"slices"

	"github.com/erpc/erpc/common"
)

// attributeWinner makes the winner the first member of its group in routed
// order. Otherwise it is the first of the largest answers to arrive or, for
// an agreed error, the member with the lowest upstream id. Provider pay
// follows the named upstream, so neither may decide it.
//
// It swaps the answer, not only the name. A group can hold answers that
// differ in ignored fields, and the named upstream must be the one whose
// answer the client gets.
//
// With disputeFallbackTag, size does not count: it is the raw size, so an
// upstream could pad an agreed answer with whitespace, or with an ignored
// field, to be named. Without the setting, only answers as large as the
// winner qualify, so the client still gets one of the largest.
//
// A group of missing data can mix upstreams that answered empty, for a
// markEmptyAsErrorMethods method, with ones that lack the data. There the
// first empty answer wins, because it is an answer: routed order must not
// decide between null and an error. Without consensus, eRPC also moves past
// missing data and serves the empty answer. Only answers that arrived before
// the round ended count; disputeFallbackTag makes it wait for all of them, up
// to the wait limits.
func (e *executor) attributeWinner(ctx context.Context, winner *slotResult, analysis *consensusAnalysis) {
	if winner == nil || analysis == nil {
		return
	}
	routed, _ := ctx.Value(routedOrderKey{}).([]common.Upstream)
	group, current := winningMember(winner, analysis)
	if group == nil {
		return
	}
	onlyEmpty := winner.Result == nil && slices.ContainsFunc(group.Results, answeredEmpty)
	for _, u := range routed {
		for _, r := range group.Results {
			if r == nil || r.Upstream == nil || r.Upstream.Id() != u.Id() {
				continue
			}
			switch {
			case winner.Result != nil && r.Err == nil && r.Result != nil &&
				(e.disputeFallbackTag != "" || r.CachedResponseSize == current.CachedResponseSize):
				winner.Result = r.Result
				return
			case winner.Result == nil && r.Err != nil && (!onlyEmpty || answeredEmpty(r)):
				winner.Error = r.Err
				return
			}
		}
	}
}

// answeredEmpty reports that r is an empty answer turned into missing data.
func answeredEmpty(r *execResult) bool {
	if r == nil {
		return false
	}
	_, _, ok := common.ReplacedEmptyAnswer(r.Err)
	return ok
}

// winningMember finds the member that winner's answer or error came from. An
// error the round made itself, such as a dispute, came from no member.
func winningMember(winner *slotResult, analysis *consensusAnalysis) (*responseGroup, *execResult) {
	for _, g := range analysis.groups {
		for _, r := range g.Results {
			if r == nil {
				continue
			}
			if winner.Result != nil && r.Result == winner.Result ||
				winner.Result == nil && winner.Error != nil && r.Err == winner.Error {
				return g, r
			}
		}
	}
	return nil, nil
}
