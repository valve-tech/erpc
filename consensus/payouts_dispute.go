package consensus

import (
	"context"

	"github.com/erpc/erpc/common"
)

// This file holds disputeFallbackTag: what a round does when it cannot agree
// and the policy names a trusted tag. Without the setting nothing changes.

type routedOrderKey struct{}

// withRoutedOrder keeps the request's routed order. Run reorders the
// request's upstreams to meet the participant quotas, so the order is lost
// after that.
func withRoutedOrder(ctx context.Context, ups []common.Upstream) context.Context {
	return context.WithValue(ctx, routedOrderKey{}, ups)
}

// disputeOutcome is what disputeFallbackTag decided for an unresolved round.
type disputeOutcome struct {
	served           *slotResult // the client's answer; nil when nobody gave one
	upstreamID       string
	withoutReference bool // no trusted upstream gave an answer
}

// isDisagreement reports a round whose participants did not agree.
func isDisagreement(r *slotResult) bool {
	return r != nil && r.Error != nil && common.HasErrorCode(r.Error,
		common.ErrCodeConsensusDispute, common.ErrCodeConsensusCompositionDispute)
}

// isUnresolved reports a round with no winner: a disagreement, or too few
// participants.
func isUnresolved(r *slotResult) bool {
	return isDisagreement(r) ||
		r != nil && r.Error != nil && common.HasErrorCode(r.Error, common.ErrCodeConsensusLowParticipants)
}

// isAnswer reports whether group g holds answers. A revert is the chain's
// answer. Missing data and infrastructure errors are not: that upstream was
// unavailable.
func isAnswer(g *responseGroup, r *execResult) bool {
	if g == nil || r == nil || r.Upstream == nil {
		return false
	}
	switch g.ResponseType {
	case ResponseTypeNonEmpty, ResponseTypeEmpty:
		return r.Err == nil && r.Result != nil
	case ResponseTypeConsensusError:
		return r.Err != nil && !common.HasErrorCode(r.Err, common.ErrCodeEndpointMissingData)
	default:
		return false
	}
}

// settleDispute picks the client's answer for an unresolved round: the first
// answer in routed order from an upstream with the trusted tag, else the
// first answer in routed order. It returns nil when the setting is off or
// the round has a winner.
func (e *executor) settleDispute(ctx context.Context, winner *slotResult, analysis *consensusAnalysis) *disputeOutcome {
	if e.disputeFallbackTag == "" || analysis == nil || !isUnresolved(winner) {
		return nil
	}
	answers := make(map[string]*execResult)
	for _, g := range analysis.groups {
		for _, r := range g.Results {
			if isAnswer(g, r) {
				answers[r.Upstream.Id()] = r
			}
		}
	}
	routed, _ := ctx.Value(routedOrderKey{}).([]common.Upstream)
	for _, trusted := range []bool{true, false} {
		for _, u := range routed {
			r := answers[u.Id()]
			if r == nil || trusted && !upstreamMatchesTag(u, e.disputeFallbackTag) {
				continue
			}
			return &disputeOutcome{
				served:           &slotResult{Result: r.Result, Error: r.Err},
				upstreamID:       u.Id(),
				withoutReference: !trusted,
			}
		}
	}
	return &disputeOutcome{}
}

// answersDiffer reports that the participants fall into two or more groups,
// infrastructure errors aside. Missing data counts here: an upstream's null
// becomes missing data for markEmptyAsErrorMethods, so a made-up answer can
// stand against it. Whoever reads the record must ask again to tell a null
// from data that upstream does not have.
func answersDiffer(analysis *consensusAnalysis) bool {
	n := 0
	for _, g := range analysis.groups {
		if g.ResponseType != ResponseTypeInfrastructureError {
			n++
		}
	}
	return n > 1
}

// marksScores reports whether a disagreement with group may lower a score.
// With disputeFallbackTag it needs a resolved round and more than half of
// the valid participants: a tie or a dispute proves nobody wrong.
func (e *executor) marksScores(winner *slotResult, group *responseGroup, analysis *consensusAnalysis) bool {
	if e.disputeFallbackTag == "" {
		return true
	}
	return !isUnresolved(winner) && group.Count > analysis.validParticipants/2
}

// referenceSuspect reports that the trusted upstreams may be the wrong ones:
// they gave different answers, or two or more others share an answer that
// contradicts the only answer the trusted ones gave, and no other backs it.
func (e *executor) referenceSuspect(analysis *consensusAnalysis) bool {
	if e.disputeFallbackTag == "" {
		return false
	}
	trusted, others := map[string]int{}, map[string]int{}
	for _, g := range analysis.groups {
		for _, r := range g.Results {
			if !isAnswer(g, r) {
				continue
			}
			if upstreamMatchesTag(r.Upstream, e.disputeFallbackTag) {
				trusted[g.Hash]++
			} else {
				others[g.Hash]++
			}
		}
	}
	if len(trusted) != 1 {
		return len(trusted) > 1
	}
	for hash := range trusted {
		if others[hash] > 0 {
			return false
		}
	}
	for _, n := range others {
		if n >= 2 {
			return true
		}
	}
	return false
}
