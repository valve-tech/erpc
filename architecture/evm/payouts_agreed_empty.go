package evm

import "github.com/erpc/erpc/common"

// AgreedEmptyAnswer rebuilds the empty answer behind err, the error a
// consensus round agreed on. An upstream's empty answer to a
// markEmptyAsErrorMethods method becomes a missing-data error, so a round
// whose participants all answered null ends in that error. Without
// consensus the last valid answer, null, reaches the client.
//
// The answer comes from the error, not from LastValidResponse: that pointer
// is borrowed from a participant, which the round may have released, and
// which may have lost the vote. The answer names the upstream that gave it.
//
// ok is false for a dispute, for too few participants, and for missing data
// an upstream reported itself: none of them is an agreed empty answer.
func AgreedEmptyAnswer(req *common.NormalizedRequest, err error) (resp *common.NormalizedResponse, ok bool) {
	if req == nil || err == nil ||
		common.HasErrorCode(err,
			common.ErrCodeConsensusDispute,
			common.ErrCodeConsensusCompositionDispute,
			common.ErrCodeConsensusLowParticipants) {
		return nil, false
	}
	raw, up, found := common.ReplacedEmptyAnswer(err)
	if !found {
		return nil, false
	}
	id, merr := common.SonicCfg.Marshal(req.ID())
	if merr != nil {
		return nil, false
	}
	jrr, jerr := common.NewJsonRpcResponseFromBytes(id, []byte(raw), nil)
	if jerr != nil {
		return nil, false
	}
	resp = common.NewNormalizedResponse().WithRequest(req).WithJsonRpcResponse(jrr)
	resp.SetUpstream(up)
	return resp, true
}
