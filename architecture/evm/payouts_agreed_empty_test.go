package evm

import (
	"errors"
	"testing"

	"github.com/erpc/erpc/common"
	"github.com/stretchr/testify/require"
)

func TestAgreedEmptyAnswer(t *testing.T) {
	up := common.NewFakeUpstream("winner")
	newReq := func() *common.NormalizedRequest {
		return common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":7,"method":"eth_getTransactionByHash","params":["0x1"]}`))
	}
	missing := func(details map[string]interface{}) error {
		return common.NewErrEndpointMissingData(
			common.NewErrJsonRpcExceptionInternal(0, common.JsonRpcErrorMissingData, "missing", nil, details), up)
	}
	empty := missing(map[string]interface{}{"rawResult": "null"})

	t.Run("AgreedNullKeepsItsUpstream", func(t *testing.T) {
		resp, ok := AgreedEmptyAnswer(newReq(), empty)
		require.True(t, ok)
		jrr, err := resp.JsonRpcResponse()
		require.NoError(t, err)
		require.Equal(t, "null", jrr.GetResultString())
		require.Nil(t, jrr.Error)
		require.Equal(t, "winner", resp.UpstreamId())
	})

	for name, err := range map[string]error{
		"NoError":                   nil,
		"AnotherError":              errors.New("boom"),
		"MissingDataTheNodeReports": missing(map[string]interface{}{"data": "missing trie node"}),
		"Dispute":                   common.NewErrConsensusDispute("no agreement", nil, []error{empty}),
		"CompositionDispute":        common.NewErrConsensusCompositionDispute("own replicas not in the winning group", nil, []error{empty}),
		"LowParticipants":           common.NewErrConsensusLowParticipants("too few", nil, []error{empty}),
	} {
		t.Run(name+"IsNotAnAnswer", func(t *testing.T) {
			_, ok := AgreedEmptyAnswer(newReq(), err)
			require.False(t, ok)
		})
	}
}
