package evm

import (
	"context"
	"testing"

	"github.com/erpc/erpc/common"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// Every upstream failed the send, and eRPC found the transaction itself: the
// success is eRPC's. When one upstream says it already knows the
// transaction, the success rests on that upstream's answer.
func TestSendRawTransactionSuccessIsLocalOnlyWhenEveryUpstreamFailed(t *testing.T) {
	n := new(mockNetwork)
	n.On("Id").Return("evm:8453").Maybe()
	n.On("Config").Return(&common.NetworkConfig{Evm: &common.EvmNetworkConfig{}}).Maybe()
	n.On("Forward", mock.Anything, mock.Anything).Return(
		common.NewNormalizedResponse().WithJsonRpcResponse(
			common.MustNewJsonRpcResponseFromBytes([]byte(`1`), []byte(`{"hash":"`+sendRawTxFixtureHash+`"}`), nil)), nil).Once()
	resp, err := networkPostForward_eth_sendRawTransaction(context.Background(), n, makeSendRawTxRequest(t), nil, makeExhaustedError())
	require.NoError(t, err)
	require.True(t, resp.IsLocal())

	resp, err = upstreamPostForward_eth_sendRawTransaction(context.Background(), sendRawTxNetwork(nil), newForwardingUpstream(1),
		makeSendRawTxRequest(t), nil, nonceErr(common.NonceExceptionReasonAlreadyKnown, "already known"))
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.False(t, resp.IsLocal())
}
