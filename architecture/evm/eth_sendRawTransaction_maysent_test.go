package evm

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// mayHaveSentMessage is the exact client-facing message when a send may have left
// but the hash probe cannot confirm it.
const mayHaveSentMessage = "transaction may have been sent; check by hash"

// makeExhaustedWithCause builds an ErrUpstreamsExhausted whose single upstream
// failed with cause, so the cause is reachable through HasErrorCode.
func makeExhaustedWithCause(cause error) error {
	causes := &sync.Map{}
	causes.Store("u1", cause)
	return common.NewErrUpstreamsExhausted(
		nil,
		causes,
		"test-project",
		"evm:8453",
		"eth_sendRawTransaction",
		0,
		1,
		0,
		0,
		1,
	)
}

// isProbeByHash matches the eth_getTransactionByHash probe for the fixture hash.
func isProbeByHash(r *common.NormalizedRequest) bool {
	method, _ := r.Method()
	if method != "eth_getTransactionByHash" {
		return false
	}
	jrpc, err := r.JsonRpcRequest()
	if err != nil || jrpc == nil || len(jrpc.Params) == 0 {
		return false
	}
	hash, ok := jrpc.Params[0].(string)
	return ok && strings.EqualFold(hash, sendRawTxFixtureHash)
}

// assertMayHaveSentError checks the -32000 client error: exact message, and the
// computed hash in data, lowercase and 0x-prefixed.
func assertMayHaveSentError(t *testing.T, err error, txHash string) {
	t.Helper()
	require.Error(t, err)
	var jre *common.ErrJsonRpcExceptionInternal
	require.ErrorAs(t, err, &jre, "the client error must be a JSON-RPC exception")
	assert.Equal(t, common.JsonRpcErrorCallException, jre.NormalizedCode(), "code must be -32000")
	assert.Equal(t, mayHaveSentMessage, jre.Message)
	assert.Equal(t, txHash, jre.Details["data"], "data must carry the computed hash")
}

// A send that timed out or lost its transport may have left. When the hash probe
// cannot find the transaction, the client must hear that and get the hash to check.
// The probe is the only extra request; the send itself is never repeated.
func TestNetworkPostForward_SendThatMayHaveLeft(t *testing.T) {
	ctx := context.Background()
	timeoutErr := common.NewErrFailsafeTimeoutExceeded(common.ScopeNetwork, context.DeadlineExceeded, nil)
	transportURL, parseErr := url.Parse("https://rpc.example.test")
	require.NoError(t, parseErr)
	transportErr := makeExhaustedWithCause(
		common.NewErrEndpointTransportFailure(transportURL, errors.New("connection reset by peer")))

	probeNullMock := func(t *testing.T) *mockNetwork {
		t.Helper()
		n := new(mockNetwork)
		n.On("Id").Return("evm:8453").Maybe()
		n.On("Config").Return(&common.NetworkConfig{Evm: &common.EvmNetworkConfig{}}).Maybe()
		n.On("Forward", mock.Anything, mock.MatchedBy(isProbeByHash)).Return(
			sendResultResponse(`null`), nil,
		).Once()
		return n
	}

	t.Run("timeout and probe returns null gives -32000 with the hash", func(t *testing.T) {
		n := probeNullMock(t)
		resp, err := networkPostForward_eth_sendRawTransaction(ctx, n, makeSendRawTxRequest(t), nil, timeoutErr)

		assert.Nil(t, resp)
		assertMayHaveSentError(t, err, sendRawTxFixtureHash)
		n.AssertNumberOfCalls(t, "Forward", 1)
		n.AssertExpectations(t)
	})

	t.Run("timeout and probe errors gives the same -32000", func(t *testing.T) {
		n := new(mockNetwork)
		n.On("Id").Return("evm:8453").Maybe()
		n.On("Config").Return(&common.NetworkConfig{Evm: &common.EvmNetworkConfig{}}).Maybe()
		n.On("Forward", mock.Anything, mock.MatchedBy(isProbeByHash)).Return(
			(*common.NormalizedResponse)(nil), errors.New("probe transport failure"),
		).Once()

		resp, err := networkPostForward_eth_sendRawTransaction(ctx, n, makeSendRawTxRequest(t), nil, timeoutErr)

		assert.Nil(t, resp)
		assertMayHaveSentError(t, err, sendRawTxFixtureHash)
		n.AssertNumberOfCalls(t, "Forward", 1)
		n.AssertExpectations(t)
	})

	t.Run("transport failure and probe returns null gives the same -32000", func(t *testing.T) {
		n := probeNullMock(t)
		resp, err := networkPostForward_eth_sendRawTransaction(ctx, n, makeSendRawTxRequest(t), nil, transportErr)

		assert.Nil(t, resp)
		assertMayHaveSentError(t, err, sendRawTxFixtureHash)
		n.AssertNumberOfCalls(t, "Forward", 1)
		n.AssertExpectations(t)
	})

	t.Run("per-upstream request timeout and probe returns null gives the same -32000", func(t *testing.T) {
		n := probeNullMock(t)
		requestTimeoutErr := makeExhaustedWithCause(common.NewErrEndpointRequestTimeout(3*time.Second, context.DeadlineExceeded))
		resp, err := networkPostForward_eth_sendRawTransaction(ctx, n, makeSendRawTxRequest(t), nil, requestTimeoutErr)

		assert.Nil(t, resp)
		assertMayHaveSentError(t, err, sendRawTxFixtureHash)
		n.AssertNumberOfCalls(t, "Forward", 1)
		n.AssertExpectations(t)
	})

	t.Run("undecodable raw transaction keeps today's error without a probe", func(t *testing.T) {
		// No Forward expectation: any probe would panic the mock.
		n := new(mockNetwork)
		n.On("Id").Return("evm:8453").Maybe()
		n.On("Config").Return(&common.NetworkConfig{Evm: &common.EvmNetworkConfig{}}).Maybe()

		_, err := networkPostForward_eth_sendRawTransaction(ctx, n, makeSendRawTxRequestWithRaw("0xzz"), nil, timeoutErr)

		assert.Equal(t, timeoutErr, err)
		n.AssertExpectations(t)
	})

	t.Run("definite node verdict is returned unchanged without a probe", func(t *testing.T) {
		// No Forward expectation: a definite verdict must never trigger a probe.
		n := new(mockNetwork)
		verdictErr := common.NewErrEndpointExecutionException(
			common.NewErrJsonRpcExceptionInternal(
				int(common.JsonRpcErrorTransactionRejected),
				common.JsonRpcErrorTransactionRejected,
				"insufficient funds",
				nil,
				nil,
			),
		)

		_, err := networkPostForward_eth_sendRawTransaction(ctx, n, makeSendRawTxRequest(t), nil, verdictErr)

		assert.Equal(t, verdictErr, err)
		n.AssertExpectations(t)
	})
}
