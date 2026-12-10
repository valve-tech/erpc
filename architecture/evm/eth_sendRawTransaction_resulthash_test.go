package evm

import (
	"context"
	"strings"
	"testing"

	"github.com/erpc/erpc/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sendResultResponse wraps a raw JSON result in a successful JSON-RPC response.
func sendResultResponse(result string) *common.NormalizedResponse {
	return common.NewNormalizedResponse().WithJsonRpcResponse(
		common.MustNewJsonRpcResponseFromBytes([]byte(`1`), []byte(result), nil))
}

// makeSendRawTxRequestWithRaw builds an eth_sendRawTransaction request around an arbitrary raw param.
func makeSendRawTxRequestWithRaw(raw string) *common.NormalizedRequest {
	return common.NewNormalizedRequest([]byte(
		`{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["` + raw + `"]}`))
}

// mixedCaseHex upper-cases every other hex digit, keeping the 0x prefix intact.
func mixedCaseHex(hash string) string {
	digits := []byte(strings.TrimPrefix(hash, "0x"))
	for index := range digits {
		if index%2 == 1 {
			digits[index] = strings.ToUpper(string(digits[index]))[0]
		}
	}
	return "0x" + string(digits)
}

// A success is only a success when the upstream returns the hash of the bytes
// we sent. Any other result must become an error, and the upstream must not be
// asked to send again.
func TestUpstreamPostForward_SuccessResultMustBeSentHash(t *testing.T) {
	ctx := context.Background()
	wrongHash := "0x" + strings.Repeat("ef", 32)

	t.Run("matching hash in lower, upper and mixed case succeeds unchanged", func(t *testing.T) {
		for _, hash := range []string{
			sendRawTxFixtureHash,
			"0x" + strings.ToUpper(strings.TrimPrefix(sendRawTxFixtureHash, "0x")),
			mixedCaseHex(sendRawTxFixtureHash),
		} {
			up := newForwardingUpstream(1)
			okResp := sendResultResponse(`"` + hash + `"`)

			resp, err := upstreamPostForward_eth_sendRawTransaction(
				ctx, sendRawTxNetwork(nil), up, makeSendRawTxRequest(t), okResp, nil)

			require.NoError(t, err, "hash %s", hash)
			assert.Same(t, okResp, resp)
			assert.Empty(t, up.allCalls(), "a matching success must not trigger a probe")
		}
	})

	t.Run("hash that differs from the signed bytes is an error", func(t *testing.T) {
		up := newForwardingUpstream(1)
		resp, err := upstreamPostForward_eth_sendRawTransaction(
			ctx, sendRawTxNetwork(nil), up, makeSendRawTxRequest(t),
			sendResultResponse(`"`+wrongHash+`"`), nil)

		require.Error(t, err, "a success with another hash must not reach the client as success")
		assert.Nil(t, resp)
		assert.NotContains(t, err.Error(), strings.Repeat("ef", 4), "the returned hash must not appear in the error")
		assert.Empty(t, up.allCalls(), "the mismatch must not trigger a second send or a probe")
	})

	t.Run("mismatch is an error even when idempotent broadcast is disabled", func(t *testing.T) {
		disabled := false
		up := newForwardingUpstream(1)
		resp, err := upstreamPostForward_eth_sendRawTransaction(
			ctx, sendRawTxNetwork(&disabled), up, makeSendRawTxRequest(t),
			sendResultResponse(`"`+wrongHash+`"`), nil)

		require.Error(t, err)
		assert.Nil(t, resp)
		assert.Empty(t, up.allCalls())
	})

	t.Run("non-string result is an error", func(t *testing.T) {
		up := newForwardingUpstream(1)
		resp, err := upstreamPostForward_eth_sendRawTransaction(
			ctx, sendRawTxNetwork(nil), up, makeSendRawTxRequest(t),
			sendResultResponse(`12345`), nil)

		require.Error(t, err)
		assert.Nil(t, resp)
		assert.Empty(t, up.allCalls())
	})

	t.Run("null result is an error", func(t *testing.T) {
		up := newForwardingUpstream(1)
		resp, err := upstreamPostForward_eth_sendRawTransaction(
			ctx, sendRawTxNetwork(nil), up, makeSendRawTxRequest(t),
			sendResultResponse(`null`), nil)

		require.Error(t, err)
		assert.Nil(t, resp)
		assert.Empty(t, up.allCalls())
	})

	t.Run("empty string result is an error", func(t *testing.T) {
		up := newForwardingUpstream(1)
		resp, err := upstreamPostForward_eth_sendRawTransaction(
			ctx, sendRawTxNetwork(nil), up, makeSendRawTxRequest(t),
			sendResultResponse(`""`), nil)

		require.Error(t, err)
		assert.Nil(t, resp)
		assert.Empty(t, up.allCalls())
	})

	t.Run("undecodable raw transaction passes the reply through unchanged", func(t *testing.T) {
		for _, raw := range []string{"0x1234", "0xzz"} {
			up := newForwardingUpstream(1)
			okResp := sendResultResponse(`"` + wrongHash + `"`)

			resp, err := upstreamPostForward_eth_sendRawTransaction(
				ctx, sendRawTxNetwork(nil), up, makeSendRawTxRequestWithRaw(raw), okResp, nil)

			require.NoError(t, err, "raw %s", raw)
			assert.Same(t, okResp, resp, "raw %s", raw)
			assert.Empty(t, up.allCalls())
		}
	})
}

// The upstream stores its reply as the request's last valid response before the
// hash check runs. A rejected reply must leave that slot, or the executor returns
// it as success after the check has refused it.
func TestUpstreamPostForward_SuccessMismatchLeavesNoLastValidResponse(t *testing.T) {
	ctx := context.Background()
	rq := makeSendRawTxRequest(t)
	rs := sendResultResponse(`"0x` + strings.Repeat("ef", 32) + `"`)
	rq.SetLastValidResponse(ctx, rs)
	require.Same(t, rs, rq.LastValidResponse(), "precondition: the reply is the last valid response")

	resp, err := upstreamPostForward_eth_sendRawTransaction(
		ctx, sendRawTxNetwork(nil), newForwardingUpstream(1), rq, rs, nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Nil(t, rq.LastValidResponse(), "a rejected reply must not remain the last valid response")
	assert.True(t, rs.IsIntegrityRejected(), "the rejected reply must be marked")
}

// A mismatched send must never be retried toward the network: the executor and the
// sweep both stop on an error that is not retryable toward the network.
func TestSendResultMismatchIsNotRetryableTowardNetwork(t *testing.T) {
	err := createSendResultMismatchError()
	assert.True(t, common.IsSendResultMismatch(err), "the mismatch error must carry its own code")
	assert.False(t, common.IsRetryableTowardNetwork(err), "a mismatched send must not be retried toward the network")
}
