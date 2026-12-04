package evm

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/erpc/erpc/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// After "nonce too low", the same-upstream lookup may turn the rejection into
// success only when the transaction it finds carries the hash of the signed
// bytes. Any other answer must keep the normalized -32003 rejection.
func TestVerifyAndHandleNonceTooLow_RequiresTheSentHash(t *testing.T) {
	ctx := context.Background()
	upper := "0x" + strings.ToUpper(strings.TrimPrefix(sendRawTxFixtureHash, "0x"))
	cases := []struct {
		name    string
		result  string
		success bool
	}{
		{"SameHash", `{"hash":"` + sendRawTxFixtureHash + `","blockNumber":"0x1"}`, true},
		{"SameHashUpperCase", `{"hash":"` + upper + `","blockNumber":"0x1"}`, true},
		{"OtherHash", `{"hash":"0x` + strings.Repeat("ef", 32) + `","blockNumber":"0x1"}`, false},
		{"NoHashField", `{"blockNumber":"0x1","nonce":"0x0"}`, false},
		{"NumericHash", `{"hash":12345,"blockNumber":"0x1"}`, false},
		{"EmptyHash", `{"hash":"","blockNumber":"0x1"}`, false},
		{"NullHash", `{"hash":null,"blockNumber":"0x1"}`, false},
		{"StringResult", `"0x1234"`, false},
		{"ArrayResult", `[{"hash":"` + sendRawTxFixtureHash + `"}]`, false},
		{"HashWithoutPrefix", `{"hash":"` + strings.TrimPrefix(sendRawTxFixtureHash, "0x") + `"}`, false},
		{"SentHashOnlyInBlockHash", `{"hash":"0x` + strings.Repeat("ef", 32) + `","blockHash":"` + sendRawTxFixtureHash + `"}`, false},
		{"SentHashOnlyNested", `{"tx":{"hash":"` + sendRawTxFixtureHash + `"}}`, false},
		{"NullResult", `null`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := newForwardingUpstream(1)
			up.on("eth_getTransactionByHash", func(_ context.Context, req *common.NormalizedRequest) (*common.NormalizedResponse, error) {
				return jsonResult(req, tc.result)
			})
			orig := nonceErr(common.NonceExceptionReasonNonceTooLow, "nonce too low: zz marker")

			resp, err := upstreamPostForward_eth_sendRawTransaction(
				ctx, sendRawTxNetwork(nil), up, makeSendRawTxRequest(t), nil, orig)

			require.Equal(t, 1, up.callCount("eth_getTransactionByHash"), "the lookup must run once")
			if tc.success {
				require.NoError(t, err)
				require.NotNil(t, resp)
				jrr, jerr := resp.JsonRpcResponse()
				require.NoError(t, jerr)
				assert.Contains(t, jrr.GetResultString(), sendRawTxFixtureHash)
				return
			}
			require.Error(t, err)
			assert.Nil(t, resp)
			// Exactly today's not-found rejection: -32003 with the upstream's wording.
			assert.True(t, common.HasErrorCode(err, common.ErrCodeEndpointClientSideException))
			assert.Contains(t, err.Error(), "zz marker")
			var jre *common.ErrJsonRpcExceptionInternal
			require.True(t, errors.As(err, &jre))
			assert.EqualValues(t, common.JsonRpcErrorTransactionRejected, jre.NormalizedCode())
		})
	}
}
