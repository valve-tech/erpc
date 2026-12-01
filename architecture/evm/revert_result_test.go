package evm

import (
	"net/http"
	"testing"

	"github.com/erpc/erpc/common"
	"github.com/stretchr/testify/require"
)

// A successful result that starts with the Error(string) selector is a
// revert only where the result is a call's output. Elsewhere it is the
// method's answer and must come back unchanged.
func TestRevertBytesInAResult(t *testing.T) {
	const errorString = `"0x08c379a0000000000000000000000000000000000000000000000000000000000000002000000000000000000000000000000000000000000000000000000000000000046e6f706500000000000000000000000000000000000000000000000000000000"`
	for _, tc := range []struct {
		method, result string
		revert         bool
	}{
		{"eth_call", errorString, true},
		{"ETH_CALL", errorString, true},
		{"eth_estimateGas", errorString, true},
		{"", errorString, true}, // the method is not known
		{"ots_getTransactionError", errorString, false},
		{"ots_getTransactionError", `"0x0700"`, false},
		{"ots_getTransactionError", `"0x7681f0be"`, false}, // custom errors seen on chains 369 and 1
		{"ots_getTransactionError", `"0x8b063d73"`, false},
		{"ots_getTransactionError", `"0x4e487b710000000000000000000000000000000000000000000000000000000000000011"`, false}, // Panic(uint256)
		{"ots_getTransactionError", `"0x"`, false},
		{"eth_getStorageAt", errorString, false},
		{"eth_getCode", errorString, false},
		{"vendor_newMethod", errorString, false},
		{"eth_call", `"0x0700"`, false},
		{"eth_call", `"0x"`, false},
	} {
		t.Run(tc.method+tc.result[:min(12, len(tc.result))], func(t *testing.T) {
			var nr *common.NormalizedResponse
			if tc.method != "" {
				nr = common.NewNormalizedResponse().WithRequest(common.NewNormalizedRequest(
					[]byte(`{"jsonrpc":"2.0","id":1,"method":"` + tc.method + `","params":[]}`)))
			}
			jr := common.MustNewJsonRpcResponseFromBytes([]byte("1"), []byte(tc.result), nil)
			err := ExtractJsonRpcError(&http.Response{StatusCode: 200, Header: http.Header{}}, nr, jr, nil)
			require.Equal(t, tc.revert, common.HasErrorCode(err, common.ErrCodeEndpointExecutionException), "%v", err)
			if !tc.revert {
				require.NoError(t, err)
				require.Equal(t, tc.result, jr.GetResultString())
			}
		})
	}
}
