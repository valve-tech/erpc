package evm

import (
	"strings"

	"github.com/erpc/erpc/common"
)

// resultMayBeRevert reports whether a successful result that starts with the
// Error(string) selector can be a revert that the client did not report as
// an error. eRPC assumes that only for eth_call and eth_estimateGas. Every
// other method's result passes through unchanged, because for most of them
// the same bytes are the answer: ots_getTransactionError returns revert data,
// and a storage slot or contract code can start with any bytes. Turning an
// answer into an error loses it. This includes eth_call under another name,
// such as kaia_call: add one only when a node is seen to hide a revert
// there. When there is no method to check, it can be a revert: a revert must
// not be cached as a call's answer.
func resultMayBeRevert(nr *common.NormalizedResponse) bool {
	rq := nr.Request()
	if rq == nil {
		return true
	}
	method, err := rq.Method()
	if err != nil || method == "" {
		return true
	}
	switch strings.ToLower(method) {
	case "eth_call", "eth_estimategas":
		return true
	}
	return false
}
