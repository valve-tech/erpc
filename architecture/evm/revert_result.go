package evm

import (
	"strings"

	"github.com/erpc/erpc/common"
)

// resultMayBeRevert reports whether a successful result that starts with the
// Error(string) selector can be a revert that the client did not report as
// an error. Only a call's own output can be one. For any other method the
// same bytes are its answer: ots_getTransactionError returns revert data,
// and a storage slot or contract code can start with any bytes. With the
// method unknown, it can be a revert: a revert must not be cached as a
// call's answer.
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
