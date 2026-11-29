package erpc

import (
	"errors"

	"github.com/erpc/erpc/common"
)

// withAnsweringUpstream returns the upstream error in root that holds err, so
// the reply can name the upstream that sent it. buildErrorResponseBody takes
// a revert out of its wrappers, and only the wrapper knows the upstream.
// Another upstream can fail first, so only the closest wrapper around this
// exact error counts, never the first one in root. It returns err itself when
// err is not a revert, or when no upstream error holds it.
func withAnsweringUpstream(root, err error) error {
	exe, ok := err.(*common.ErrEndpointExecutionException)
	if !ok {
		return err
	}
	if found := closestUpstreamError(root, exe, nil); found != nil {
		return found
	}
	return err
}

// closestUpstreamError looks for target in node and returns the last upstream
// error above it, or nil.
func closestUpstreamError(node, target error, closest *common.ErrUpstreamRequest) *common.ErrUpstreamRequest {
	if node == nil {
		return nil
	}
	if node == target {
		return closest
	}
	if ure, ok := node.(*common.ErrUpstreamRequest); ok {
		closest = ure
	}
	if many, ok := node.(interface{ Unwrap() []error }); ok {
		for _, child := range many.Unwrap() {
			if found := closestUpstreamError(child, target, closest); found != nil {
				return found
			}
		}
		return nil
	}
	return closestUpstreamError(errors.Unwrap(node), target, closest)
}

// isRevertReply reports that item is the reply for a revert.
func isRevertReply(item interface{}) bool {
	r, ok := item.(*HttpJsonRpcErrorResponse)
	if !ok || r == nil {
		return false
	}
	var exe *common.ErrEndpointExecutionException
	return errors.As(r.Cause, &exe)
}
