package common

// ErrPinnedUpstreamUnavailable reports that a use-upstream pin named one
// upstream, that upstream was not among the request's candidates, and no
// upstream was called. The pinned upstream did not fail: it was never asked.
type ErrPinnedUpstreamUnavailable struct{ BaseError }

const ErrCodePinnedUpstreamUnavailable ErrorCode = "ErrPinnedUpstreamUnavailable"

// PinState says why a pinned upstream could not be called.
type PinState string

const (
	PinStateCordoned    PinState = "cordoned"    // an operator or the admin API took it out
	PinStateSittingOut  PinState = "sitting_out" // a consensus penalty
	PinStateUnavailable PinState = "unavailable" // eRPC's own checks took it out
	PinStateExcluded    PinState = "excluded"    // not cordoned; routing left it out for this request
)

// NewErrPinnedUpstreamUnavailable wraps cause, the error the request failed
// with, so code that looks for that error still finds it, and keeps its
// verdict on a retry. It leaves out the cordon reason: an operator wrote it,
// and clients can read this error.
var NewErrPinnedUpstreamUnavailable = func(upstreamId string, state PinState, cause error) error {
	e := &ErrPinnedUpstreamUnavailable{
		BaseError{
			Code:    ErrCodePinnedUpstreamUnavailable,
			Message: "the pinned upstream was not called: " + string(state),
			Details: map[string]interface{}{
				"upstreamId": upstreamId,
				"pinState":   string(state),
			},
			Cause: cause,
		},
	}
	if !IsRetryableTowardNetwork(cause) {
		e.Details["retryableTowardNetwork"] = false
	}
	return e
}

// DeepestMessage is this error's own message: its cause says only that every
// upstream attempt failed.
func (e *ErrPinnedUpstreamUnavailable) DeepestMessage() string { return e.Message }

// PinState returns why the pinned upstream was not called.
func (e *ErrPinnedUpstreamUnavailable) PinState() PinState {
	s, _ := e.Details["pinState"].(string)
	return PinState(s)
}
