package common

import "errors"

// ReplacedEmptyAnswer returns the empty answer that err replaced, and the
// upstream that gave it. markEmptyAsErrorMethods turns an upstream's empty
// answer into missing data and keeps the answer in rawResult. ok is false for
// missing data an upstream reported itself: it gave no answer.
func ReplacedEmptyAnswer(err error) (raw string, up Upstream, ok bool) {
	var missing *ErrEndpointMissingData
	if !errors.As(err, &missing) || missing.Upstream() == nil {
		return "", nil, false
	}
	var cause *ErrJsonRpcExceptionInternal
	if !errors.As(missing.Cause, &cause) {
		return "", nil, false
	}
	raw, _ = cause.Details["rawResult"].(string)
	return raw, missing.Upstream(), raw != ""
}
