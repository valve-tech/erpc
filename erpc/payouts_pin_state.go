package erpc

import (
	"context"
	"errors"
	"net/http"
	"slices"

	"github.com/erpc/erpc/common"
)

// headerPinState says why a pinned upstream was not called. Unlike the JSON
// error body, it cannot come from an upstream: eRPC sets it only from its
// own error.
const headerPinState = "X-ERPC-Pin-State"

// pinStateError wraps err when the request's pin names exactly one upstream
// that was not a candidate, and no upstream was called. A pin that matches
// several, as an exclusion list usually does, keeps err. The call count is
// checked as well as the candidates: "not sent" must rest on what was sent,
// not on how routing picks upstreams.
func (n *Network) pinStateError(ctx context.Context, req *common.NormalizedRequest, method string, err error) error {
	d := req.Directives()
	if d == nil || d.UseUpstream == "" || n.upstreamsRegistry == nil ||
		req.ExecState().UpstreamAttempts.Load() > 0 ||
		!common.HasErrorCode(err, common.ErrCodeUpstreamsExhausted) {
		return err
	}
	var pinned common.Upstream
	for _, u := range n.upstreamsRegistry.GetNetworkUpstreams(ctx, n.networkId) {
		if m, merr := common.UpstreamMatchesSelector(d.UseUpstream, u); merr != nil || !m {
			continue
		}
		if pinned != nil {
			return err
		}
		pinned = u
	}
	if pinned == nil || slices.ContainsFunc(req.Upstreams(), func(u common.Upstream) bool { return u.Id() == pinned.Id() }) {
		return err
	}
	state := common.PinStateExcluded
	if n.metricsTracker != nil {
		classes := n.metricsTracker.CordonClasses(pinned, method)
		switch {
		case slices.Contains(classes, common.CordonClassOperator):
			state = common.PinStateCordoned
		case slices.Contains(classes, common.CordonClassPunishment):
			state = common.PinStateSittingOut
		case len(classes) > 0:
			state = common.PinStateUnavailable
		}
	}
	return common.NewErrPinnedUpstreamUnavailable(pinned.Id(), state, err)
}

// writePinStateHeader sets X-ERPC-Pin-State when res is a pinStateError.
func writePinStateHeader(res interface{}, w http.ResponseWriter) {
	r, ok := res.(*HttpJsonRpcErrorResponse)
	if !ok || r == nil {
		return
	}
	var pinErr *common.ErrPinnedUpstreamUnavailable
	if errors.As(r.Cause, &pinErr) {
		w.Header().Set(headerPinState, string(pinErr.PinState()))
	}
}
