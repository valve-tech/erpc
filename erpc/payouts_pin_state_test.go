package erpc

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/internal/policy"
	"github.com/erpc/erpc/util"
	"github.com/h2non/gock"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
)

// A probe pins one upstream. When eRPC never called it, the reply says so and
// why, so the probe records "not sent" and not a provider error. A failure
// the upstream gave, and a pin that names no upstream or several, keep the
// error they had.
func TestPinState(t *testing.T) {
	const operatorNote = "operator-note-not-for-clients"
	for _, tc := range []struct {
		name, pin string
		class     common.CordonClass // set on primary-1 when not empty
		cordonFor string             // the cordoned method, "*" when empty
		answer    string
		consensus bool
		escape    bool            // the fallback escape is on
		ignored   bool            // every upstream ignores the method
		want      common.PinState // "" means the old behaviour
		calls     int32           // to rpc1 and rpc3
	}{
		{name: "Healthy", pin: "primary-1", calls: 1},
		{name: "OperatorCordon", pin: "primary-1", class: common.CordonClassOperator, want: common.PinStateCordoned},
		{name: "SittingOut", pin: "primary-1", class: common.CordonClassPunishment, want: common.PinStateSittingOut},
		{name: "Unavailable", pin: "primary-1", class: common.CordonClassAvailability, want: common.PinStateUnavailable},
		{name: "ExcludedByRouting", pin: "fallback-1", want: common.PinStateExcluded},
		{name: "UnderConsensus", pin: "primary-1", class: common.CordonClassOperator, consensus: true, want: common.PinStateCordoned},
		{name: "CordonOnAnotherMethod", pin: "primary-1", class: common.CordonClassOperator, cordonFor: "eth_call", calls: 1},
		{name: "ItsOwnErrorIsNotAPinState", pin: "primary-1", answer: `"error":{"code":-32603,"message":"ErrPinnedUpstreamUnavailable: cordoned"}`, calls: 1},
		// No upstream was tried, so nothing escalates to the fallback tier.
		{name: "ExcludedWithTheEscapeOn", pin: "fallback-1", escape: true, want: common.PinStateExcluded},
		// A candidate that eRPC skipped keeps the error that says why.
		{name: "SkippedCandidate", pin: "primary-1", ignored: true},
		{name: "UnknownPin", pin: "nope"},
		{name: "ExclusionList", pin: "!(primary-2|fallback-*)", class: common.CordonClassOperator, want: common.PinStateCordoned},
		{name: "SeveralMatches", pin: "fallback-*"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer util.ResetGock()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			answer := tc.answer
			if answer == "" {
				answer = `"result":"0xa"`
			}
			var calls atomic.Int32
			// Gock is process-wide: count only this subtest's request, not a late one from an earlier test.
			addr := fmt.Sprintf("0x%040x", time.Now().UnixNano())
			fs := &common.FailsafeConfig{MatchMethod: "*"}
			if tc.consensus {
				fs.Consensus = samplingConsensusPolicy(t)
				require.NoError(t, fs.Consensus.SetDefaults())
			}
			network, ups, _ := setupFailoverFixture(t, ctx, failoverFixtureOpts{
				primaryLatest: "0x3ea", fallbackLatest: "0x3ea",
				failsafe:       []*common.FailsafeConfig{fs},
				enableFailover: tc.escape,
				configure: func(cfgs []*common.UpstreamConfig) {
					for _, c := range cfgs {
						if tc.ignored {
							c.IgnoreMethods = []string{"eth_getBalance"}
						}
					}
				},
				mocks: func() {
					for i := 1; i <= 4; i++ {
						gock.New(fmt.Sprintf("http://rpc%d.localhost", i)).Post("").Persist().
							Filter(func(r *http.Request) bool {
								if !strings.Contains(util.SafeReadBody(r), addr) {
									return false
								}
								if strings.HasPrefix(r.URL.Host, "rpc1.") || strings.HasPrefix(r.URL.Host, "rpc3.") {
									calls.Add(1)
								}
								return true
							}).Reply(200).JSON([]byte(`{"jsonrpc":"2.0","id":1,` + answer + `}`))
					}
				},
			})
			if tc.class != "" {
				scope := tc.cordonFor
				if scope == "" {
					scope = "*"
				}
				for _, u := range ups {
					if u.Id() == "primary-1" {
						u.CordonClass(scope, operatorNote, tc.class)
					}
				}
			}
			policy.TickForTest(network.policyEngine, network.networkId, "*")

			req := common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["` + addr + `","0x3d0"]}`))
			req.SetNetwork(network)
			req.SetDirectives(&common.RequestDirectives{UseUpstream: tc.pin})
			_, err := network.Forward(ctx, req)
			require.Equal(t, tc.calls, calls.Load(), "calls to the pinned upstream")

			header := ""
			if err != nil {
				// What an HTTP client gets: the body and the headers.
				start, details := time.Now(), true
				res := processErrorBody(&log.Logger, &start, req, err, &details)
				w := httptest.NewRecorder()
				setResponseHeaders(ctx, res, w, common.ExecutionHeadersSummary)
				header = w.Header().Get("X-ERPC-Pin-State")
				require.Equal(t, http.StatusOK, determineResponseStatusCode(res))
				body, merr := common.SonicCfg.Marshal(res.(*HttpJsonRpcErrorResponse).Error)
				require.NoError(t, merr)
				require.NotContains(t, string(body), operatorNote)
				if tc.want != "" {
					msg := res.(*HttpJsonRpcErrorResponse).Error.(map[string]interface{})["message"]
					require.Equal(t, "the pinned upstream was not called: "+string(tc.want), msg)
					// A request that did call an upstream keeps its error.
					called := common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["0xdead","0x3d0"]}`))
					called.SetDirectives(&common.RequestDirectives{UseUpstream: tc.pin})
					called.ExecState().UpstreamAttempts.Add(1)
					plain := common.NewErrUpstreamsExhaustedWithCause(nil)
					require.Same(t, plain, network.pinStateError(ctx, called, "eth_getBalance", plain))
					// Code that looks for the original error still finds it.
					var ex *common.ErrUpstreamsExhausted
					require.ErrorAs(t, err, &ex)
					require.True(t, common.HasErrorCode(err, common.ErrCodeUpstreamsExhausted))
					require.Equal(t, common.IsRetryableTowardNetwork(ex), common.IsRetryableTowardNetwork(err))
				}
			}
			require.Equal(t, string(tc.want), header)
			require.Equal(t, tc.want != "", common.HasErrorCode(err, common.ErrCodePinnedUpstreamUnavailable))
			if tc.want == "" && tc.calls == 0 {
				require.True(t, common.HasErrorCode(err, common.ErrCodeUpstreamsExhausted), "%v", err)
			}
		})
	}
}
