package erpc

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/h2non/gock"
	"github.com/stretchr/testify/require"
)

// samplingConsensusPolicy is the payout plan's sampling policy: both own
// replicas (rank:1) must be in the winning group, one provider must take
// part, and the fourth participant is any other upstream. Both preferences
// are off: each lets one longer or non-empty answer end the round without a
// winner, and then a wrong answer costs its upstream nothing.
func samplingConsensusPolicy(t *testing.T) *common.ConsensusPolicyConfig {
	t.Helper()
	p := &common.ConsensusPolicyConfig{
		MaxParticipants:       4,
		AgreementThreshold:    2,
		PreferLargerResponses: util.BoolPtr(false),
		PreferNonEmpty:        util.BoolPtr(false),
		RequiredParticipants: []*common.ConsensusRequiredParticipant{
			{Tag: "rank:1", MinParticipants: 2, MinAgreement: 2},
			{Tag: "role:provider", MinParticipants: 1},
		},
	}
	require.NoError(t, p.SetDefaults())
	return p
}

// samplingUpstreams tags the failover fixture's upstreams as the plan does:
// two own replicas, one provider and one public upstream, all primary tier.
func samplingUpstreams(cfgs []*common.UpstreamConfig) {
	for i, tags := range [][]string{{"rank:1"}, {"rank:1"}, {"role:provider"}, {"role:public"}} {
		cfgs[i].Tags = tags
	}
}

// An empty answer that every upstream agrees on must reach the client the
// same way whether or not the request was sampled. The cases are the plan's
// sampled methods that can answer empty, at a block it would sample.
func TestSampledConsensus_AgreedEmptyAnswerMatchesSkipped(t *testing.T) {
	const block = "0x3d0" // 976; the head is 1002, finalized is 992
	hash := fmt.Sprintf("0x%064x", 1)
	for _, tc := range []struct{ method, params, result string }{
		{"eth_getBlockByHash", `"` + hash + `",false`, `null`},
		{"eth_getTransactionByHash", `"` + hash + `"`, `null`},
		{"eth_getTransactionReceipt", `"` + hash + `"`, `null`},
		{"eth_getBlockByNumber", `"` + block + `",false`, `null`},
		{"eth_getLogs", `{"fromBlock":"` + block + `","toBlock":"` + block + `"}`, `[]`},
		{"eth_call", `{"to":"0xdead","data":"0x"},"` + block + `"`, `"0x"`},
		{"eth_getCode", `"0xdead","` + block + `"`, `"0x"`},
		{"eth_getBalance", `"0xdead","` + block + `"`, `"0x0"`},
		{"eth_getTransactionCount", `"0xdead","` + block + `"`, `"0x0"`},
		{"eth_getStorageAt", `"0xdead","0x0","` + block + `"`, fmt.Sprintf(`"0x%064x"`, 0)},
	} {
		t.Run(tc.method, func(t *testing.T) {
			outcome := func(skip bool) string {
				defer util.ResetGock()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				network, _, _ := setupFailoverFixture(t, ctx, failoverFixtureOpts{
					primaryLatest:  "0x3ea",
					fallbackLatest: "0x3ea",
					configure:      samplingUpstreams,
					failsafe: []*common.FailsafeConfig{{
						MatchMethod: "*",
						Retry: &common.RetryPolicyConfig{
							MaxAttempts:       2,
							Delay:             common.Duration(10 * time.Millisecond),
							EmptyResultAccept: common.DefaultEmptyResultAccept(),
						},
						Consensus: samplingConsensusPolicy(t),
					}},
					// The fixture skips config defaults. These decide which
					// empty answers count as missing data.
					network: func(cfg *common.NetworkConfig) {
						cfg.Evm.MarkEmptyAsErrorMethods = common.DefaultMarkEmptyAsErrorMethods()
					},
					mocks: func() {
						for i := 1; i <= 4; i++ {
							gock.New(fmt.Sprintf("http://rpc%d.localhost", i)).
								Post("").
								Persist().
								Filter(func(r *http.Request) bool {
									b := util.SafeReadBody(r)
									return strings.Contains(b, `"`+tc.method+`"`) &&
										(strings.Contains(b, block) || strings.Contains(b, hash))
								}).
								Reply(200).
								JSON([]byte(`{"jsonrpc":"2.0","id":1,"result":` + tc.result + `}`))
						}
					},
				})
				req := common.NewNormalizedRequest([]byte(fmt.Sprintf(
					`{"jsonrpc":"2.0","id":1,"method":"%s","params":[%s]}`, tc.method, tc.params)))
				req.SetNetwork(network)
				req.SetDirectives(&common.RequestDirectives{SkipConsensus: skip, RetryEmpty: true})
				resp, err := network.Forward(ctx, req)
				slots := int(req.ExecState().ConsensusSlots.Load())
				if skip {
					require.Zero(t, slots)
				} else {
					require.Equal(t, 4, slots)
				}
				if err != nil {
					return "error: " + common.ErrorSummary(err)
				}
				defer resp.Release()
				require.NotEmpty(t, resp.UpstreamId(), "the answer must name its upstream")
				return resultOf(t, ctx, resp)
			}
			skipped, sampled := outcome(true), outcome(false)
			t.Logf("skipped=%s sampled=%s", skipped, sampled)
			require.Equal(t, skipped, sampled)
		})
	}
}
