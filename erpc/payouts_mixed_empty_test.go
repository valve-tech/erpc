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

// A round's missing data can mix upstreams that answered null with ones that
// lack the data. Any null is served, from the first routed upstream that gave
// it, whatever the routed order or the order of arrival. Missing data alone
// stays an error. This needs disputeFallbackTag: without it, a round can end
// before a null arrives.
func TestSampledConsensus_NullBeatsMissingData(t *testing.T) {
	const null, missing = `"result":null`, `"error":{"code":-32000,"message":"missing trie node abc"}`
	fwd := []string{"primary-1", "primary-2", "fallback-1", "fallback-2"}
	rev := []string{"primary-2", "primary-1", "fallback-2", "fallback-1"}
	for _, tc := range []struct {
		name string
		a    [4]string
		want [2]string // the named upstream by order; "" is an error
	}{
		{"AllNull", [4]string{null, null, null, null}, [2]string{"primary-1", "primary-2"}},
		{"OwnNodesNullOthersMissing", [4]string{null, null, missing, missing}, [2]string{"primary-1", "primary-2"}},
		{"OwnNodesSplit", [4]string{null, missing, null, null}, [2]string{"primary-1", "primary-1"}},
		{"OwnNodesMissingOthersNull", [4]string{missing, missing, null, null}, [2]string{"fallback-1", "fallback-2"}},
		{"AllMissing", [4]string{missing, missing, missing, missing}, [2]string{"", ""}},
	} {
		for oi, order := range [][]string{fwd, rev} {
			for slow := range order {
				t.Run(fmt.Sprintf("%s/order%d/rpc%dAnswersLast", tc.name, oi, slow+1), func(t *testing.T) {
					defer util.ResetGock()
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					const method = "eth_getTransactionByHash"
					policy := samplingConsensusPolicy(t)
					policy.DisputeFallbackTag = "rank:1"
					policy.MaxWaitOnResult, policy.MaxWaitOnEmpty = &common.AdaptiveDuration{}, &common.AdaptiveDuration{}
					require.NoError(t, policy.SetDefaults())
					network, _, _ := setupFailoverFixture(t, ctx, failoverFixtureOpts{
						primaryLatest: "0x3ea", fallbackLatest: "0x3ea", configure: samplingUpstreams,
						failsafe: []*common.FailsafeConfig{{MatchMethod: "*", Consensus: policy}},
						network: func(cfg *common.NetworkConfig) {
							cfg.Evm.MarkEmptyAsErrorMethods = common.DefaultMarkEmptyAsErrorMethods()
							cfg.DirectiveDefaults = &common.DirectiveDefaultsConfig{RetryEmpty: util.BoolPtr(true)}
						},
						mocks: func() {
							for i, a := range tc.a {
								m := gock.New(fmt.Sprintf("http://rpc%d.localhost", i+1)).Post("").Persist().
									Filter(func(r *http.Request) bool { return strings.Contains(util.SafeReadBody(r), method) }).
									Reply(200)
								if i == slow {
									m = m.Delay(150 * time.Millisecond)
								}
								m.JSON([]byte(`{"jsonrpc":"2.0","id":1,` + a + `}`))
							}
						},
					})
					network.PinUpstreamOrderForTest(order...)
					req := common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":["0x` + strings.Repeat("0", 63) + `1"]}`))
					req.SetNetwork(network)
					resp, err := network.Forward(ctx, req)
					if tc.want[oi] == "" {
						require.True(t, common.HasErrorCode(err, common.ErrCodeEndpointMissingData), "%v", err)
						return
					}
					require.NoError(t, err)
					require.Equal(t, "null", resultOf(t, ctx, resp))
					require.Equal(t, tc.want[oi], resp.UpstreamId())
				})
			}
		}
	}
}
