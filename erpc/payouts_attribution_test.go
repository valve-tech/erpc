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

// The named upstream is the first member of the winning group in routed
// order, and the client gets that member's own answer, in every order of
// arrival. An upstream outside the winning group is never named.
func TestConsensusAttribution_FirstWinningMemberInRoutedOrder(t *testing.T) {
	const method = "eth_getBlockByHash"
	hash := fmt.Sprintf("0x%064x", 1)
	block := func(extra string) string {
		return `"result":{"number":"0x1","hash":"` + hash + `","extra":"` + extra + `"}`
	}
	revert := `"error":{"code":3,"message":"execution reverted"}`
	hosts := []string{"primary-1", "primary-2", "fallback-1", "fallback-2"}

	for _, tc := range []struct {
		name    string
		answers [4]string // by host
		order   []string
		want    string
		extra   string // the named upstream's own value of the ignored field
	}{
		{"TwoMembers", [4]string{block("p1"), block("p2"), `"result":{"number":"0x2"}`, `"result":{"number":"0x3"}`},
			[]string{"fallback-1", "primary-2", "primary-1", "fallback-2"}, "primary-2", "p2"},
		{"TwoMembersOtherOrder", [4]string{block("p1"), block("p2"), `"result":{"number":"0x2"}`, `"result":{"number":"0x3"}`},
			[]string{"fallback-1", "primary-1", "primary-2", "fallback-2"}, "primary-1", "p1"},
		// The largest answer still wins over an earlier, smaller one.
		{"LargerAnswerWins", [4]string{block("p1"), block("p2-is-longer"), `"result":{"number":"0x2"}`, `"result":{"number":"0x3"}`},
			[]string{"primary-1", "primary-2", "fallback-1", "fallback-2"}, "primary-2", "p2-is-longer"},
		// Padding an identical answer with whitespace must not win the name.
		{"PaddedAnswerDoesNotWin", [4]string{block("same"), block("same"), strings.Replace(block("same"), ",", ",          ", 1), block("same")},
			[]string{"primary-1", "primary-2", "fallback-1", "fallback-2"}, "primary-1", "same"},
		// fallback-1 has the lowest id, which named agreed errors before.
		{"AgreedRevert", [4]string{revert, revert, revert, revert},
			[]string{"primary-2", "primary-1", "fallback-2", "fallback-1"}, "primary-2", ""},
	} {
		for slow := range hosts {
			t.Run(fmt.Sprintf("%s/%sAnswersLast", tc.name, hosts[slow]), func(t *testing.T) {
				defer util.ResetGock()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				policy := samplingConsensusPolicy(t)
				policy.IgnoreFields = map[string][]string{method: {"extra"}}
				policy.FireAndForget = true
				// Every participant must answer, so arrival order is the
				// only thing that varies.
				policy.RequiredParticipants = nil
				policy.MaxWaitOnResult, policy.MaxWaitOnEmpty = &common.AdaptiveDuration{}, &common.AdaptiveDuration{}
				if tc.name == "PaddedAnswerDoesNotWin" {
					policy.DisputeFallbackTag = "rank:1"
				}
				if tc.name == "AgreedRevert" || tc.name == "PaddedAnswerDoesNotWin" {
					policy.AgreementThreshold = 4
				}
				require.NoError(t, policy.SetDefaults())
				network, _, _ := setupFailoverFixture(t, ctx, failoverFixtureOpts{
					primaryLatest: "0x3ea", fallbackLatest: "0x3ea", configure: samplingUpstreams,
					failsafe: []*common.FailsafeConfig{{MatchMethod: "*", Consensus: policy}},
					mocks: func() {
						for i, a := range tc.answers {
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
				network.PinUpstreamOrderForTest(tc.order...)
				req := common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":["` + hash + `",false]}`))
				req.SetNetwork(network)
				resp, err := network.Forward(ctx, req)
				// The round can end before the slow answer. Let that request
				// finish before ResetGock changes the globals it reads.
				time.Sleep(300 * time.Millisecond)
				if tc.extra == "" {
					require.Error(t, err)
					meta := common.LookupResponseMetadata(err)
					require.NotNil(t, meta)
					require.Equal(t, tc.want, meta.UpstreamId())
					return
				}
				require.NoError(t, err)
				require.Equal(t, tc.want, resp.UpstreamId())
				require.Contains(t, resultOf(t, ctx, resp), `"extra":"`+tc.extra+`"`, "the named upstream's own answer")
			})
		}
	}
}
