package erpc

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/stretchr/testify/require"
)

// A request that skips consensus must get the answer it would get on a
// network with no consensus policy. Consensus sampling puts a policy on the
// network and skips it for almost every request, so any difference here
// changes answers for nearly all traffic of the sampled methods.
func TestSkippedConsensus_AnswersAsWithoutConsensus(t *testing.T) {
	for _, sc := range []struct {
		name    string
		opts    failoverFixtureOpts
		request func() *common.NormalizedRequest
		want    []string // any of these results
	}{
		{
			// The primaries at 1000 cannot serve block 1002; a fallback can.
			name:    "EscapesToTheFallbackTier",
			opts:    failoverFixtureOpts{primaryLatest: "0x3e8", fallbackLatest: "0x3ea", enableFailover: true},
			request: func() *common.NormalizedRequest { return ethCallRequest(1, "0x3ea") },
			want:    []string{`"0x3333"`, `"0x4444"`},
		},
		{
			// Every node answers [], which the network treats as missing data.
			// The retries run out, and the last [] is the answer.
			name: "FallsBackToTheLastValidEmptyAnswer",
			opts: failoverFixtureOpts{primaryLatest: "0x3ea", fallbackLatest: "0x3ea", mocks: func() {
				for i := 1; i <= 4; i++ {
					mockTraceBlock(fmt.Sprintf("http://rpc%d.localhost", i), []interface{}{}, "")
				}
			}},
			request: func() *common.NormalizedRequest {
				return common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":1,"method":"trace_block","params":["0x3df"]}`))
			},
			want: []string{"[]"},
		},
	} {
		for _, withPolicy := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/ConsensusConfigured=%v", sc.name, withPolicy), func(t *testing.T) {
				t.Cleanup(util.ResetGock)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				opts := sc.opts
				fs := &common.FailsafeConfig{
					MatchMethod: "*",
					Retry:       &common.RetryPolicyConfig{MaxAttempts: 2, Delay: common.Duration(10 * time.Millisecond)},
				}
				if withPolicy {
					fs.Consensus = &common.ConsensusPolicyConfig{MaxParticipants: 2, AgreementThreshold: 2}
					require.NoError(t, fs.Consensus.SetDefaults())
				}
				opts.failsafe = []*common.FailsafeConfig{fs}
				opts.network = func(cfg *common.NetworkConfig) {
					cfg.DirectiveDefaults = &common.DirectiveDefaultsConfig{
						SkipConsensus: util.BoolPtr(true),
						RetryEmpty:    util.BoolPtr(true),
					}
					cfg.Evm.MarkEmptyAsErrorMethods = []string{"trace_block"}
				}
				network, _, _ := setupFailoverFixture(t, ctx, opts)

				req := sc.request()
				req.SetNetwork(network)
				resp, err := network.Forward(ctx, req)
				require.Zero(t, req.ExecState().ConsensusSlots.Load(), "consensus must not run")
				require.NoError(t, err)
				require.NotNil(t, resp)
				defer resp.Release()
				require.Contains(t, sc.want, resultOf(t, ctx, resp))
			})
		}
	}
}
