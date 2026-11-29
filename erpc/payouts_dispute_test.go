package erpc

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/h2non/gock"
	"github.com/stretchr/testify/require"
)

// disputeRound sends one request through the sampling policy. answers and
// tags are by host: rpc1..rpc4 (primary-1, primary-2, fallback-1, fallback-2).
type disputeRound struct {
	answer, upstream, errText string
	withoutReference          bool
	records                   []string
	marked                    []string
}

func runDisputeRound(t *testing.T, fallbackTag string, answers [4]string, order []string) disputeRound {
	t.Helper()
	const method = "eth_getBalance"
	defer util.ResetGock()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir := t.TempDir()
	policy := samplingConsensusPolicy(t)
	policy.DisputeFallbackTag = fallbackTag
	policy.MisbehaviorsDestination = &common.MisbehaviorsDestinationConfig{Type: common.MisbehaviorsDestinationTypeFile, Path: dir}
	require.NoError(t, policy.SetDefaults())
	network, ups, mt := setupFailoverFixture(t, ctx, failoverFixtureOpts{
		primaryLatest: "0x3ea", fallbackLatest: "0x3ea", configure: samplingUpstreams,
		failsafe: []*common.FailsafeConfig{{MatchMethod: "*", Consensus: policy}},
		mocks: func() {
			for i, a := range answers {
				gock.New(fmt.Sprintf("http://rpc%d.localhost", i+1)).Post("").Persist().
					Filter(func(r *http.Request) bool { return strings.Contains(util.SafeReadBody(r), method) }).
					Reply(200).JSON([]byte(`{"jsonrpc":"2.0","id":1,` + a + `}`))
			}
		},
	})
	network.PinUpstreamOrderForTest(order...)

	req := common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":["0xdead","0x3d0"]}`))
	req.SetNetwork(network)
	resp, err := network.Forward(ctx, req)
	out := disputeRound{withoutReference: req.ExecState().Snapshot().ConsensusWithoutReference}
	if err != nil {
		out.errText = common.ErrorSummary(err)
	} else {
		out.answer, out.upstream = strings.Trim(resultOf(t, ctx, resp), `"`), resp.UpstreamId()
	}
	// The analyzer exports after it has answered the client.
	time.Sleep(700 * time.Millisecond)
	require.NoError(t, filepath.Walk(dir, func(p string, info os.FileInfo, werr error) error {
		if werr != nil || info.IsDir() {
			return werr
		}
		b, rerr := os.ReadFile(p)
		for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
			if line != "" {
				out.records = append(out.records, line)
			}
		}
		return rerr
	}))
	for _, u := range ups {
		if mt.GetUpstreamMethodMetrics(u, method, common.DataFinalityStateAll).MisbehaviorsTotal.Load() > 0 {
			out.marked = append(out.marked, u.Id())
		}
	}
	return out
}

func TestDisputeFallbackTag(t *testing.T) {
	ok := func(v string) string { return `"result":"` + v + `"` }
	missing := `"error":{"code":-32000,"message":"missing trie node abc"}`
	revert := `"error":{"code":3,"message":"execution reverted"}`
	ownFirst := []string{"primary-1", "primary-2", "fallback-1", "fallback-2"}

	for _, tc := range []struct {
		name             string
		answers          [4]string
		order            []string
		answer, upstream string // upstream "" is not checked: the round has a winner
		errText          string
		records          int
		suspect, unref   bool
		marked           []string
	}{
		{name: "AllAgree", answers: [4]string{ok("0xa"), ok("0xa"), ok("0xa"), ok("0xa")}, answer: "0xa"},
		{name: "ProviderWrongIsMarked", answers: [4]string{ok("0xa"), ok("0xa"), ok("0xb"), ok("0xa")}, answer: "0xa", records: 1, marked: []string{"fallback-1"}},
		{name: "TieAgainstBothOwnNodesMarksNobody", answers: [4]string{ok("0xa"), ok("0xa"), ok("0xb"), ok("0xb")}, answer: "0xa", records: 1, suspect: true},
		{name: "OwnNodesSplitTwoTwo", answers: [4]string{ok("0xa"), ok("0xb"), ok("0xa"), ok("0xb")}, answer: "0xa", upstream: "primary-1", records: 1, suspect: true},
		{name: "OneOwnNodeSidesWithTheOthers", answers: [4]string{ok("0xa"), ok("0xb"), ok("0xb"), ok("0xb")}, answer: "0xa", upstream: "primary-1", records: 1, suspect: true},
		{name: "AllDifferentMarksNobody", answers: [4]string{ok("0xa"), ok("0xb"), ok("0xc"), ok("0xd")}, answer: "0xa", upstream: "primary-1", records: 1, suspect: true},
		{name: "RoutedOrderPicksTheOwnNode", answers: [4]string{ok("0xa"), ok("0xb"), ok("0xc"), ok("0xd")},
			order: []string{"fallback-1", "primary-2", "primary-1", "fallback-2"}, answer: "0xb", upstream: "primary-2", records: 1, suspect: true},
		{name: "ARevertIsAnAnswer", answers: [4]string{revert, ok("0xa"), ok("0xa"), ok("0xa")}, errText: "execution reverted", records: 1, suspect: true},
		{name: "AnUnavailableOwnNodeIsNotADisagreement", answers: [4]string{missing, ok("0xa"), ok("0xa"), ok("0xb")}, answer: "0xa", upstream: "primary-2", records: 1},
		{name: "NoOwnAnswerServesWithoutReference", answers: [4]string{missing, missing, ok("0xb"), ok("0xb")}, answer: "0xb", upstream: "fallback-1", records: 1, unref: true},
		// The quota reorder puts the provider (fallback-1) before the public
		// upstream. The client's answer must follow the routed order.
		{name: "NoOwnAnswerFollowsTheRoutedOrder", answers: [4]string{missing, missing, ok("0xb"), ok("0xb")},
			order: []string{"primary-1", "primary-2", "fallback-2", "fallback-1"}, answer: "0xb", upstream: "fallback-2", records: 1, unref: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			order := tc.order
			if order == nil {
				order = ownFirst
			}
			got := runDisputeRound(t, "rank:1", tc.answers, order)
			if tc.errText != "" {
				require.Contains(t, got.errText, tc.errText)
			} else {
				require.Empty(t, got.errText)
			}
			require.Equal(t, tc.answer, got.answer)
			if tc.upstream != "" {
				require.Equal(t, tc.upstream, got.upstream)
			}
			require.Equal(t, tc.unref, got.withoutReference)
			require.ElementsMatch(t, tc.marked, got.marked)
			require.Len(t, got.records, tc.records)
			for _, rec := range got.records {
				require.Equal(t, tc.suspect, strings.Contains(rec, `"reference_suspect":true`), rec)
				require.Equal(t, tc.unref, strings.Contains(rec, `"served_without_reference":true`), rec)
			}
		})
	}

	t.Run("UnsetKeepsTheDispute", func(t *testing.T) {
		got := runDisputeRound(t, "", [4]string{ok("0xa"), ok("0xb"), ok("0xa"), ok("0xb")}, ownFirst)
		require.Contains(t, got.errText, "ErrConsensusCompositionDispute")
		require.Empty(t, got.records)
		require.False(t, got.withoutReference)
	})
}
