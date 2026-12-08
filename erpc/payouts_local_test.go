package erpc

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/internal/policy"
	"github.com/erpc/erpc/util"
	"github.com/h2non/gock"
	"github.com/stretchr/testify/require"
)

// localHeaders returns what one reply and a batch of it say about who
// supplied it.
func localHeaders(resp *common.NormalizedResponse) (local, upstream, served string) {
	one, batch := httptest.NewRecorder(), httptest.NewRecorder()
	setResponseHeaders(context.Background(), resp, one, common.ExecutionHeadersSummary)
	costTestServer(&common.ServerConfig{}).writeBatchExecHeaders(context.Background(), batch, []interface{}{resp})
	return one.Header().Get("X-ERPC-Served-Local"), one.Header().Get("X-ERPC-Upstream"), batch.Header().Get("X-ERPC-Served")
}

// An answer that eRPC made says so, over HTTP, alone and in a batch, and
// names no upstream. An upstream's answer does not say it.
func TestLocalAnswersSayTheyAreLocal(t *testing.T) {
	util.ResetGock()
	defer util.ResetGock()
	stpHeads(func() int64 { return bniLaggingHead })
	setupBniPollerMocks()
	setupBniBlockNumberMocks()
	for i := 1; i <= 3; i++ {
		gock.New(fmt.Sprintf("http://rpc%d.localhost", i)).Post("").Persist().
			Filter(func(r *http.Request) bool { return strings.Contains(util.SafeReadBody(r), "eth_gasPrice") }).
			Reply(200).JSON([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`))
	}
	cfg := bniConfig(false, nil)
	cfg.Projects[0].Networks[0].StaticResponses = []*common.StaticResponseConfig{
		{Method: "eth_static", Response: &common.StaticResponseBodyConfig{Result: "0x5"}},
	}
	send, _, shutdown := bniServedTipBoot(t, cfg, "rpc2", "rpc1")
	defer shutdown()

	for _, tc := range []struct {
		method string
		query  map[string]string
		local  bool
	}{
		{"eth_chainId", nil, true},
		{"eth_blockNumber", nil, true},
		{"eth_static", nil, true},
		{"eth_gasPrice", nil, false},
		{"eth_blockNumber", map[string]string{"enforce-highest-block": "false"}, false},
	} {
		t.Run(fmt.Sprintf("%s/%v", tc.method, tc.local), func(t *testing.T) {
			one := `{"jsonrpc":"2.0","id":1,"method":"` + tc.method + `","params":[]}`
			_, h, body := send(one, nil, tc.query)
			require.Contains(t, body, `"result"`)
			_, bh, _ := send("["+one+"]", nil, tc.query)
			if tc.local {
				require.Equal(t, "true", h["X-Erpc-Served-Local"])
				require.Empty(t, h["X-Erpc-Upstream"])
				require.Equal(t, "l", bh["X-Erpc-Served"])
				require.Empty(t, bh["X-Erpc-Served-Ids"])
				return
			}
			require.Empty(t, h["X-Erpc-Served-Local"])
			require.NotEmpty(t, h["X-Erpc-Upstream"])
			require.Equal(t, "0", bh["X-Erpc-Served"])
		})
	}
}

// With evm.forwardBlockNumber an upstream answers eth_blockNumber. When it is
// behind, eRPC replaces its number: that answer is eRPC's, not its. A number
// that eRPC leaves alone is the upstream's.
func TestCorrectedBlockNumberIsLocal(t *testing.T) {
	for _, tc := range []struct {
		first string // rpc1 answers 0x800, rpc2 0x1000
		head  int64  // the served head
		want  int64
		local bool
	}{
		{"rpc1", 0x900, 0x900, true},
		{"rpc2", 0x900, 0x1000, false},
	} {
		t.Run(tc.first, func(t *testing.T) {
			util.ResetGock()
			defer util.ResetGock()
			stpHeads(func() int64 { return tc.head })
			setupBniPollerMocks()
			setupBniBlockNumberMocks()
			cfg := bniConfig(false, nil)
			cfg.Projects[0].Networks[0].Evm.ForwardBlockNumber = util.BoolPtr(true)
			send, _, _, shutdown, e := createServerTestFixtures(cfg, t)
			defer shutdown()
			prj, err := e.GetProject("test_project")
			require.NoError(t, err)
			policy.OverrideAllForTest(prj.policyEngine, tc.first)
			ntw, err := prj.GetNetwork(context.Background(), util.EvmNetworkId(123))
			require.NoError(t, err)
			require.Eventually(t, func() bool { return servedHead(ntw, context.Background()).Latest == tc.head }, 5*time.Second, 50*time.Millisecond)

			got, h := bniSend(t, send, nil, nil)
			require.Equal(t, tc.want, got)
			if tc.local {
				require.Equal(t, "true", h["X-Erpc-Served-Local"])
				require.Empty(t, h["X-Erpc-Upstream"])
			} else {
				require.Empty(t, h["X-Erpc-Served-Local"])
				require.Equal(t, tc.first, h["X-Erpc-Upstream"])
			}
			require.Equal(t, "1", h["X-Erpc-Upstream-Attempts"], "the upstream was called either way")
		})
	}
}

// A block above Latest, on an upstream that has no answer: eRPC writes the
// null and no longer names that upstream for it. A null the upstream itself
// sent is still its answer.
func TestLocalNullDoesNotNameTheUpstreamThatHadNoAnswer(t *testing.T) {
	for _, tc := range []struct {
		name, answer string
		local        bool
	}{
		{"UpstreamSaysMissingData", `"error":{"code":-32000,"message":"header not found"}`, true},
		{"UpstreamSaysNull", `"result":null`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			util.ResetGock()
			defer util.ResetGock()
			util.SetupMocksForEvmStatePoller()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			gock.New("http://lc2.localhost").Post("").Persist().
				Filter(func(r *http.Request) bool { return strings.Contains(util.SafeReadBody(r), `"0x65"`) }).
				Reply(200).JSON([]byte(`{"jsonrpc":"2.0","id":1,` + tc.answer + `}`))
			// In 0.6.0 the missing-data case also reaches lc1, whose head is 100,
			// before the answer is settled. Production answers that block with
			// "header not found", so lc1 answers the same way here.
			if tc.local {
				gock.New("http://lc1.localhost").Post("").Persist().
					Filter(func(r *http.Request) bool { return strings.Contains(util.SafeReadBody(r), `"0x65"`) }).
					Reply(200).JSON([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"header not found"}}`))
			}
			network, _ := setupServedTipNetwork(t, ctx, []servedTipFixture{
				{id: "lc1", chainID: 123, latestBlock: 100},
				{id: "lc2", chainID: 123, latestBlock: 101},
			})
			network.PinUpstreamOrderForTest("lc2", "lc1")
			resp := forwardGetBlockByNumber(t, ctx, network, "0x65")
			require.True(t, resp.IsResultEmptyish(ctx))
			local, upstream, served := localHeaders(resp)
			if tc.local {
				require.Equal(t, []string{"true", "", "l"}, []string{local, upstream, served})
			} else {
				require.Equal(t, []string{"", "lc2", "0"}, []string{local, upstream, served})
			}
		})
	}
}

// The mark outranks an upstream, a cache hit outranks the mark, a shared
// reply keeps it, and no upstream alone is not local.
func TestLocalMark(t *testing.T) {
	up := common.NewFakeUpstream("up")
	headers := func(r *common.NormalizedResponse) []string {
		local, upstream, served := localHeaders(r)
		return []string{local, upstream, served}
	}
	require.Equal(t, []string{"true", "", "l"}, headers(routedResponse(t, "eth_call").MarkLocal().SetUpstream(up)))
	require.Equal(t, []string{"", "up", "c"}, headers(routedResponse(t, "eth_call").MarkLocal().SetUpstream(up).SetFromCache(true)))
	require.Equal(t, []string{"", "", "-"}, headers(routedResponse(t, "eth_getLogs")))

	for _, local := range []bool{true, false} {
		leader := servedBy(t, "up")
		if local {
			leader.MarkLocal()
		}
		m := NewMultiplexer("h")
		m.Close(context.Background(), leader, nil)
		select {
		case <-m.done:
		case <-time.After(time.Second):
			t.Fatal("the multiplexer did not close")
		}
		require.Equal(t, local, m.resp.IsLocal())
		require.Equal(t, "up", m.resp.UpstreamId())
	}

	// A merged answer's supplier outranks an upstream set later, and a shared
	// reply keeps it.
	for _, supplier := range []string{"", "other"} {
		leader := routedResponse(t, "eth_getLogs")
		leader.SetSupplier(supplier)
		leader.SetUpstream(up)
		m := NewMultiplexer("h")
		m.Close(context.Background(), leader, nil)
		require.Equal(t, supplier, common.SuppliedBy(leader))
		require.Equal(t, supplier, common.SuppliedBy(m.resp))
	}
}
