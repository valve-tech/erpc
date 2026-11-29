package erpc

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/internal/policy"
	"github.com/erpc/erpc/test/chainsim"
	"github.com/erpc/erpc/util"
	"github.com/h2non/gock"
	"github.com/stretchr/testify/require"
)

// rpc1 refuses the whole range, 0x1 to 0x10, as too large, and eRPC fetches
// it in halves from any upstream. The reply names an upstream only when that
// upstream supplied every piece: never rpc1 for having refused.
// The same holds for a trace_filter that eRPC splits in advance.
func TestMergedReplyNamesOnlyTheUpstreamOfEveryPiece(t *testing.T) {
	const tooLarge = `"error":{"code":-32005,"message":"query returned more than 10000 results"}`
	const internal = `"error":{"code":-32603,"message":"internal error"}`
	for _, kind := range []string{
		"eth_getLogs", "trace_filter", "trace_filter in advance", "arbtrace_filter", "arbtrace_filter in advance",
	} {
		method, advance := strings.CutSuffix(kind, " in advance")
		for _, tc := range []struct {
			name   string
			serves []string // the pieces rpc1 answers, by fromBlock
			want   string
		}{
			{"TheRefuserSuppliesNothing", nil, "rpc2"},
			{"TwoUpstreamsSupplyIt", []string{`"0x1"`}, ""},
			{"TheRefuserSuppliesEveryPiece", []string{`"0x1"`, `"0x9"`}, "rpc1"},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				util.ResetGock()
				defer util.ResetGock()
				util.SetupMocksForEvmStatePoller()
				reply := func(host, answer string, match func(body string) bool) {
					gock.New("http://" + host + ".localhost").Post("").Persist().
						Filter(func(r *http.Request) bool {
							body := util.SafeReadBody(r)
							return r.URL.Host == host+".localhost" && strings.Contains(body, method) && match(body)
						}).Reply(200).JSON([]byte(`{"jsonrpc":"2.0","id":1,` + answer + `}`))
				}
				whole := func(body string) bool {
					return strings.Contains(body, `"fromBlock":"0x1"`) && strings.Contains(body, `"toBlock":"0x10"`)
				}
				served := func(body string) bool {
					for _, from := range tc.serves {
						if strings.Contains(body, `"fromBlock":`+from) {
							return true
						}
					}
					return false
				}
				logs := `"result":[{"address":"0x0000000000000000000000000000000000000001","blockNumber":"0x1","logIndex":"0x0"}]`
				var wholeSent atomic.Int32
				reply("rpc1", tooLarge, func(b string) bool {
					if whole(b) {
						wholeSent.Add(1)
					}
					return whole(b)
				})
				reply("rpc1", logs, func(b string) bool { return !whole(b) && served(b) })
				reply("rpc1", internal, func(b string) bool { return !whole(b) && !served(b) })
				reply("rpc2", logs, func(b string) bool { return !whole(b) })
				reply("rpc2", tooLarge, whole)

				cfg := &common.Config{
					Server: &common.ServerConfig{MaxTimeout: common.Duration(10 * time.Second).Ptr()},
					Projects: []*common.ProjectConfig{{
						Id: "test_project",
						Networks: []*common.NetworkConfig{{
							Architecture: common.ArchitectureEvm,
							Evm: &common.EvmNetworkConfig{
								ChainId: 123, GetLogsSplitOnError: util.BoolPtr(true), TraceFilterSplitOnError: util.BoolPtr(true),
							},
							Failsafe: []*common.FailsafeConfig{{MatchMethod: "*", Retry: &common.RetryPolicyConfig{MaxAttempts: 2}}},
						}},
					}},
					RateLimiters: &common.RateLimiterConfig{},
				}
				for i := 1; i <= 2; i++ {
					cfg.Projects[0].Upstreams = append(cfg.Projects[0].Upstreams, &common.UpstreamConfig{
						Id: fmt.Sprintf("rpc%d", i), Type: common.UpstreamTypeEvm, Endpoint: fmt.Sprintf("http://rpc%d.localhost", i),
						Evm:     &common.EvmUpstreamConfig{ChainId: 123},
						JsonRpc: &common.JsonRpcUpstreamConfig{SupportsBatch: util.BoolPtr(false)},
					})
					if advance {
						cfg.Projects[0].Upstreams[i-1].Evm.TraceFilterAutoSplittingRangeThreshold = 8
					}
				}
				send, _, _, shutdown, e := createServerTestFixtures(cfg, t)
				defer shutdown()
				prj, err := e.GetProject("test_project")
				require.NoError(t, err)
				policy.OverrideAllForTest(prj.policyEngine, "rpc1", "rpc2")

				one := `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":[{"fromBlock":"0x1","toBlock":"0x10"}]}`
				_, h, body := send(one, nil, nil)
				require.Equal(t, 2, strings.Count(body, `"blockNumber"`), "both pieces: %s", body)
				require.Equal(t, advance, wholeSent.Load() == 0, "the split is the one under test")
				require.Equal(t, tc.want, h["X-Erpc-Upstream"])
				require.Empty(t, h["X-Erpc-Served-Local"], "the data came from upstreams")

				_, bh, _ := send("["+one+"]", nil, nil)
				require.Equal(t, tc.want, bh["X-Erpc-Served-Ids"])
				if tc.want == "" {
					require.Equal(t, "-", bh["X-Erpc-Served"])
				} else {
					require.Equal(t, "0", bh["X-Erpc-Served"])
				}
			})
		}
	}
}

// rpc1 takes 2 blocks at a time, so eRPC fetches 0x1 to 0x4 from it in two
// pieces. When the cache holds one, rpc1 did not supply the whole reply and
// is not named. When it holds both, the reply is a cache hit.
func TestMergedReplyWithCachedPiecesNamesNobody(t *testing.T) {
	for _, tc := range []struct {
		name        string
		cached      [][2]string
		cache, want string
		empty       bool // every piece is []
	}{
		{"NothingCached", nil, "MISS", "rpc1", false},
		{"OnePieceCached", [][2]string{{"0x1", "0x2"}}, "MISS", "", false},
		{"EveryPieceCached", [][2]string{{"0x1", "0x2"}, {"0x3", "0x4"}}, "HIT", "", false},
		{"OneEmptyPieceCached", [][2]string{{"0x1", "0x2"}}, "MISS", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			util.ResetGock()
			defer util.ResetGock()
			util.SetupMocksForEvmStatePoller()
			result, count := `[{"address":"0x0000000000000000000000000000000000000001","blockNumber":"0x1","logIndex":"0x0"}]`, 2
			if tc.empty {
				result, count = `[]`, 0
			}
			gock.New("http://rpc1.localhost").Post("").Persist().
				Filter(func(r *http.Request) bool { return strings.Contains(util.SafeReadBody(r), "eth_getLogs") }).
				Reply(200).JSON([]byte(`{"jsonrpc":"2.0","id":1,"result":` + result + `}`))
			cfg := &common.Config{
				Server: &common.ServerConfig{MaxTimeout: common.Duration(10 * time.Second).Ptr()},
				Database: &common.DatabaseConfig{EvmJsonRpcCache: &common.CacheConfig{
					Connectors: []*common.ConnectorConfig{{Id: "mem", Driver: common.DriverMemory, Memory: &common.MemoryConnectorConfig{MaxItems: 1000, MaxTotalSize: "10MB"}}},
				}},
				Projects: []*common.ProjectConfig{{
					Id:       "test_project",
					Networks: []*common.NetworkConfig{{Architecture: common.ArchitectureEvm, Evm: &common.EvmNetworkConfig{ChainId: 123}}},
					Upstreams: []*common.UpstreamConfig{{
						Id: "rpc1", Type: common.UpstreamTypeEvm, Endpoint: "http://rpc1.localhost",
						Evm:     &common.EvmUpstreamConfig{ChainId: 123, GetLogsAutoSplittingRangeThreshold: 2},
						JsonRpc: &common.JsonRpcUpstreamConfig{SupportsBatch: util.BoolPtr(false)},
					}},
				}},
				RateLimiters: &common.RateLimiterConfig{},
			}
			for _, f := range []common.DataFinalityState{common.DataFinalityStateFinalized, common.DataFinalityStateUnfinalized, common.DataFinalityStateUnknown} {
				cfg.Database.EvmJsonRpcCache.Policies = append(cfg.Database.EvmJsonRpcCache.Policies, &common.CachePolicyConfig{
					Network: "*", Method: "eth_getLogs", Finality: f, Connector: "mem", TTL: common.FixedDuration(time.Minute),
					Empty: common.CacheEmptyBehaviorAllow,
				})
			}
			send, _, _, shutdown, _ := createServerTestFixtures(cfg, t)
			defer shutdown()
			logs := func(from, to string) string {
				return `{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"` + from + `","toBlock":"` + to + `"}]}`
			}
			for _, p := range tc.cached {
				require.Eventually(t, func() bool {
					_, h, _ := send(logs(p[0], p[1]), nil, nil)
					return h["X-Erpc-Cache"] == "HIT"
				}, 5*time.Second, 50*time.Millisecond, "the cache takes the piece")
			}

			_, h, body := send(logs("0x1", "0x4"), nil, nil)
			require.Equal(t, count, strings.Count(body, `"blockNumber"`), "both pieces: %s", body)
			require.Equal(t, tc.cache, h["X-Erpc-Cache"])
			require.Equal(t, tc.want, h["X-Erpc-Upstream"])
		})
	}
}

// Under consensus, eRPC splits eth_getLogs in advance for the whole network,
// and each piece is its own round. rpc1 is first in routed order, so it
// supplies each piece that the cache does not.
func TestMergedReplyUnderConsensus(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cached bool
		want   string
	}{{"NothingCached", false, "rpc1"}, {"OnePieceCached", true, ""}} {
		t.Run(tc.name, func(t *testing.T) {
			util.ResetGock()
			defer util.ResetGock()
			util.SetupMocksForEvmStatePoller()
			var whole atomic.Int32
			cfg := &common.Config{
				Server: &common.ServerConfig{MaxTimeout: common.Duration(10 * time.Second).Ptr()},
				Database: &common.DatabaseConfig{EvmJsonRpcCache: &common.CacheConfig{
					Connectors: []*common.ConnectorConfig{{Id: "mem", Driver: common.DriverMemory, Memory: &common.MemoryConnectorConfig{MaxItems: 1000, MaxTotalSize: "10MB"}}},
				}},
				Projects: []*common.ProjectConfig{{
					Id: "test_project",
					Networks: []*common.NetworkConfig{{
						Architecture: common.ArchitectureEvm, Evm: &common.EvmNetworkConfig{ChainId: 123},
						Failsafe: []*common.FailsafeConfig{{MatchMethod: "*", Consensus: &common.ConsensusPolicyConfig{MaxParticipants: 2, AgreementThreshold: 2}}},
					}},
				}},
				RateLimiters: &common.RateLimiterConfig{},
			}
			for _, f := range []common.DataFinalityState{common.DataFinalityStateFinalized, common.DataFinalityStateUnfinalized, common.DataFinalityStateUnknown} {
				cfg.Database.EvmJsonRpcCache.Policies = append(cfg.Database.EvmJsonRpcCache.Policies, &common.CachePolicyConfig{
					Network: "*", Method: "eth_getLogs", Finality: f, Connector: "mem", TTL: common.FixedDuration(time.Minute),
				})
			}
			for i := 1; i <= 2; i++ {
				host := fmt.Sprintf("rpc%d", i)
				gock.New("http://" + host + ".localhost").Post("").Persist().
					Filter(func(r *http.Request) bool {
						// gock also sees this test's own request to eRPC.
						body := util.SafeReadBody(r)
						if r.URL.Host != host+".localhost" || !strings.Contains(body, "eth_getLogs") {
							return false
						}
						if strings.Contains(body, `"fromBlock":"0x1"`) && strings.Contains(body, `"toBlock":"0x4"`) {
							whole.Add(1)
						}
						return true
					}).
					Reply(200).JSON([]byte(`{"jsonrpc":"2.0","id":1,"result":[{"address":"0x0000000000000000000000000000000000000001","blockNumber":"0x1","logIndex":"0x0"}]}`))
				cfg.Projects[0].Upstreams = append(cfg.Projects[0].Upstreams, &common.UpstreamConfig{
					Id: host, Type: common.UpstreamTypeEvm, Endpoint: "http://" + host + ".localhost",
					Evm:     &common.EvmUpstreamConfig{ChainId: 123, GetLogsAutoSplittingRangeThreshold: 2},
					JsonRpc: &common.JsonRpcUpstreamConfig{SupportsBatch: util.BoolPtr(false)},
				})
			}
			send, _, _, shutdown, e := createServerTestFixtures(cfg, t)
			defer shutdown()
			prj, err := e.GetProject("test_project")
			require.NoError(t, err)
			policy.OverrideAllForTest(prj.policyEngine, "rpc1", "rpc2")
			logs := func(to string) string {
				return `{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x1","toBlock":"` + to + `"}]}`
			}
			if tc.cached {
				require.Eventually(t, func() bool {
					_, h, _ := send(logs("0x2"), nil, nil)
					return h["X-Erpc-Cache"] == "HIT"
				}, 5*time.Second, 50*time.Millisecond, "the cache takes the piece")
			}

			_, h, body := send(logs("0x4"), nil, nil)
			require.Equal(t, 2, strings.Count(body, `"blockNumber"`), "both pieces: %s", body)
			require.Zero(t, whole.Load(), "split before any upstream was asked")
			require.Equal(t, "MISS", h["X-Erpc-Cache"])
			require.Equal(t, tc.want, h["X-Erpc-Upstream"])
		})
	}
}

// Past the cache's newest block, eRPC takes the blocks up to it from the
// cache and the rest from an upstream. That upstream supplied only a part.
func TestMergedReplyPastTheCacheHeadNamesNobody(t *testing.T) {
	id := fmt.Sprintf("bds-merged-%d", time.Now().UnixNano()) // its metrics outlive the test
	n := newCacheHeadNode(t, id, 3*time.Second, false)
	tip := n.chain.Tip().Number
	from, head := tip-16, tip-4
	n.bds.set(head, 0)
	n.nw.chainTracker.MarkRead()
	require.Eventually(t, func() bool { return cacheConnectorHead(id) == float64(head) }, 10*time.Second, 20*time.Millisecond)

	logs := func(from, to uint64) string {
		return fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x%x","toBlock":"0x%x","address":"%s"}]}`,
			from, to, chainsim.Filters[0].Address.Hex())
	}
	resp, raw := n.post(logs(from, tip))
	require.Contains(t, string(raw), `"result"`)
	var below int
	for _, rg := range n.bds.ranges() {
		if rg == [2]uint64{from, head} {
			below++
		}
	}
	require.Equal(t, 1, below, "the cache supplied the part up to its head")
	require.Equal(t, "MISS", resp.Header.Get("X-ERPC-Cache"))
	require.Empty(t, resp.Header.Get("X-ERPC-Upstream"))
	require.Empty(t, resp.Header.Get("X-ERPC-Served-Local"))

	// Above the cache's head, the upstream supplies the whole reply.
	resp, raw = n.post(logs(head+1, tip))
	require.Contains(t, string(raw), `"result"`)
	require.NotEmpty(t, resp.Header.Get("X-ERPC-Upstream"))
}
