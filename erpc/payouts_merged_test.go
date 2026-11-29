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
	for _, kind := range []string{"eth_getLogs", "trace_filter", "trace_filter in advance"} {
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
