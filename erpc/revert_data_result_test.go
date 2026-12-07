package erpc

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/gorilla/websocket"
	"github.com/h2non/gock"
	"github.com/stretchr/testify/require"
)

const revertBytes = "0x08c379a0000000000000000000000000000000000000000000000000000000000000002000000000000000000000000000000000000000000000000000000000000000046e6f706500000000000000000000000000000000000000000000000000000000"

func revertDataCall(method string) string {
	params := `["0x` + strings.Repeat("0", 63) + `1"]`
	switch method {
	case "eth_call", "eth_estimateGas":
		params = `[{"to":"0x0000000000000000000000000000000000000001","data":"0x"},"0x1"]`
	case "eth_getStorageAt":
		params = `["0x0000000000000000000000000000000000000001","0x0","0x1"]`
	}
	return `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":` + params + `}`
}

// Revert data that is a method's answer reaches the client unchanged, and one
// upstream call is enough, with consensus too when both upstreams agree. A
// call whose output is a revert is still error 3. The cache keeps an answer
// of a cacheable method, and never a revert. Through the real HTTP server.
func TestRevertDataIsAResultWhereItIsTheAnswer(t *testing.T) {
	for _, tc := range []struct {
		method, result string
		revert         bool
		cached         bool // the second read is a cache hit
		consensus      bool
	}{
		{"ots_getTransactionError", revertBytes, false, false, false},
		{"ots_getTransactionError", "0x7681f0be", false, false, false},
		{"ots_getTransactionError", "0x4e487b710000000000000000000000000000000000000000000000000000000000000011", false, false, false}, // Panic(uint256)
		{"ots_getTransactionError", "0x", false, false, false},
		{"eth_call", revertBytes, true, false, false},
		{"eth_estimateGas", revertBytes, true, false, false},
		{"eth_getStorageAt", revertBytes, false, true, false},
		{"eth_call", "0x0700", false, true, false}, // the cache works: its revert above is kept out
		{"ots_getTransactionError", revertBytes, false, false, true},
		{"eth_call", revertBytes, true, false, true},
	} {
		t.Run(fmt.Sprintf("%s/%.10s/consensus=%v", tc.method, tc.result, tc.consensus), func(t *testing.T) {
			util.ResetGock()
			defer util.ResetGock()
			util.SetupMocksForEvmStatePoller()
			var calls atomic.Int32
			cfg := &common.Config{
				Server: &common.ServerConfig{MaxTimeout: common.Duration(10 * time.Second).Ptr()},
				Database: &common.DatabaseConfig{EvmJsonRpcCache: &common.CacheConfig{
					Connectors: []*common.ConnectorConfig{{Id: "mem", Driver: common.DriverMemory, Memory: &common.MemoryConnectorConfig{MaxItems: 1000, MaxTotalSize: "10MB"}}},
				}},
				Projects: []*common.ProjectConfig{{
					Id: "test_project",
					Networks: []*common.NetworkConfig{{
						Architecture: common.ArchitectureEvm, Evm: &common.EvmNetworkConfig{ChainId: 123},
						Failsafe: []*common.FailsafeConfig{{MatchMethod: "*", Retry: &common.RetryPolicyConfig{MaxAttempts: 3}}},
					}},
				}},
				RateLimiters: &common.RateLimiterConfig{},
			}
			wantCalls := 1
			if tc.consensus {
				wantCalls = 2
				cfg.Projects[0].Networks[0].Failsafe[0] = &common.FailsafeConfig{MatchMethod: "*", Consensus: &common.ConsensusPolicyConfig{
					MaxParticipants: 2, AgreementThreshold: 2,
				}}
			}
			for _, f := range []common.DataFinalityState{common.DataFinalityStateFinalized, common.DataFinalityStateUnfinalized, common.DataFinalityStateUnknown, common.DataFinalityStateRealtime} {
				cfg.Database.EvmJsonRpcCache.Policies = append(cfg.Database.EvmJsonRpcCache.Policies, &common.CachePolicyConfig{
					Network: "*", Method: "*", Finality: f, Connector: "mem", TTL: common.FixedDuration(time.Minute),
				})
			}
			for i := 1; i <= 2; i++ {
				host := fmt.Sprintf("rpc%d", i)
				gock.New("http://" + host + ".localhost").Post("").Persist().
					Filter(func(r *http.Request) bool {
						if r.URL.Host != host+".localhost" || !strings.Contains(util.SafeReadBody(r), tc.method) {
							return false
						}
						calls.Add(1)
						return true
					}).Reply(200).JSON([]byte(`{"jsonrpc":"2.0","id":1,"result":"` + tc.result + `"}`))
				cfg.Projects[0].Upstreams = append(cfg.Projects[0].Upstreams, &common.UpstreamConfig{
					Id: host, Type: common.UpstreamTypeEvm, Endpoint: "http://" + host + ".localhost",
					Evm:     &common.EvmUpstreamConfig{ChainId: 123},
					JsonRpc: &common.JsonRpcUpstreamConfig{SupportsBatch: util.BoolPtr(false)},
				})
			}
			send, _, _, shutdown, _ := createServerTestFixtures(cfg, t)
			defer shutdown()

			status, h, body := send(revertDataCall(tc.method), nil, nil)
			require.Equal(t, http.StatusOK, status)
			requireRevertReply(t, body, tc.result, tc.revert)
			if tc.result != "0x" { // eRPC asks again for an empty answer, as before
				require.EqualValues(t, wantCalls, calls.Load(), "neither an answer nor a revert is retried")
				require.Equal(t, fmt.Sprint(wantCalls), h["X-Erpc-Upstream-Attempts"])
			}

			time.Sleep(300 * time.Millisecond) // cache writes are asynchronous
			_, h, body = send(revertDataCall(tc.method), nil, nil)
			requireRevertReply(t, body, tc.result, tc.revert)
			require.Equal(t, tc.cached, h["X-Erpc-Cache"] == "HIT", "second read: %s", h["X-Erpc-Cache"])
		})
	}
}

func requireRevertReply(t *testing.T, body, result string, revert bool) {
	t.Helper()
	var r struct {
		Result *string `json:"result"`
		Error  *struct {
			Code int             `json:"code"`
			Data json.RawMessage `json:"data"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &r), body)
	if revert {
		require.Nil(t, r.Result, body)
		require.NotNil(t, r.Error, body)
		require.Equal(t, 3, r.Error.Code)
		require.Equal(t, `"`+result+`"`, string(r.Error.Data))
		return
	}
	require.Nil(t, r.Error, body)
	require.NotNil(t, r.Result, body)
	require.Equal(t, result, *r.Result)
}

// The same, from a WebSocket upstream to a WebSocket client.
func TestRevertDataResultOverWebSocket(t *testing.T) {
	up := mockWsUpstream(t, func(conn *websocket.Conn) {
		standardMockWsHandler(conn, func(method string, id interface{}, req map[string]interface{}) {
			result := "0x1"
			if method == "ots_getTransactionError" || method == "eth_call" {
				result = revertBytes
			}
			_ = mockWriteJSON(conn, map[string]interface{}{"jsonrpc": "2.0", "id": id, "result": result})
		})
	})
	defer up.Close()
	setupGock()
	t.Cleanup(util.ResetGock)
	cfg := standardWsConfig("ws" + strings.TrimPrefix(up.URL, "http"))
	cfg.Projects[0].Upstreams = cfg.Projects[0].Upstreams[1:]
	require.Equal(t, "ws-upstream", cfg.Projects[0].Upstreams[0].Id)
	addr, cleanup := setupTestERPCServer(t, cfg)
	defer cleanup()
	time.Sleep(2 * time.Second)
	conn, _, err := websocket.DefaultDialer.Dial(fmt.Sprintf("ws://%s/test_ws/evm/123", addr), nil)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	for method, revert := range map[string]bool{"ots_getTransactionError": false, "eth_call": true} {
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(revertDataCall(method))))
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		_, msg, err := conn.ReadMessage()
		require.NoError(t, err)
		requireRevertReply(t, string(msg), revertBytes, revert)
	}
}
