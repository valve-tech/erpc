package erpc

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// On a real WebSocket connection, a cost frame says who supplied each reply,
// as the HTTP headers do. A batch has one entry per reply it holds: a call
// without an id ran, and is metered, but has no reply and so no entry.
func TestWsCostFramesNameTheSource(t *testing.T) {
	up := mockWsUpstream(t, func(conn *websocket.Conn) {
		standardMockWsHandler(conn, func(method string, id interface{}, req map[string]interface{}) {
			reply := map[string]interface{}{"jsonrpc": "2.0", "id": id, "result": "0x1"}
			if method == "eth_call" {
				delete(reply, "result")
				reply["error"] = map[string]interface{}{"code": 3, "message": "execution reverted", "data": "0x08c379a0"}
			}
			_ = mockWriteJSON(conn, reply)
		})
	})
	defer up.Close()
	setupGock()
	t.Cleanup(util.ResetGock)

	dial := func(t *testing.T, mode *common.ExecutionHeadersMode) (func(string) (textproto.MIMEHeader, string), string) {
		cfg := standardWsConfig("ws" + strings.TrimPrefix(up.URL, "http"))
		cfg.Projects[0].Upstreams = slices.DeleteFunc(cfg.Projects[0].Upstreams, func(u *common.UpstreamConfig) bool { return u.Id != "ws-upstream" })
		require.Len(t, cfg.Projects[0].Upstreams, 1)
		cfg.Server.CostHeaders = util.BoolPtr(true)
		cfg.Server.ExecutionHeaders = mode
		addr, cleanup := setupTestERPCServer(t, cfg)
		t.Cleanup(cleanup)
		time.Sleep(2 * time.Second)
		conn, _, err := websocket.DefaultDialer.Dial(fmt.Sprintf("ws://%s/test_ws/evm/123", addr), http.Header{"X-ERPC-Cost-Frames": {"1"}})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return func(msg string) (textproto.MIMEHeader, string) {
			require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(msg)))
			h, body := readCostFrame(t, conn)
			return h, string(body)
		}, cfg.Projects[0].Upstreams[0].Id
	}
	const (
		balance = `{"jsonrpc":"2.0",%s"method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","latest"]}`
		call    = `{"jsonrpc":"2.0",%s"method":"eth_call","params":[{"to":"0x0000000000000000000000000000000000000001","data":"0x"},"latest"]}`
		chain   = `{"jsonrpc":"2.0",%s"method":"eth_chainId","params":[]}`
	)
	id := func(f string, n int) string { return fmt.Sprintf(f, fmt.Sprintf(`"id":%d,`, n)) }
	noID := func(f string) string { return fmt.Sprintf(f, "") }

	t.Run("On", func(t *testing.T) {
		send, upID := dial(t, nil)

		h, body := send(id(balance, 1))
		require.Contains(t, body, `"result"`)
		require.Equal(t, upID, h.Get("X-ERPC-Upstream"))
		require.Equal(t, "MISS", h.Get("X-ERPC-Cache"))
		require.Empty(t, h.Get("X-ERPC-Served-Local"))

		h, body = send(id(call, 2))
		require.Contains(t, body, "0x08c379a0")
		require.Equal(t, upID, h.Get("X-ERPC-Upstream"), "a revert names its upstream")

		for _, msg := range []string{id(chain, 3), `{"jsonrpc":"2.0","id":4,"method":"eth_subscribe","params":["newHeads"]}`} {
			h, body = send(msg)
			require.Contains(t, body, `"result"`)
			require.Equal(t, "true", h.Get("X-ERPC-Served-Local"), msg)
			require.Empty(t, h.Get("X-ERPC-Upstream"))
		}
	})
	t.Run("Batch", func(t *testing.T) {
		send, upID := dial(t, nil)
		h, _ := send("[" + id(chain, 1) + "," + id(balance, 2) + "," + id(call, 3) + "]")
		require.Equal(t, "l,0,0", h.Get("X-ERPC-Served"))
		require.Equal(t, upID, h.Get("X-ERPC-Served-Ids"))
		require.Empty(t, h.Get("X-ERPC-Upstream"))

		h, body := send("[" + noID(balance) + "," + id(chain, 5) + "]")
		require.Equal(t, 1, strings.Count(body, `"result"`), body)
		require.Equal(t, "2", h.Get("X-ERPC-Calls"), "both calls ran")
		require.Equal(t, "l", h.Get("X-ERPC-Served"), "one entry for the one reply")
		require.Empty(t, h.Get("X-ERPC-Served-Ids"))
	})
	t.Run("Off", func(t *testing.T) {
		off := common.ExecutionHeadersOff
		send, _ := dial(t, &off)
		for _, msg := range []string{id(balance, 1), id(chain, 2), "[" + id(balance, 3) + "]"} {
			h, _ := send(msg)
			require.Equal(t, "1", h.Get("X-ERPC-Calls"))
			for name := range h {
				for _, hidden := range append(singleSourceHeaders, batchSourceHeaders...) {
					require.NotEqual(t, http.CanonicalHeaderKey(hidden), name)
				}
			}
		}
	})
}

// A batch lists the positions of the replies served without a trusted answer.
// A frame carries the flag, and an unmetered message stays without a block.
func TestWithoutReferenceInBatchesAndFrames(t *testing.T) {
	flagged := func() *common.NormalizedResponse {
		r := servedBy(t, "up")
		r.Request().ExecState().ConsensusWithoutReference.Store(true)
		return r
	}
	wsc := &WsConnection{server: costTestServer(&common.ServerConfig{})}
	batch := func(items ...interface{}) string {
		w := httptest.NewRecorder()
		wsc.server.writeBatchExecHeaders(context.Background(), w, items)
		return w.Header().Get("X-ERPC-Served-Without-Reference")
	}
	require.Equal(t, "0,2", batch(flagged(), servedBy(t, "up"), flagged()))
	require.Empty(t, batch(servedBy(t, "up")))

	costs := []byte("X-Erpc-Calls: 1\r\n")
	require.Contains(t, string(wsc.withSource(context.Background(), costs, false, flagged())), "X-Erpc-Served-Without-Reference: true\r\n")
	require.Contains(t, string(wsc.withSource(context.Background(), costs, true, servedBy(t, "up"), flagged())), "X-Erpc-Served-Without-Reference: 1\r\n")
	require.Empty(t, wsc.withSource(context.Background(), nil, false, flagged()))
}
