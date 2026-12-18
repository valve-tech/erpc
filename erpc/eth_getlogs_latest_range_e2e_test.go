package erpc

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/h2non/gock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// latestRangeHead is the tracked head the warm poller mocks report.
const latestRangeHead = "0x11118888"

// latestRangeHeadNumber is latestRangeHead as a block number.
const latestRangeHeadNumber int64 = 0x11118888

// latestRangeUpstream fakes one upstream for eth_getLogs and records every
// request body it receives, so a test can assert the params it was sent.
type latestRangeUpstream struct {
	mu   sync.Mutex
	seen []string
}

func (u *latestRangeUpstream) record(body string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.seen = append(u.seen, body)
}

// logsCalls returns the eth_getLogs bodies received, in order.
func (u *latestRangeUpstream) logsCalls() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	var out []string
	for _, b := range u.seen {
		if strings.Contains(b, "eth_getLogs") {
			out = append(out, b)
		}
	}
	return out
}

// latestRangeOptions selects the fixture's network and upstream behaviour.
type latestRangeOptions struct {
	enforce    bool   // turns on the get-logs block range check
	warmHead   bool   // the poller reports latestRangeHead; false leaves the head cold (0)
	logsResult string // the upstream's eth_getLogs answer
	holdsNext  bool   // the by-number probe for N+1 answers a block
}

// latestRangeEndpoint is one fake upstream: its id, and its eth_getLogs HTTP status and body.
type latestRangeEndpoint struct {
	id         string
	latest     string // the number its "latest" block reports; empty reports latestRangeHead
	logsStatus int
	logsResult string
}

// setupLatestRange starts a server with one upstream, "rpc1". With warmHead the
// test waits until the tracked head reads latestRangeHeadNumber before it returns.
func setupLatestRange(t *testing.T, opts latestRangeOptions) (func(string, map[string]string, map[string]string) (int, map[string]string, string), *latestRangeUpstream) {
	t.Helper()
	send, ups := setupLatestRangeEndpoints(t, opts, []latestRangeEndpoint{{id: "rpc1", logsStatus: http.StatusOK, logsResult: opts.logsResult}})
	return send, ups["rpc1"]
}

// setupLatestRangeEndpoints starts a server with the given upstreams, in config
// order. It returns each upstream's recorder by id. opts supplies the head and
// the by-number probe, which every upstream shares.
func setupLatestRangeEndpoints(t *testing.T, opts latestRangeOptions, endpoints []latestRangeEndpoint) (func(string, map[string]string, map[string]string) (int, map[string]string, string), map[string]*latestRangeUpstream) {
	t.Helper()
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	gock.EnableNetworking()
	gock.NetworkingFilter(func(req *http.Request) bool {
		return strings.Split(req.URL.Host, ":")[0] == "localhost"
	})

	ups := map[string]*latestRangeUpstream{}
	var upstreams []*common.UpstreamConfig
	for _, ep := range endpoints {
		ups[ep.id] = registerLatestRangeUpstream(ep, opts)
		upstreams = append(upstreams, &common.UpstreamConfig{
			Id:       ep.id,
			Type:     common.UpstreamTypeEvm,
			Endpoint: "http://" + ep.id + ".localhost",
			Evm:      &common.EvmUpstreamConfig{ChainId: 123},
		})
	}

	cfg := &common.Config{
		Server: &common.ServerConfig{MaxTimeout: common.Duration(10 * time.Second).Ptr()},
		Projects: []*common.ProjectConfig{{
			Id: "test_project",
			Networks: []*common.NetworkConfig{{
				Architecture: common.ArchitectureEvm,
				Evm: &common.EvmNetworkConfig{
					ChainId:   123,
					Integrity: &common.EvmIntegrityConfig{EnforceGetLogsBlockRange: util.BoolPtr(opts.enforce)},
				},
			}},
			Upstreams: upstreams,
		}},
		RateLimiters: &common.RateLimiterConfig{},
	}
	send, _, _, shutdown, erpcInstance := createServerTestFixtures(cfg, t)
	t.Cleanup(shutdown)
	prj, err := erpcInstance.GetProject("test_project")
	require.NoError(t, err)
	ntw, err := prj.GetNetwork(context.Background(), util.EvmNetworkId(123))
	require.NoError(t, err)
	if opts.warmHead {
		// The view forms from hashed polls, as the interpolation tests warm it.
		require.Eventually(t, func() bool {
			return servedHead(ntw, context.Background()).Latest >= latestRangeHeadNumber
		}, 5*time.Second, 20*time.Millisecond, "the served head must read %s", latestRangeHead)
		// Each upstream's own head must be warm too: an upstream with a cold head is not asked for N+1.
		for _, ep := range endpoints {
			want, err := strconv.ParseInt(ep.latestOr(latestRangeHead), 0, 64)
			require.NoError(t, err)
			for _, u := range ntw.upstreamsRegistry.GetNetworkUpstreams(context.Background(), ntw.networkId) {
				if u.Id() != ep.id {
					continue
				}
				require.Eventually(t, func() bool {
					return u.EvmStatePoller().LatestBlock() == want
				}, 5*time.Second, 20*time.Millisecond, "upstream %s must report %d", u.Id(), want)
			}
		}
	}
	return send, ups
}

// mockLatestRangeRequest answers, persistently, each request to the upstream's
// host whose body matches. The host check keeps the test's own request to the
// server (which also passes through gock) out of the mock.
func mockLatestRangeRequest(host string, match func(body string) bool, status int, reply string) {
	gock.New("http://" + host).Post("").Persist().Filter(func(r *http.Request) bool {
		return r.URL.Host == host && match(util.SafeReadBody(r))
	}).Reply(status).JSON([]byte(reply))
}

// registerLatestRangeUpstream fakes one upstream's RPC methods and returns its recorder.
func registerLatestRangeUpstream(ep latestRangeEndpoint, opts latestRangeOptions) *latestRangeUpstream {
	host := ep.id + ".localhost"
	up := &latestRangeUpstream{}
	// Recording never matches (the filter returns false), so the mocks below still answer.
	gock.New("http://" + host).Post("").Persist().Filter(func(r *http.Request) bool {
		if r.URL.Host == host {
			up.record(util.SafeReadBody(r))
		}
		return false
	}).Reply(500)
	if opts.warmHead {
		mockLatestRangeRequest(host, func(body string) bool {
			return strings.Contains(body, "eth_getBlockByNumber") && (strings.Contains(body, "latest") || strings.Contains(body, `"`+latestRangeHead+`"`))
		}, http.StatusOK, hashedLatestBody(ep.latestOr(latestRangeHead)))
	}
	mockLatestRangeRequest(host, func(body string) bool {
		return strings.Contains(body, "eth_getBlockByNumber") && (strings.Contains(body, "finalized") || strings.Contains(body, `"0x11117777"`))
	}, http.StatusOK, `{"result":{"number":"0x11117777","timestamp":"0x6702a8e0"}}`)
	mockLatestRangeRequest(host, func(body string) bool { return strings.Contains(body, "eth_chainId") }, http.StatusOK, `{"result":"0x7b"}`)
	mockLatestRangeRequest(host, func(body string) bool { return strings.Contains(body, "eth_syncing") }, http.StatusOK, `{"result":false}`)
	mockLatestRangeRequest(host, func(body string) bool { return strings.Contains(body, "eth_getLogs") }, ep.logsStatus, ep.logsResult)
	if opts.holdsNext {
		mockLatestRangeRequest(host, func(body string) bool {
			return strings.Contains(body, "eth_getBlockByNumber") && strings.Contains(body, "0x11118889")
		}, http.StatusOK, `{"result":{"number":"0x11118889","hash":"0x`+strings.Repeat("ab", 32)+`","parentHash":"0x`+strings.Repeat("cd", 32)+`","timestamp":"0x6702a8f0"}}`)
	}
	return up
}

// The caught-up indexer: one block past the warm tracked head, toBlock "latest".
// The range is served as the numbered N+1..N+1, and the logs of N+1 reach the client.
func TestEthGetLogs_LatestOneBlockAheadOfHead_ServedAsNumberedRange(t *testing.T) {
	logs := `{"jsonrpc":"2.0","id":1,"result":[{"blockNumber":"0x11118889","logIndex":"0x0"}]}`
	send, up := setupLatestRange(t, latestRangeOptions{enforce: true, warmHead: true, logsResult: logs, holdsNext: true})

	status, _, body := send(`{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x11118889","toBlock":"latest"}]}`, nil, nil)
	require.Equal(t, http.StatusOK, status, "body: %s", body)
	assert.NotContains(t, body, "-32602")
	assert.Contains(t, body, "0x11118889", "the client must get the logs of N+1")

	calls := up.logsCalls()
	require.NotEmpty(t, calls, "the upstream must be asked")
	assert.Contains(t, calls[0], `"toBlock":"0x11118889"`, "the upstream must receive the numbered range N+1..N+1")
}

// A start far past the warm tracked head is refused at once: no upstream
// eth_getLogs call, no wait.
func TestEthGetLogs_LatestFarAheadOfHead_RefusedWithoutUpstreamCall(t *testing.T) {
	for _, from := range []string{"0x11118C70", "0x3b9aca00"} {
		send, up := setupLatestRange(t, latestRangeOptions{enforce: true, warmHead: true, logsResult: `{"jsonrpc":"2.0","id":1,"result":[]}`, holdsNext: true})
		start := time.Now()
		status, _, body := send(`{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"`+from+`","toBlock":"latest"}]}`, nil, nil)
		elapsed := time.Since(start)
		assert.Contains(t, body, "-32602", "%s body: %s (status %d)", from, body, status)
		assert.Empty(t, up.logsCalls(), from+": the upstream must not receive eth_getLogs")
		assert.Less(t, elapsed, 500*time.Millisecond, from+": must return without waiting")
	}
}

// With a cold head (no poller data) the far-lead request keeps today's behaviour
// (pinned to eaba18bc): it is forwarded, the upstream's empty answer is served,
// and it returns without a per-request wait. A served [] for a block above an
// unknown head is an open question for the owner, not changed here.
func TestEthGetLogs_LatestFarAheadOfColdHead_TodaysBehaviourPinned(t *testing.T) {
	send, up := setupLatestRange(t, latestRangeOptions{enforce: true, warmHead: false, logsResult: `{"jsonrpc":"2.0","id":1,"result":[]}`})
	start := time.Now()
	_, _, body := send(`{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x11118C70","toBlock":"latest"}]}`, nil, nil)
	elapsed := time.Since(start)
	assert.NotEmpty(t, up.logsCalls(), "a cold head forwards the request today")
	assert.Contains(t, body, `"result":[]`, "a cold head serves the upstream's empty answer today")
	assert.Less(t, elapsed, 3*time.Second, "a cold head must not wait a full bound per request")
}

// emptyGetLogsAnswer is an eth_getLogs answer with no logs.
const emptyGetLogsAnswer = `{"jsonrpc":"2.0","id":1,"result":[]}`

// latestRangeLogsCalls counts the eth_getLogs bodies received by all upstreams.
func latestRangeLogsCalls(ups map[string]*latestRangeUpstream) int {
	total := 0
	for _, up := range ups {
		total += len(up.logsCalls())
	}
	return total
}

// A numbered range one or two blocks past the tracked head is a range at the tip,
// as 0.3.0.26 treats it. rpc1 reports N+1 and answers []; rpc2 reports N, so the
// tracked head stays at N. The empty answer from rpc1 is final, and no upstream is
// asked twice: no retryable -32014 and no fan-out.
func TestEthGetLogs_NumberedAboveHead_EmptyFromUpstreamAtToBlockIsFinal(t *testing.T) {
	for _, toBlock := range []string{"0x11118889", "0x1111888a"} {
		t.Run(toBlock, func(t *testing.T) {
			endpoints := []latestRangeEndpoint{
				{id: "rpc1", latest: toBlock, logsStatus: http.StatusOK, logsResult: emptyGetLogsAnswer},
				{id: "rpc2", logsStatus: http.StatusOK, logsResult: emptyGetLogsAnswer},
			}
			send, ups := setupLatestRangeEndpoints(t, latestRangeOptions{enforce: true, warmHead: true, holdsNext: true}, endpoints)

			status, _, body := send(`{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x11118889","toBlock":"`+toBlock+`"}]}`, nil, nil)
			require.Equal(t, http.StatusOK, status, "body: %s", body)
			assert.Contains(t, body, `"result":[]`, "the empty answer at the tip is final: %s", body)
			assert.NotContains(t, body, "-32014", "an empty answer above the tracked head must not become -32014: %s", body)
			assert.Equal(t, 1, latestRangeLogsCalls(ups), "exactly one upstream call, no fan-out")
		})
	}
}

// toBlock "latest" with a fromBlock one block past the tracked head resolves to
// that block, so the request is the numbered range N+1..N+1 and gets the same
// answer. rpc2 keeps the tracked head at N; rpc1 reports N+1 and answers [].
func TestEthGetLogs_LatestResolvedAboveHead_EmptyFromUpstreamAtToBlockIsFinal(t *testing.T) {
	endpoints := []latestRangeEndpoint{
		{id: "rpc1", latest: "0x11118889", logsStatus: http.StatusOK, logsResult: emptyGetLogsAnswer},
		{id: "rpc2", logsStatus: http.StatusOK, logsResult: emptyGetLogsAnswer},
	}
	send, ups := setupLatestRangeEndpoints(t, latestRangeOptions{enforce: true, warmHead: true, holdsNext: true}, endpoints)

	status, _, body := send(`{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x11118889","toBlock":"latest"}]}`, nil, nil)
	require.Equal(t, http.StatusOK, status, "body: %s", body)
	assert.Contains(t, body, `"result":[]`, "the empty answer at the tip is final: %s", body)
	assert.NotContains(t, body, "-32014", "body: %s", body)
	assert.Equal(t, 1, latestRangeLogsCalls(ups), "exactly one upstream call, no fan-out")
	calls := ups["rpc1"].logsCalls()
	require.NotEmpty(t, calls, "rpc1 must be asked")
	assert.Contains(t, calls[0], `"toBlock":"0x11118889"`, "the upstream must receive the numbered range N+1..N+1")
}

// Forms the change must not touch: each reaches the upstream as the client sent it.
func TestEthGetLogs_OtherForms_Unchanged(t *testing.T) {
	cases := map[string]struct{ params, wantSent string }{
		"numbered":  {`{"fromBlock":"0x100","toBlock":"0x104"}`, `"toBlock":"0x104"`},
		"safe":      {`{"fromBlock":"safe","toBlock":"0x104"}`, `"fromBlock":"safe"`},
		"blockHash": {`{"blockHash":"0x` + strings.Repeat("ef", 32) + `"}`, `"blockHash":"0x` + strings.Repeat("ef", 32) + `"`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			send, up := setupLatestRange(t, latestRangeOptions{enforce: true, warmHead: true, logsResult: `{"jsonrpc":"2.0","id":1,"result":[]}`})
			_, _, _ = send(`{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[`+tc.params+`]}`, nil, nil)
			calls := up.logsCalls()
			require.NotEmpty(t, calls)
			assert.Contains(t, calls[0], tc.wantSent)
		})
	}
}

// A log of N+1, the answer an upstream that holds the block gives.
const latestRangeLogsOfNextBlock = `{"jsonrpc":"2.0","id":1,"result":[{"blockNumber":"0x11118889","logIndex":"0x0","transactionHash":"0x` + "ee" + `"}]}`

// Upstream A answers [] for N+1 and upstream B fails. The client never gets a nil
// response: it gets an answer or an error, as a numbered range at the tip does on 0.3.0.26.
func TestEthGetLogs_NumberedAboveHeadWithFailedUpstream_NeverNilResponse(t *testing.T) {
	endpoints := []latestRangeEndpoint{
		{id: "rpc1", latest: "0x11118889", logsStatus: http.StatusOK, logsResult: emptyGetLogsAnswer},
		{id: "rpc2", logsStatus: http.StatusInternalServerError, logsResult: `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"upstream failed"}}`},
	}
	send, _ := setupLatestRangeEndpoints(t, latestRangeOptions{enforce: true, warmHead: true, holdsNext: true}, endpoints)
	_, _, body := send(`{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x11118889","toBlock":"0x11118889"}]}`, nil, nil)
	assert.NotContains(t, body, "unexpected nil response", "a nil response must never reach the client: %s", body)
	assert.NotContains(t, body, "-32014", "no -32014 for a numbered range at the tip: %s", body)
}

// latestOr returns the endpoint's reported latest block, or fallback when unset.
func (ep latestRangeEndpoint) latestOr(fallback string) string {
	if ep.latest == "" {
		return fallback
	}
	return ep.latest
}

// Upstream A answers [] for N+1 while its own head is N; upstream B holds the block
// (its latest is N+1 and it has the logs). A's empty answer is not final, because A's
// head does not reach N+1, so the client gets B's logs whichever upstream is tried
// first. This is 0.3.0.26's answer for a numbered range at the tip. Residual, pinned
// here: an upstream whose head evidence comes from a different backend than its
// answer can make [] final for a block it does not hold.
func TestEthGetLogs_TwoUpstreams_NumberedAboveHead_LogsFromHolderInEitherOrder(t *testing.T) {
	empty := latestRangeEndpoint{id: "rpc1", logsStatus: http.StatusOK, logsResult: emptyGetLogsAnswer}
	holder := latestRangeEndpoint{id: "rpc2", latest: "0x11118889", logsStatus: http.StatusOK, logsResult: latestRangeLogsOfNextBlock}
	orders := map[string][]latestRangeEndpoint{
		"empty upstream first": {empty, holder},
		"logs upstream first":  {holder, empty},
	}
	for name, order := range orders {
		t.Run(name, func(t *testing.T) {
			send, _ := setupLatestRangeEndpoints(t, latestRangeOptions{enforce: true, warmHead: true, holdsNext: true}, order)
			status, _, body := send(`{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x11118889","toBlock":"0x11118889"}]}`, nil, nil)
			require.Equal(t, http.StatusOK, status, "body: %s", body)
			assert.Contains(t, body, `"transactionHash":"0xee"`, "the client must get the logs of N+1 from the holder: %s", body)
			assert.NotContains(t, body, "-32014", "body: %s", body)
		})
	}
}

// A node already at N+1 answers at once: the request is routed to it, and the
// client does not wait out a freshness window for the other, cold node first.
func TestEthGetLogs_NodeAtNextBlockIsServedWithoutWait(t *testing.T) {
	cold := latestRangeEndpoint{id: "rpc1", logsStatus: http.StatusOK, logsResult: `{"jsonrpc":"2.0","id":1,"result":[]}`}
	holder := latestRangeEndpoint{id: "rpc2", latest: "0x11118889", logsStatus: http.StatusOK, logsResult: latestRangeLogsOfNextBlock}
	send, _ := setupLatestRangeEndpoints(t, latestRangeOptions{enforce: true, warmHead: true, holdsNext: true}, []latestRangeEndpoint{cold, holder})
	start := time.Now()
	status, _, body := send(`{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x11118889","toBlock":"latest"}]}`, nil, nil)
	elapsed := time.Since(start)
	require.Equal(t, http.StatusOK, status, "body: %s", body)
	assert.Contains(t, body, `"transactionHash":"0xee"`, "the holder's logs must be served: %s", body)
	assert.Less(t, elapsed, time.Second, "a node already at N+1 must answer without the freshness wait")
}
