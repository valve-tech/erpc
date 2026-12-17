package erpc

import (
	"context"
	"net/http"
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

// setupLatestRange starts a server with one upstream. With warmHead the test
// waits until the tracked head reads latestRangeHeadNumber before it returns.
func setupLatestRange(t *testing.T, opts latestRangeOptions) (func(string, map[string]string, map[string]string) (int, map[string]string, string), *latestRangeUpstream) {
	t.Helper()
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	gock.EnableNetworking()
	gock.NetworkingFilter(func(req *http.Request) bool {
		return strings.Split(req.URL.Host, ":")[0] == "localhost"
	})

	up := &latestRangeUpstream{}
	// Record every upstream request first; this filter never matches, so the answers below still do.
	// The test's own request to the server also passes through gock, so each filter checks the host.
	gock.New("http://rpc1.localhost").Post("").Persist().Filter(func(r *http.Request) bool {
		if r.URL.Host != "rpc1.localhost" {
			return false
		}
		up.record(util.SafeReadBody(r))
		return false
	}).Reply(500)
	if opts.warmHead {
		gock.New("http://rpc1.localhost").Post("").Persist().Filter(func(r *http.Request) bool {
			if r.URL.Host != "rpc1.localhost" {
				return false
			}
			body := util.SafeReadBody(r)
			return strings.Contains(body, "eth_getBlockByNumber") && (strings.Contains(body, "latest") || strings.Contains(body, `"`+latestRangeHead+`"`))
		}).Reply(200).JSON([]byte(hashedLatestBody(latestRangeHead)))
	}
	gock.New("http://rpc1.localhost").Post("").Persist().Filter(func(r *http.Request) bool {
		if r.URL.Host != "rpc1.localhost" {
			return false
		}
		body := util.SafeReadBody(r)
		return strings.Contains(body, "eth_getBlockByNumber") && (strings.Contains(body, "finalized") || strings.Contains(body, `"0x11117777"`))
	}).Reply(200).JSON([]byte(`{"result":{"number":"0x11117777","timestamp":"0x6702a8e0"}}`))
	gock.New("http://rpc1.localhost").Post("").Persist().Filter(func(r *http.Request) bool {
		if r.URL.Host != "rpc1.localhost" {
			return false
		}
		return strings.Contains(util.SafeReadBody(r), "eth_chainId")
	}).Reply(200).JSON([]byte(`{"result":"0x7b"}`))
	gock.New("http://rpc1.localhost").Post("").Persist().Filter(func(r *http.Request) bool {
		if r.URL.Host != "rpc1.localhost" {
			return false
		}
		return strings.Contains(util.SafeReadBody(r), "eth_syncing")
	}).Reply(200).JSON([]byte(`{"result":false}`))
	gock.New("http://rpc1.localhost").Post("").Persist().Filter(func(r *http.Request) bool {
		if r.URL.Host != "rpc1.localhost" {
			return false
		}
		return strings.Contains(util.SafeReadBody(r), "eth_getLogs")
	}).Reply(200).JSON([]byte(opts.logsResult))
	if opts.holdsNext {
		gock.New("http://rpc1.localhost").Post("").Persist().Filter(func(r *http.Request) bool {
			if r.URL.Host != "rpc1.localhost" {
				return false
			}
			body := util.SafeReadBody(r)
			return strings.Contains(body, "eth_getBlockByNumber") && strings.Contains(body, "0x11118889")
		}).Reply(200).JSON([]byte(`{"result":{"number":"0x11118889","hash":"0x` + strings.Repeat("ab", 32) + `","parentHash":"0x` + strings.Repeat("cd", 32) + `","timestamp":"0x6702a8f0"}}`))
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
			Upstreams: []*common.UpstreamConfig{{
				Id:       "rpc1",
				Type:     common.UpstreamTypeEvm,
				Endpoint: "http://rpc1.localhost",
				Evm:      &common.EvmUpstreamConfig{ChainId: 123},
			}},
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
			return servedHead(ntw, context.Background()).Latest == latestRangeHeadNumber
		}, 5*time.Second, 20*time.Millisecond, "the served head must read %s", latestRangeHead)
	}
	return send, up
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

// An upstream that answers [] for N+1 while its head is N must not make [] final:
// the client gets no empty answer for a block that exists.
func TestEthGetLogs_LatestAheadOfHead_EmptyAnswerIsNotFinal(t *testing.T) {
	send, up := setupLatestRange(t, latestRangeOptions{enforce: true, warmHead: true, logsResult: `{"jsonrpc":"2.0","id":1,"result":[]}`, holdsNext: true})

	_, _, body := send(`{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x11118889","toBlock":"latest"}]}`, nil, nil)
	require.NotEmpty(t, up.logsCalls(), "the upstream must be asked")
	assert.NotContains(t, body, `"result":[]`, "an empty answer for N+1 must not reach the client as final")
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
