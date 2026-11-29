package erpc

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/internal/policy"
	"github.com/erpc/erpc/util"
	"github.com/h2non/gock"
	"github.com/stretchr/testify/require"
)

// A revert is the upstream's answer, so a reply names that upstream, as it
// does for a success. A single reply names it for any other error it sent
// too; a batch item with any other error gets "-".
func TestReplyNamesTheUpstreamOfARevert(t *testing.T) {
	const call = `{"to":"0x0000000000000000000000000000000000000001","data":"0x"}`
	const ok, revert = `"result":"0x01"`, `"error":{"code":3,"message":"execution reverted","data":"0x08c379a0"}`
	const invalid = `"error":{"code":-32602,"message":"invalid params"}`
	const internal = `"error":{"code":-32603,"message":"internal error"}`
	for _, tc := range []struct {
		name, method, params string
		first, second        string // the answers of provider-1 and provider-2
		want, body           string // want "" is any upstream
		served               string // the batch entry
	}{
		{"CallSuccess", "eth_call", call + `,"0x700"`, ok, ok, "provider-1", `"result":"0x01"`, "0"},
		{"CallRevert", "eth_call", call + `,"0x700"`, revert, revert, "provider-1", `"data":"0x08c379a0"`, "0"},
		{"EstimateGasRevert", "eth_estimateGas", call, revert, revert, "provider-1", `"data":"0x08c379a0"`, "0"},
		// The failed upstream must not be named for the other one's revert.
		{"RevertAfterAnotherUpstreamFailed", "eth_call", call + `,"0x700"`, internal, revert, "provider-2", `"data":"0x08c379a0"`, "0"},
		{"OtherErrorStaysUnnamedInABatch", "eth_call", call + `,"0x700"`, invalid, invalid, "", `invalid params`, "-"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			util.ResetGock()
			defer util.ResetGock()
			util.SetupMocksForEvmStatePoller()
			cfg := &common.Config{
				Server: &common.ServerConfig{MaxTimeout: common.Duration(5 * time.Second).Ptr()},
				Projects: []*common.ProjectConfig{{
					Id: "test_project",
					Networks: []*common.NetworkConfig{{
						Architecture: common.ArchitectureEvm, Evm: &common.EvmNetworkConfig{ChainId: 123},
						Failsafe: []*common.FailsafeConfig{{MatchMethod: "*", Retry: &common.RetryPolicyConfig{MaxAttempts: 2}}},
					}},
				}},
				RateLimiters: &common.RateLimiterConfig{},
			}
			for i, answer := range []string{tc.first, tc.second} {
				host := fmt.Sprintf("http://rpc%d.localhost", i+1)
				gock.New(host).Post("").Persist().
					Filter(func(r *http.Request) bool { return strings.Contains(util.SafeReadBody(r), tc.method) }).
					Reply(200).JSON([]byte(`{"jsonrpc":"2.0","id":1,` + answer + `}`))
				cfg.Projects[0].Upstreams = append(cfg.Projects[0].Upstreams, &common.UpstreamConfig{
					Id: fmt.Sprintf("provider-%d", i+1), Type: common.UpstreamTypeEvm, Endpoint: host,
					Evm:     &common.EvmUpstreamConfig{ChainId: 123},
					JsonRpc: &common.JsonRpcUpstreamConfig{SupportsBatch: util.BoolPtr(false)},
				})
			}
			send, _, _, shutdown, erpcInstance := createServerTestFixtures(cfg, t)
			defer shutdown()
			prj, err := erpcInstance.GetProject("test_project")
			require.NoError(t, err)
			policy.OverrideAllForTest(prj.policyEngine, "provider-1", "provider-2")

			one := `{"jsonrpc":"2.0","id":1,"method":"` + tc.method + `","params":[` + tc.params + `]}`
			status, headers, body := send(one, nil, nil)
			require.Equal(t, http.StatusOK, status)
			require.Contains(t, body, tc.body)
			if tc.want == "" { // both sent the same error, so either may be named
				require.NotEmpty(t, headers["X-Erpc-Upstream"], body)
			} else {
				require.Equal(t, tc.want, headers["X-Erpc-Upstream"], body)
			}

			_, headers, body = send("["+one+"]", nil, nil)
			require.Contains(t, body, tc.body)
			require.Equal(t, tc.served, headers["X-Erpc-Served"], body)
			if tc.served == "0" {
				require.Equal(t, tc.want, headers["X-Erpc-Served-Ids"])
			} else {
				require.Empty(t, headers["X-Erpc-Served-Ids"])
			}
		})
	}
}

// Several upstreams can fail in one request. Only the one that sent the
// revert in the reply is named, in either order of the causes.
func TestWithAnsweringUpstream(t *testing.T) {
	from := func(id string, cause error) error {
		return common.NewErrUpstreamRequest(cause, common.NewFakeUpstream(id), "evm:1", "eth_call", 0, 1, 0, 0)
	}
	revert := common.NewErrEndpointExecutionException(errors.New("execution reverted"))
	failed, reverted := from("failed", errors.New("boom")), from("reverted", revert)
	for name, causes := range map[string][]error{
		"RevertFirst": {reverted, failed},
		"RevertLast":  {failed, reverted},
	} {
		t.Run(name, func(t *testing.T) {
			root := common.NewErrUpstreamsExhaustedWithCause(errors.Join(causes...))
			res := buildErrorResponseBody(nil, root, root, nil)
			rm := lookupResponseMetadata(res)
			require.NotNil(t, rm)
			require.Equal(t, "reverted", rm.UpstreamId())
			require.True(t, isRevertReply(res))
		})
	}
	require.Same(t, revert, withAnsweringUpstream(revert, revert), "no upstream error holds it")
	require.Same(t, failed, withAnsweringUpstream(failed, failed), "not a revert")
}
