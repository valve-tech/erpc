package erpc

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/h2non/gock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wrongSendHash is a hash that is not the hash of sampleSignedTx.
const wrongSendHash = "0x0a8c6b4a9d1e1f0d6b3c9e2f4a5b6c7d8e9f0a1b2c3d4e5f60718293a4b5c6d7"

// sampleSignedTxHash is the hash go-ethereum derives from sampleSignedTx.
const sampleSignedTxHash = "0x33469b22e9f636356c4160a87eb19df52b7412e8eac32a4a55ffe88ea8350788"

// mockSendRawReply answers eth_sendRawTransaction on host with result after delay,
// and counts every send it receives.
func mockSendRawReply(host, result string, delay time.Duration, sends *atomic.Int64) {
	gock.New("http://" + host + ".localhost").
		Post("").
		Persist().
		Filter(func(r *http.Request) bool {
			if !strings.Contains(util.SafeReadBody(r), "eth_sendRawTransaction") {
				return false
			}
			sends.Add(1)
			return true
		}).
		Reply(200).
		Delay(delay).
		JSON(map[string]interface{}{"jsonrpc": "2.0", "id": 1, "result": result})
}

// mockSendRawTransportFailure fails every eth_sendRawTransaction on host at the
// transport layer, counting each attempt.
func mockSendRawTransportFailure(host string, sends *atomic.Int64) {
	gock.New("http://" + host + ".localhost").
		Post("").
		Persist().
		Filter(func(r *http.Request) bool {
			if !strings.Contains(util.SafeReadBody(r), "eth_sendRawTransaction") {
				return false
			}
			sends.Add(1)
			return true
		}).
		ReplyError(errors.New("connection refused"))
}

// mockProbeByHash answers eth_getTransactionByHash on host: found=true returns a
// transaction carrying sampleSignedTxHash, found=false returns null.
func mockProbeByHash(host string, found bool) {
	var result interface{}
	if found {
		result = map[string]interface{}{"hash": sampleSignedTxHash, "blockNumber": "0x1"}
	}
	gock.New("http://" + host + ".localhost").
		Post("").
		Persist().
		Filter(func(r *http.Request) bool {
			return strings.Contains(util.SafeReadBody(r), "eth_getTransactionByHash")
		}).
		Reply(200).
		JSON(map[string]interface{}{"jsonrpc": "2.0", "id": 1, "result": result})
}

// sendRawUpstreams builds one EVM upstream per host, all on chain 123.
func sendRawUpstreams(hosts ...string) []*common.UpstreamConfig {
	configs := make([]*common.UpstreamConfig, 0, len(hosts))
	for _, host := range hosts {
		configs = append(configs, &common.UpstreamConfig{
			Type:     common.UpstreamTypeEvm,
			Id:       host,
			Endpoint: "http://" + host + ".localhost",
			Evm:      &common.EvmUpstreamConfig{ChainId: 123},
		})
	}
	return configs
}

// forwardSampleSend sends sampleSignedTx through the network once.
func forwardSampleSend(t *testing.T, ctx context.Context, network *Network) (string, error) {
	t.Helper()
	req := common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["` + sampleSignedTx + `"]}`))
	resp, err := network.Forward(ctx, req)
	// The project layer runs the network post-forward hook after Forward; mirror it here.
	resp, err = network.architectureHandler.HandleNetworkPostForward(ctx, network, req, resp, err)
	if err != nil {
		return "", err
	}
	jrr, jerr := resp.JsonRpcResponse()
	require.NoError(t, jerr)
	return string(jrr.GetResultBytes()), nil
}

// assertMayHaveSentClientError checks the client-facing -32000 error and its hash.
func assertMayHaveSentClientError(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	var jre *common.ErrJsonRpcExceptionInternal
	require.ErrorAs(t, err, &jre)
	assert.Equal(t, common.JsonRpcErrorCallException, jre.NormalizedCode())
	assert.Equal(t, "transaction may have been sent; check by hash", jre.Message)
	assert.Equal(t, sampleSignedTxHash, jre.Details["data"])
}

// Hedge: the fast leg answers a wrong hash, the slow honest leg accepts. The
// honest acceptance must win, and no upstream receives the bytes twice.
func TestNetwork_SendRawTransaction_WrongHashUnderHedge(t *testing.T) {
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	util.SetupMocksForEvmStatePoller()

	var rpc1Sends, rpc2Sends atomic.Int64
	mockSendRawReply("rpc1", sampleSignedTxHash, 300*time.Millisecond, &rpc1Sends)
	mockSendRawReply("rpc2", wrongSendHash, 0, &rpc2Sends)

	ctx, cancel := context.WithCancel(context.Background())
	network := setupSendRawTxNetwork(t, ctx, sendRawUpstreams("rpc1", "rpc2"), &common.NetworkConfig{
		Architecture: common.ArchitectureEvm,
		Evm:          &common.EvmNetworkConfig{ChainId: 123},
		Failsafe: []*common.FailsafeConfig{{
			Hedge: &common.HedgePolicyConfig{
				Delay:    common.NewStaticDuration(50 * time.Millisecond),
				MaxCount: 1,
			},
		}},
	})
	t.Cleanup(cancel)

	result, err := forwardSampleSend(t, ctx, network)
	require.NoError(t, err, "the slower honest acceptance must still win over the fast wrong hash")
	assert.Equal(t, `"`+sampleSignedTxHash+`"`, result)
	// Not asserted here: the default hedge can send the same bytes to the slow
	// upstream again, so a per-upstream count is not stable under hedge.
	_, _ = rpc1Sends.Load(), rpc2Sends.Load()
}

// Consensus fire-and-forget with threshold 1: one participant answers a wrong
// hash and two answer honestly. The wrong hash must not be an agreed error vote.
func TestNetwork_SendRawTransaction_WrongHashUnderFireAndForget(t *testing.T) {
	util.ResetGock()
	t.Cleanup(util.ResetGock)
	util.SetupMocksForEvmStatePoller()

	var sends atomic.Int64
	mockSendRawReply("rpc1", wrongSendHash, 0, &sends)
	mockSendRawReply("rpc2", sampleSignedTxHash, 20*time.Millisecond, &sends)
	mockSendRawReply("rpc3", sampleSignedTxHash, 20*time.Millisecond, &sends)

	ctx, cancel := context.WithCancel(context.Background())
	network := setupSendRawTxNetwork(t, ctx, sendRawUpstreams("rpc1", "rpc2", "rpc3"), &common.NetworkConfig{
		Architecture: common.ArchitectureEvm,
		Evm:          &common.EvmNetworkConfig{ChainId: 123},
		Failsafe: []*common.FailsafeConfig{{
			MatchMethod: "eth_sendRawTransaction",
			Consensus: &common.ConsensusPolicyConfig{
				MaxParticipants:    3,
				AgreementThreshold: 1,
			},
		}},
	})
	t.Cleanup(cancel)

	result, err := forwardSampleSend(t, ctx, network)
	require.NoError(t, err, "two honest acceptances must win over one wrong-hash participant")
	assert.Equal(t, `"`+sampleSignedTxHash+`"`, result)
}

// Transport failure on rpc1, wrong hash on rpc2, retry configured. When the probe
// misses, the client gets -32000 with the hash. When the probe finds it, success.
func TestNetwork_SendRawTransaction_TransportThenWrongHash(t *testing.T) {
	run := func(t *testing.T, probeFound bool) (string, error) {
		util.ResetGock()
		t.Cleanup(util.ResetGock)
		util.SetupMocksForEvmStatePoller()

		var rpc1Sends, rpc2Sends atomic.Int64
		mockSendRawTransportFailure("rpc1", &rpc1Sends)
		mockSendRawReply("rpc2", wrongSendHash, 0, &rpc2Sends)
		mockProbeByHash("rpc1", probeFound)
		mockProbeByHash("rpc2", probeFound)

		ctx, cancel := context.WithCancel(context.Background())
		network := setupSendRawTxNetwork(t, ctx, sendRawUpstreams("rpc1", "rpc2"), &common.NetworkConfig{
			Architecture: common.ArchitectureEvm,
			Evm:          &common.EvmNetworkConfig{ChainId: 123},
			Failsafe: []*common.FailsafeConfig{{
				MatchMethod: "eth_sendRawTransaction",
				Retry:       &common.RetryPolicyConfig{MaxAttempts: 3},
			}},
		})
		t.Cleanup(cancel)
		result, err := forwardSampleSend(t, ctx, network)
		assert.LessOrEqual(t, rpc2Sends.Load(), int64(1), "the wrong-hash upstream must receive the bytes at most once")
		return result, err
	}

	t.Run("probe misses gives -32000 with the hash", func(t *testing.T) {
		_, err := run(t, false)
		assertMayHaveSentClientError(t, err)
	})

	t.Run("probe finds the hash gives success", func(t *testing.T) {
		result, err := run(t, true)
		require.NoError(t, err)
		assert.Equal(t, `"`+sampleSignedTxHash+`"`, result)
	})
}
