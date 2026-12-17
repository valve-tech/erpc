package evm

import (
	"context"
	"testing"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// holderNetwork is a queryTestNetwork that can wait for a range holder. It
// records each wait so a test can see which upstream and block were asked.
type holderNetwork struct {
	queryTestNetwork
	holds   bool
	waitedU []string
	waitedB []int64
}

func (n *holderNetwork) EvmAwaitRangeHolder(_ context.Context, _ *common.NormalizedRequest, u common.Upstream, toBlock int64) bool {
	n.waitedU = append(n.waitedU, u.Id())
	n.waitedB = append(n.waitedB, toBlock)
	return n.holds
}

func newHolderNetwork(holds bool) *holderNetwork {
	enforce := &common.NetworkConfig{Evm: &common.EvmNetworkConfig{Integrity: &common.EvmIntegrityConfig{EnforceGetLogsBlockRange: util.BoolPtr(true)}}}
	return &holderNetwork{queryTestNetwork: queryTestNetwork{cfg: enforce, latest: 100}, holds: holds}
}

// A caught-up indexer asks fromBlock N+1 toBlock "latest" while the tracked
// head is N. The upstream holds N+1 by its own evidence, so the request goes
// out unchanged: never an invalid-request error, never [].
func TestGetLogsLatestAboveTrackedHead_UpstreamHoldsFromBlock_Forwards(t *testing.T) {
	n := newHolderNetwork(true)
	u := common.NewFakeUpstream("rpc1")
	handled, resp, err := upstreamPreForward_eth_getLogs(context.Background(), n, u,
		createTestRequest(map[string]interface{}{"fromBlock": "0xc8", "toBlock": "latest"}))
	require.NoError(t, err)
	assert.False(t, handled, "the request must go to the upstream unchanged")
	assert.Nil(t, resp)
	assert.Equal(t, []string{"rpc1"}, n.waitedU, "the wait must ask this upstream")
	assert.Equal(t, []int64{200}, n.waitedB, "the wait must be for fromBlock, not the tracked head")
}

// No node holds fromBlock within the bound: keep today's invalid-request error.
func TestGetLogsLatestAboveTrackedHead_NoHolder_KeepsInvalidRequest(t *testing.T) {
	n := newHolderNetwork(false)
	u := common.NewFakeUpstream("rpc1")
	handled, _, err := upstreamPreForward_eth_getLogs(context.Background(), n, u,
		createTestRequest(map[string]interface{}{"fromBlock": "0xc8", "toBlock": "latest"}))
	assert.True(t, handled)
	require.Error(t, err)
	assert.True(t, common.HasErrorCode(err, common.ErrCodeInvalidRequest))
	assert.Contains(t, err.Error(), "fromBlock (200) must be less than or equal to toBlock (100)")
}

// A numbered toBlock above the head is not a tag: no wait, error as today.
func TestGetLogsNumberedToBlockAboveHead_NoWait(t *testing.T) {
	n := newHolderNetwork(true)
	u := common.NewFakeUpstream("rpc1")
	handled, _, err := upstreamPreForward_eth_getLogs(context.Background(), n, u,
		createTestRequest(map[string]interface{}{"fromBlock": "0xc8", "toBlock": "0x64"}))
	assert.True(t, handled)
	require.Error(t, err)
	assert.True(t, common.HasErrorCode(err, common.ErrCodeInvalidRequest))
	assert.Empty(t, n.waitedB, "a numbered toBlock must not wait")
}
