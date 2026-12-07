package erpc

import (
	"context"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
)

// A multiplexed follower names the same source as its leader: eRPC's own
// answer stays local, and a merged answer keeps its supplier, not the
// upstream that was set last.
func TestMultiplexFollower_KeepsTheLeadersSource(t *testing.T) {
	ctx := context.Background()
	leaderReq := common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`))
	jrr, _ := common.NewJsonRpcResponse(1, "0x10", nil)
	local := common.NewNormalizedResponse().WithRequest(leaderReq).WithJsonRpcResponse(jrr).MarkLocal()

	mlx := NewMultiplexer("h")
	mlx.Close(ctx, local, nil)
	if !mlx.resp.IsLocal() {
		t.Fatalf("leader copy lost the local mark")
	}
	followerReq := common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]}`))
	out, err := common.CopyResponseForRequest(ctx, mlx.resp, followerReq)
	if err != nil {
		t.Fatal(err)
	}
	lw, fw := httptest.NewRecorder(), httptest.NewRecorder()
	writeResponseMetadataHeaders(ctx, local, lw)
	writeResponseMetadataHeaders(ctx, out, fw)
	t.Logf("leader Served-Local=%q follower Served-Local=%q", lw.Header().Get("X-ERPC-Served-Local"), fw.Header().Get("X-ERPC-Served-Local"))
	if !out.IsLocal() {
		t.Errorf("follower lost the local mark: leader says Served-Local, follower does not")
	}

	merged := common.NewNormalizedResponse().WithRequest(leaderReq).WithJsonRpcResponse(jrr)
	merged.SetUpstream(common.NewFakeUpstream("up-a"))
	merged.SetSupplier("") // a piece came from the cache

	mlx2 := NewMultiplexer("h2")
	mlx2.Close(ctx, merged, nil)
	out2, err := common.CopyResponseForRequest(ctx, mlx2.resp, followerReq)
	if err != nil {
		t.Fatal(err)
	}
	if common.SuppliedBy(out2) != common.SuppliedBy(merged) {
		t.Errorf("follower names %q, leader names %q", common.SuppliedBy(out2), common.SuppliedBy(merged))
	}
	merged3 := common.NewNormalizedResponse().WithRequest(leaderReq).WithJsonRpcResponse(jrr)
	merged3.SetSupplier("only-a")
	mlx3 := NewMultiplexer("h3")
	mlx3.Close(ctx, merged3, nil)
	out3, err := common.CopyResponseForRequest(ctx, mlx3.resp, followerReq)
	if err != nil {
		t.Fatal(err)
	}
	if got := common.SuppliedBy(out3); got != "only-a" {
		t.Errorf("follower supplier = %q, leader says only-a", got)
	}
}

// The network close path skips the clone only when no follower waits (#1620).
// With a follower registered it must still hand over the local mark and the
// supplier.
func TestMultiplexFollower_NetworkCloseKeepsTheLeadersSource(t *testing.T) {
	ctx := context.Background()
	n := &Network{inFlightRequests: &sync.Map{}}
	leaderReq := common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`))
	followerReq := common.NewNormalizedRequest([]byte(`{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]}`))

	follow := func(hash string, leader *common.NormalizedResponse) *common.NormalizedResponse {
		t.Helper()
		mlx := NewMultiplexer(hash)
		n.inFlightRequests.Store(hash, mlx)
		mlx.mu.Lock()
		mlx.followers++ // as handleMultiplexing registers a follower
		mlx.copyWg.Add(1)
		mlx.mu.Unlock()
		n.closeMultiplexer(ctx, mlx, leader, nil)
		out, err := n.waitForMultiplexResult(ctx, mlx, followerReq, time.Now())
		if err != nil || out == nil {
			t.Fatalf("follower got %v, %v", out, err)
		}
		n.cleanupMultiplexer(mlx)
		return out
	}

	jrr, _ := common.NewJsonRpcResponse(1, "0x10", nil)
	local := common.NewNormalizedResponse().WithRequest(leaderReq).WithJsonRpcResponse(jrr).MarkLocal()
	if out := follow("local", local); !out.IsLocal() {
		t.Errorf("follower lost the local mark")
	}

	jrr2, _ := common.NewJsonRpcResponse(1, "0x10", nil)
	merged := common.NewNormalizedResponse().WithRequest(leaderReq).WithJsonRpcResponse(jrr2)
	merged.SetUpstream(common.NewFakeUpstream("up-a"))
	merged.SetSupplier("only-b")
	if got := common.SuppliedBy(follow("supplier", merged)); got != "only-b" {
		t.Errorf("follower supplier = %q, leader says only-b", got)
	}
}
