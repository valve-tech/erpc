package erpc

import (
	"context"
	"net/http/httptest"
	"testing"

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
