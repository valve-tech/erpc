package evm

import (
	"context"
	"testing"

	"github.com/erpc/erpc/common"
	"github.com/stretchr/testify/require"
)

// A merged answer has a supplier only when one upstream supplied every piece.
// A cached piece and one eRPC made have none, even when they name an
// upstream. A piece that was split counts by its own supplier.
func TestPiecesSupplied(t *testing.T) {
	from := func(id string) *common.NormalizedResponse {
		return common.NewNormalizedResponse().SetUpstream(common.NewFakeUpstream(id))
	}
	split := func(supplier string) *common.NormalizedResponse {
		r := from("a")
		r.SetSupplier(supplier)
		return r
	}
	for name, tc := range map[string]struct {
		pieces []*common.NormalizedResponse
		want   string
	}{
		"OneUpstream":  {[]*common.NormalizedResponse{from("a"), from("a")}, "a"},
		"TwoUpstreams": {[]*common.NormalizedResponse{from("a"), from("b")}, ""},
		"Cached":       {[]*common.NormalizedResponse{from("a"), from("a").SetFromCache(true)}, ""},
		"Local":        {[]*common.NormalizedResponse{from("a"), from("a").MarkLocal()}, ""},
		"Unknown":      {[]*common.NormalizedResponse{from("a"), common.NewNormalizedResponse()}, ""},
		"SplitBySame":  {[]*common.NormalizedResponse{from("b"), split("b")}, "b"},
		"SplitByMany":  {[]*common.NormalizedResponse{from("a"), split("")}, ""},
		"NoPieces":     {nil, ""},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, p := withPieces(context.Background())
			inner, _ := withPieces(ctx)
			notePiece(inner, from("inner")) // another split's piece
			for _, rs := range tc.pieces {
				notePiece(ctx, rs)
			}
			require.Equal(t, tc.want, common.SuppliedBy(p.supplied(from("a"))))
		})
	}
	notePiece(context.Background(), from("a")) // no split: nothing to note
}
