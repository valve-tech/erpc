package evm

import (
	"context"
	"sync"

	"github.com/erpc/erpc/common"
)

type piecesKey struct{}

// pieces notes who supplied each piece of a split request. It travels in the
// context, so the functions that run the pieces keep their signatures. A
// piece that is split again notes its own pieces in its own.
type pieces struct {
	mu        sync.Mutex
	suppliers map[string]struct{} // "" is the cache, eRPC itself or not known
}

func withPieces(ctx context.Context) (context.Context, *pieces) {
	p := &pieces{suppliers: make(map[string]struct{})}
	return context.WithValue(ctx, piecesKey{}, p), p
}

// notePiece notes who supplied rs, one piece. Call it before rs.Release.
func notePiece(ctx context.Context, rs *common.NormalizedResponse) {
	p, ok := ctx.Value(piecesKey{}).(*pieces)
	if !ok || rs == nil {
		return
	}
	id := ""
	if !rs.FromCache() && !rs.IsLocal() {
		id = common.SuppliedBy(rs)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.suppliers[id] = struct{}{}
}

// supplied records on merged the upstream that supplied every piece, or none.
func (p *pieces) supplied(merged *common.NormalizedResponse) *common.NormalizedResponse {
	p.mu.Lock()
	defer p.mu.Unlock()
	supplier := ""
	if len(p.suppliers) == 1 {
		for id := range p.suppliers {
			supplier = id
		}
	}
	merged.SetSupplier(supplier)
	return merged
}
