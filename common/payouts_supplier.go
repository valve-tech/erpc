package common

// SetSupplier records who supplied a merged answer: the one upstream that
// supplied every piece, or "" when none did. It outranks an upstream set
// before or after it.
func (r *NormalizedResponse) SetSupplier(upstreamId string) {
	if r != nil {
		r.supplier.Store(&upstreamId)
	}
}

// InheritSource takes from's local mark and supplier. Code that replaces or
// copies an answer calls it, so the new one has the same source.
func (r *NormalizedResponse) InheritSource(from *NormalizedResponse) {
	if r == nil || from == nil {
		return
	}
	if from.IsLocal() {
		r.MarkLocal()
	}
	if s := from.supplier.Load(); s != nil {
		r.supplier.Store(s)
	}
}

// SuppliedBy returns the id of the upstream that supplied rm's answer, or ""
// when no single upstream did or it is not known.
func SuppliedBy(rm ResponseMetadata) string {
	if r, ok := rm.(*NormalizedResponse); ok && r != nil {
		if s := r.supplier.Load(); s != nil {
			return *s
		}
	}
	return rm.UpstreamId()
}
