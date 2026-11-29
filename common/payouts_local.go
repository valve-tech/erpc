package common

// MarkLocal records that eRPC made this answer itself, so no provider
// supplied it. It is set only where eRPC makes one: a missing upstream does
// not mean local, because an answer merged from several upstreams has none
// either. The mark outranks an upstream set before or after it, such as one
// that was asked but had no answer.
func (r *NormalizedResponse) MarkLocal() *NormalizedResponse {
	if r != nil {
		r.local.Store(true)
	}
	return r
}

// IsLocal reports whether eRPC made this answer itself.
func (r *NormalizedResponse) IsLocal() bool {
	return r != nil && r.local.Load()
}

// ServedLocally reports whether rm is an answer eRPC made itself. An answer
// marked as a cache hit stays one, even when eRPC corrected it.
func ServedLocally(rm ResponseMetadata) bool {
	r, ok := rm.(*NormalizedResponse)
	return ok && r.IsLocal() && !r.FromCache()
}
