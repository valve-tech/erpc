package erpc

import (
	"bytes"
	"context"
	"net/http"
	"strconv"
	"strings"
)

// headerServedWithoutReference is "true" on a single reply that a consensus
// round served with no trusted answer. On a batch it lists the positions of
// such replies, from 0, separated by commas.
const headerServedWithoutReference = "X-ERPC-Served-Without-Reference"

// The headers a cost frame takes from the HTTP reply: who supplied it.
var (
	singleSourceHeaders = []string{"X-ERPC-Cache", "X-ERPC-Upstream", "X-ERPC-Served-Local", headerPinState, headerServedWithoutReference}
	batchSourceHeaders  = []string{"X-ERPC-Served-Ids", "X-ERPC-Served", headerServedWithoutReference}
)

// headerWriter is an http.ResponseWriter that keeps only headers.
type headerWriter http.Header

func (h headerWriter) Header() http.Header         { return http.Header(h) }
func (h headerWriter) Write(b []byte) (int, error) { return len(b), nil }
func (h headerWriter) WriteHeader(int)             {}

// withSource adds to costs, a cost frame's header block, the headers that say
// who supplied the replies. They come from the HTTP code, so both transports
// say the same, and executionHeaders "off" turns them off too. costs covers
// every call that ran; replies are only those the message holds, in its
// order, because X-ERPC-Served entries are positions in it. Without costs
// there is no block to add to.
func (wsc *WsConnection) withSource(ctx context.Context, costs []byte, batch bool, replies ...interface{}) []byte {
	if len(costs) == 0 || len(replies) == 0 {
		return costs
	}
	all, names := headerWriter{}, singleSourceHeaders
	if batch {
		names = batchSourceHeaders
		wsc.server.writeBatchExecHeaders(ctx, all, replies)
	} else {
		setResponseHeaders(ctx, replies[0], all, wsc.server.executionHeadersMode())
	}
	source := http.Header{}
	for _, name := range names {
		if v := all.Header().Get(name); v != "" {
			source.Set(name, v)
		}
	}
	var b bytes.Buffer
	b.Write(costs)
	_ = source.Write(&b)
	return b.Bytes()
}

// writeBatchWithoutReference sets headerServedWithoutReference for a batch.
func writeBatchWithoutReference(w http.ResponseWriter, items []interface{}) {
	var at []string
	for i, item := range items {
		if req := extractRequest(item); req != nil {
			if st := req.ExecState(); st != nil && st.Snapshot().ConsensusWithoutReference {
				at = append(at, strconv.Itoa(i))
			}
		}
	}
	if len(at) > 0 {
		w.Header().Set(headerServedWithoutReference, strings.Join(at, ","))
	}
}
