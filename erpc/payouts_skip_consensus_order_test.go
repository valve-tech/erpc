package erpc

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/stretchr/testify/require"
)

// Consensus sampling keeps consensus off with directiveDefaults.skipConsensus
// and turns it on for one request with "X-ERPC-Skip-Consensus: false". These
// tests go through applyRequestDirectives, the function the HTTP server calls.
// They read ExecState.ConsensusSlots to see whether consensus ran: the shared
// harness does not enforce call counts when the threshold is below the
// participant count.
func TestSkipConsensusOrder_HeaderOverridesTheDefault(t *testing.T) {
	for _, tc := range []struct {
		name     string
		header   string
		allow    *string // the project's allowClientDirectives; nil allows all
		wantSkip bool
	}{
		{"FalseHeaderTurnsConsensusOn", "false", nil, false},
		{"NoHeaderKeepsTheDefault", "", nil, true},
		{"TrueHeaderKeepsConsensusOff", "true", nil, true},
		{"AllowListedHeaderTurnsConsensusOn", "false", util.StringPtr("skip-consensus"), false},
		// The header is dropped with no error, so sampling would never start.
		{"HeaderOutsideTheAllowListIsIgnored", "false", util.StringPtr("use-upstream"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctc := skipConsensusTestCase(t)
			// -1 leaves the call count unchecked; every upstream can answer.
			ctc.expectedCalls = []int{-1, -1, -1}
			startConsensusMockServers(t, ctc)

			ctx, cancel := context.WithCancel(context.Background())
			defer func() {
				cancel()
				time.Sleep(50 * time.Millisecond)
			}()
			ntw, _ := setupNetworkForConsensusTest(t, ctx, ctc)
			time.Sleep(200 * time.Millisecond)
			ntw.cfg.DirectiveDefaults = &common.DirectiveDefaultsConfig{SkipConsensus: util.BoolPtr(true)}

			project := &PreparedProject{Config: &common.ProjectConfig{Id: "test"}}
			if tc.allow != nil {
				matcher, err := compileClientDirectiveMatcher(*tc.allow)
				require.NoError(t, err)
				project.allowClientDirectiveMatcher = matcher
			}
			headers := http.Header{}
			if tc.header != "" {
				headers.Set("X-ERPC-Skip-Consensus", tc.header)
			}

			req := buildSkipConsensusRequest(t, ntw)
			applyRequestDirectives(project, ntw, req, headers, nil)
			require.Equal(t, tc.wantSkip, req.Directives().SkipConsensus)

			// Forward applies the defaults again. They must not undo the header.
			resp, err := ntw.Forward(ctx, req)
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.Equal(t, tc.wantSkip, req.Directives().SkipConsensus, "Forward must keep the header's choice")
			slots := int(req.ExecState().ConsensusSlots.Load())
			if tc.wantSkip {
				require.Zero(t, slots, "consensus must not run")
			} else {
				require.Equal(t, 3, slots, "consensus must run with every participant")
			}
		})
	}
}
