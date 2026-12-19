package erpc

import (
	"context"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/data"
	"github.com/erpc/erpc/util"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestProjectsRegistry_BootstrapAndWaitRegistersEveryProjectWhenOneFails pins
// the contract of ProjectsRegistry.BootstrapAndWait: every project settles, so
// a project that fails to come up must not keep a healthy project from
// registering its configured upstreams.
//
// The broken project has no upstreams and no reachable provider, so its
// network never initializes and BootstrapAndWait returns an error for it. The
// healthy project's rpc1 answers eth_chainId, so it must register no matter
// which project the registry visits first. The registry walks a map, so the
// order varies between runs; the loop makes a skipped healthy project
// overwhelmingly likely to show up as a failure rather than pass by luck.
func TestProjectsRegistry_BootstrapAndWaitRegistersEveryProjectWhenOneFails(t *testing.T) {
	for attempt := 0; attempt < 10; attempt++ {
		util.SetupMocksForEvmStatePoller()

		cfg := &common.Config{
			Projects: []*common.ProjectConfig{
				{
					Id: "broken",
					Networks: []*common.NetworkConfig{{
						Architecture: common.ArchitectureEvm,
						Evm:          &common.EvmNetworkConfig{ChainId: 123},
					}},
				},
				{
					Id: "healthy",
					Networks: []*common.NetworkConfig{{
						Architecture: common.ArchitectureEvm,
						Evm:          &common.EvmNetworkConfig{ChainId: 123},
					}},
					Upstreams: []*common.UpstreamConfig{{
						Id: "rpc1", Type: common.UpstreamTypeEvm, Endpoint: "http://rpc1.localhost",
						Evm: &common.EvmUpstreamConfig{ChainId: 123},
					}},
				},
			},
		}
		require.NoError(t, cfg.SetDefaults(nil))

		appCtx, cancelApp := context.WithCancel(context.Background())
		lg := zerolog.New(zerolog.NewTestWriter(t)).Level(zerolog.ErrorLevel)
		ssr, err := data.NewSharedStateRegistry(appCtx, &lg, &common.SharedStateConfig{
			Connector: &common.ConnectorConfig{
				Driver: "memory",
				Memory: &common.MemoryConnectorConfig{MaxItems: 100_000, MaxTotalSize: "100MB"},
			},
		})
		require.NoError(t, err)
		instance, err := NewERPC(appCtx, &lg, ssr, nil, nil, cfg)
		require.NoError(t, err)
		stopERPCAtEnd(t, instance, appCtx)

		// A short deadline keeps the broken project's wait for a network to
		// initialize from running the full 30 seconds.
		waitCtx, cancelWait := context.WithTimeout(context.Background(), 300*time.Millisecond)
		bootErr := instance.projectsRegistry.BootstrapAndWait(waitCtx)
		cancelWait()

		assert.Error(t, bootErr, "attempt %d: the broken project's failure must still surface", attempt)
		healthy, err := instance.projectsRegistry.GetProject("healthy")
		require.NoError(t, err)
		// The deadline above is shared, so a healthy project visited after the
		// broken one may return on an expired context while its rpc1 task keeps
		// running on the app context. Wait for the registration itself.
		assert.Eventually(t, func() bool {
			return len(healthy.upstreamsRegistry.GetAllUpstreams()) == 1
		}, 5*time.Second, 10*time.Millisecond,
			"attempt %d: the healthy project's rpc1 must register even when the broken project fails", attempt)
		cancelApp()
	}
}
