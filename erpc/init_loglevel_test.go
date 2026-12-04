package erpc

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// initLogs runs Init with the given configured level and returns every line it
// logged. The HTTP port is invalid so Init returns at once.
func initLogs(t *testing.T, level string) string {
	t.Helper()
	mainMutex.Lock()
	defer mainMutex.Unlock()
	forbidOsExit(t)

	prev := zerolog.GlobalLevel()
	zerolog.SetGlobalLevel(zerolog.TraceLevel)
	defer zerolog.SetGlobalLevel(prev)

	var buf bytes.Buffer
	cfg := &common.Config{
		LogLevel: level,
		Server: &common.ServerConfig{
			HttpHostV4: util.StringPtr("localhost"),
			ListenV4:   util.BoolPtr(true),
			HttpPortV4: util.IntPtr(-1),
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = Init(ctx, cfg, zerolog.New(&buf))
	return buf.String()
}

func TestInit_UnreadableLogLevelNeverRaisesDetail(t *testing.T) {
	for _, level := range []string{"warning", "zzbogus", "verbose"} {
		t.Run(level, func(t *testing.T) {
			out := initLogs(t, level)
			for _, lower := range []string{`"level":"trace"`, `"level":"debug"`, `"level":"info"`, `"level":"warn"`} {
				assert.NotContains(t, out, lower, "an unreadable level must leave only error lines")
			}
			assert.Contains(t, out, "invalid logLevel", "the operator must see why logging dropped to error")
			assert.NotContains(t, out, level, "the raw configured value must not be echoed")
		})
	}
}

func TestInit_ReadableLogLevelKeepsItsLevel(t *testing.T) {
	out := initLogs(t, "info")
	assert.Contains(t, out, `"level":"info"`)
	assert.NotContains(t, out, `"level":"debug"`)
	assert.NotContains(t, out, "invalid logLevel")
}

func TestInit_DoesNotLogTheConfig(t *testing.T) {
	out := initLogs(t, "trace")
	assert.NotContains(t, out, `"logLevel"`, "the full config must never reach the log")
}

func TestValidationReport_RejectsAnUnreadableLogLevel(t *testing.T) {
	report := GenerateValidationReport(context.Background(), defaultedConfig(t, "warning"))
	require.NotEmpty(t, report.Errors)
	joined := strings.Join(report.Errors, "\n")
	assert.Contains(t, joined, "logLevel")
	assert.NotContains(t, joined, "warning", "the raw configured value must not be echoed")

	ok := GenerateValidationReport(context.Background(), defaultedConfig(t, "warn"))
	for _, e := range ok.Errors {
		assert.NotContains(t, e, "logLevel")
	}
}

func defaultedConfig(t *testing.T, level string) *common.Config {
	t.Helper()
	cfg := &common.Config{LogLevel: level}
	require.NoError(t, cfg.SetDefaults(&common.DefaultOptions{}))
	return cfg
}
