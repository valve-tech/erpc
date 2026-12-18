package evm

import "testing"

// The margin is two blocks: a "latest" toBlock resolves to the fromBlock when it
// leads the tracked head by one or two blocks, and stays at the head beyond that.
// Beyond the margin the range is inverted, which checkGetLogsHardLimits refuses
// as an invalid request (-32602) without an upstream call.
func TestGetLogsLatestTo_MarginBoundary(t *testing.T) {
	const head int64 = 100
	cases := map[string]struct {
		fromBlock int64
		want      int64
	}{
		"one block past the head resolves to it":                             {fromBlock: head + 1, want: head + 1},
		"two blocks past the head resolves to it":                            {fromBlock: head + 2, want: head + 2},
		"three blocks past the head stays at the head, so the range inverts": {fromBlock: head + 3, want: head},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := getLogsLatestTo(tc.fromBlock, head)
			if got != tc.want {
				t.Fatalf("getLogsLatestTo(%d, %d) = %d, want %d", tc.fromBlock, head, got, tc.want)
			}
		})
	}
	if got := getLogsLatestTo(head+3, head); got >= head+3 {
		t.Fatalf("a range starting %d blocks past the head must invert, got toBlock %d", 3, got)
	}
}
