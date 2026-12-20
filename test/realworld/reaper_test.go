package realworld

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// The reaper is a small process per suite run. The suite writes "add <pgid>"
// when it starts a process group (an eRPC pod or redis-server) and "remove
// <pgid>" when that group's leader has been reaped. The reaper reads the
// other end of a pipe. When the pipe reaches end of file, the suite process
// is gone (a normal exit, a -timeout panic, or a SIGKILL), so the reaper sends
// TERM to every group still registered, then KILL after reaperGrace. Pdeathsig
// is Linux only, so the pipe is the mechanism on both platforms.
const (
	reaperEnv   = "REALWORLD_REAPER"
	reaperGrace = 3 * time.Second
)

// reaperPipe is the suite's end of the pipe to the reaper, nil when none runs.
var reaperPipe struct {
	mu sync.Mutex
	w  io.WriteCloser
}

// startReaper launches the reaper and keeps the write end of its pipe. It
// returns an error when the reaper cannot start, and the suite must not run
// without one.
func startReaper() error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	pr, pw, err := os.Pipe()
	if err != nil {
		return err
	}
	cmd := exec.Command(self)
	cmd.Env = append(os.Environ(), reaperEnv+"=1")
	cmd.Stdin = pr
	// Its own group, so a terminal interrupt to the suite's group does not
	// reach the reaper before the suite is gone.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		_ = pr.Close()
		_ = pw.Close()
		return err
	}
	_ = pr.Close()
	go func() { _ = cmd.Wait() }()
	reaperPipe.mu.Lock()
	reaperPipe.w = pw
	reaperPipe.mu.Unlock()
	return nil
}

// stopReaper closes the suite's end of the pipe. The reaper then stops any
// group still registered, which a normal run leaves none of.
func stopReaper() {
	reaperPipe.mu.Lock()
	defer reaperPipe.mu.Unlock()
	if reaperPipe.w != nil {
		_ = reaperPipe.w.Close()
		reaperPipe.w = nil
	}
}

// watchGroup registers process group pgid with the reaper.
func watchGroup(pgid int) { sendToReaper("add", pgid) }

// unwatchGroup unregisters pgid. Call it once the leader is reaped, so the
// reaper never signals a group whose id has been reused.
func unwatchGroup(pgid int) { sendToReaper("remove", pgid) }

func sendToReaper(verb string, pgid int) {
	reaperPipe.mu.Lock()
	defer reaperPipe.mu.Unlock()
	if reaperPipe.w == nil {
		return
	}
	// A failed write means the reaper is gone; there is nothing left to tell.
	_, _ = fmt.Fprintf(reaperPipe.w, "%s %d\n", verb, pgid)
}

// runReaper is the reaper's main loop: it reads add and remove lines until
// end of file, then stops every group still registered.
func runReaper(in io.Reader) {
	groups := map[int]bool{}
	scanner := bufio.NewScanner(in)
	for scanner.Scan() {
		verb, pgid, ok := parseReaperLine(scanner.Text())
		if !ok {
			continue
		}
		if verb == "add" {
			groups[pgid] = true
		} else {
			delete(groups, pgid)
		}
	}
	stopGroups(groups)
}

// parseReaperLine splits "<verb> <pgid>". It refuses a pgid of 0 or 1: kill
// with a negated 0 or 1 would signal this process's own group or every
// process the user owns.
func parseReaperLine(line string) (verb string, pgid int, ok bool) {
	fields := strings.Fields(line)
	if len(fields) != 2 || (fields[0] != "add" && fields[0] != "remove") {
		return "", 0, false
	}
	pgid, err := strconv.Atoi(fields[1])
	if err != nil || pgid <= 1 {
		return "", 0, false
	}
	return fields[0], pgid, true
}

// stopGroups sends TERM to every group, waits up to reaperGrace for them to
// empty, then sends KILL to any that remain.
func stopGroups(groups map[int]bool) {
	for pgid := range groups {
		_ = syscall.Kill(-pgid, syscall.SIGTERM)
	}
	deadline := time.Now().Add(reaperGrace)
	for time.Now().Before(deadline) && anyGroupAlive(groups) {
		time.Sleep(50 * time.Millisecond)
	}
	for pgid := range groups {
		if groupAlive(pgid) {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		}
	}
}

func anyGroupAlive(groups map[int]bool) bool {
	for pgid := range groups {
		if groupAlive(pgid) {
			return true
		}
	}
	return false
}

// groupAlive reports whether any process is in group pgid (signal 0 probes
// without sending).
func groupAlive(pgid int) bool {
	return syscall.Kill(-pgid, 0) == nil
}

// startSleepGroup starts sleep in its own process group, and kills and reaps
// it when the test ends. The returned channel closes when sleep has exited,
// so a test may wait on it more than once.
func startSleepGroup(t *testing.T) (*exec.Cmd, chan struct{}) {
	t.Helper()
	cmd := exec.Command("sleep", "600")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		<-exited
	})
	return cmd, exited
}

// TestReaperStopsRegisteredGroupAtEndOfFile covers the suite's death: the pipe
// closes with a group still registered, and the reaper stops that group.
func TestReaperStopsRegisteredGroupAtEndOfFile(t *testing.T) {
	cmd, waited := startSleepGroup(t)
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { runReaper(pr); close(done) }()
	if _, err := fmt.Fprintf(pw, "add %d\n", cmd.Process.Pid); err != nil {
		t.Fatal(err)
	}
	_ = pw.Close()
	select {
	case <-done:
	case <-time.After(reaperGrace + 10*time.Second):
		t.Fatal("the reaper did not return after end of file")
	}
	select {
	case <-waited:
	case <-time.After(5 * time.Second):
		t.Fatal("the registered group was not stopped")
	}
}

// TestReaperLeavesUnregisteredGroup covers a normal stop: the group was
// unregistered before the pipe closed, so the reaper must not signal it.
func TestReaperLeavesUnregisteredGroup(t *testing.T) {
	cmd, waited := startSleepGroup(t)
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { runReaper(pr); close(done) }()
	if _, err := fmt.Fprintf(pw, "add %d\nremove %d\n", cmd.Process.Pid, cmd.Process.Pid); err != nil {
		t.Fatal(err)
	}
	_ = pw.Close()
	<-done
	select {
	case <-waited:
		t.Fatal("the reaper signalled a group that was unregistered")
	default:
	}
}

// TestParseReaperLineRefusesUnsafeIDs pins the guard: group 0 and 1 are never
// signalled, and only add and remove are verbs.
func TestParseReaperLineRefusesUnsafeIDs(t *testing.T) {
	for _, line := range []string{"add 0", "add 1", "add -5", "add x", "kill 99", "add", "add 7 8", ""} {
		if _, _, ok := parseReaperLine(line); ok {
			t.Errorf("parseReaperLine(%q) accepted a line it must refuse", line)
		}
	}
	verb, pgid, ok := parseReaperLine("remove 4242")
	if !ok || verb != "remove" || pgid != 4242 {
		t.Errorf("parseReaperLine(remove 4242) = %q, %d, %t", verb, pgid, ok)
	}
}
