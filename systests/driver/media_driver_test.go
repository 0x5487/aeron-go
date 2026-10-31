package driver

import (
	"os/exec"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The main goroutine stays on the main thread: a locked goroutine that ends on the main thread does not end that
// thread, so without this the test below is red only when the scheduler happens to run its goroutine elsewhere.
func init() { runtime.LockOSThread() }

// setupPdeathsig makes Linux kill the child when the OS thread that forked it ends, not when the process ends. A
// client conductor goroutine calls runtime.LockOSThread and never unlocks, so when a conductor stops the Go runtime
// ends its thread; a media driver forked from that thread got SIGTERM in the middle of a test.
func TestStartedProcessSurvivesTheEndOfTheCallersThread(t *testing.T) {
	t.Parallel()
	cmd := exec.Command("sleep", "60")
	setupPdeathsig(cmd)

	started := make(chan (<-chan struct{}), 1)
	failed := make(chan error, 1)
	go func() {
		// A goroutine that locks its thread and returns ends the thread, like a stopped client conductor.
		runtime.LockOSThread()
		exited, err := startProcess(cmd)
		if err != nil {
			failed <- err
			return
		}
		started <- exited
	}()

	var exited <-chan struct{}
	select {
	case exited = <-started:
	case err := <-failed:
		require.NoError(t, err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })

	require.Never(t, func() bool {
		select {
		case <-exited:
			return true
		default:
			return false
		}
	}, 500*time.Millisecond, 5*time.Millisecond, "the process ended with the thread that started it")
}

func TestExitedIsClosedWhenTheProcessEnds(t *testing.T) {
	t.Parallel()
	exited, err := startProcess(exec.Command("true"))
	require.NoError(t, err)

	select {
	case <-exited:
	case <-time.After(30 * time.Second):
		t.Fatal("Exited() was not closed after the process ended")
	}
}
