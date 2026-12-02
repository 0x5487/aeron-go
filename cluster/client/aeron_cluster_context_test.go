package client

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func missingDriverContext(t *testing.T, timeout time.Duration) *aeron.Context {
	t.Helper()
	return aeron.NewContext().AeronDir(t.TempDir() + "/no-driver").MediaDriverTimeout(timeout)
}

func testOptions() *Options {
	opts := NewOptions()
	opts.IngressChannel = "aeron:udp?endpoint=localhost:20110"
	return opts
}

// With no driver and a driver timeout of an hour, the wait ends with the caller's context (here its deadline).
func TestNewAeronClusterContextStopsWhenTheContextIsDone(t *testing.T) {
	// The deadline passes while Connect waits for the driver: a check of ctx only before the first look would not see it.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	type result struct {
		ac  *AeronCluster
		err error
	}
	done := make(chan result, 1)
	go func() {
		ac, err := NewAeronClusterContext(ctx, missingDriverContext(t, time.Hour), testOptions(), &listenerRecorder{})
		done <- result{ac, err}
	}()

	select {
	case r := <-done:
		assert.Nil(t, r.ac)
		require.ErrorIs(t, r.err, context.DeadlineExceeded)
		assert.NotErrorIs(t, r.err, aeron.ErrDriverTimeout)
	case <-time.After(10 * time.Second):
		t.Fatal("NewAeronClusterContext kept waiting for the media driver after its context was done")
	}
}

// NewAeronCluster has no context to stop it: it gives up at the driver timeout, as before.
func TestNewAeronClusterGivesUpAtTheDriverTimeout(t *testing.T) {
	ac, err := NewAeronCluster(missingDriverContext(t, 50*time.Millisecond), testOptions(), &listenerRecorder{})

	assert.Nil(t, ac)
	assert.ErrorIs(t, err, aeron.ErrDriverTimeout)
}

// writeLiveCnc writes the cnc file of a driver that is alive but answers nothing: valid header, ring buffer and
// broadcast buffer, a fresh heartbeat. Layout as in the aeron package's tests: 128 bytes of meta data, the to-driver ring
// buffer (1024 + 768 trailer), the to-clients broadcast buffer (1024 + 128 trailer); the heartbeat is the ring buffer
// trailer's field at 10 cache lines.
func writeLiveCnc(t *testing.T, dir string) {
	t.Helper()
	const toDriver, toClients = 1024 + 768, 1024 + 128
	data := make([]byte, 128+toDriver+toClients)
	binary.LittleEndian.PutUint32(data[0:], 512) // counters.CurrentCncVersion
	binary.LittleEndian.PutUint32(data[4:], toDriver)
	binary.LittleEndian.PutUint32(data[8:], toClients)
	binary.LittleEndian.PutUint64(data[128+1024+640:], uint64(time.Now().UnixMilli()))
	require.NoError(t, os.MkdirAll(dir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "cnc.dat"), data, 0o644))
}

// mappingsOf counts the memory mappings of path in this process (Linux only).
func mappingsOf(t *testing.T, path string) int {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("needs /proc/self/maps")
	}
	raw, err := os.ReadFile("/proc/self/maps")
	require.NoError(t, err)
	n := 0
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.Contains(line, path) {
			n++
		}
	}
	return n
}

// The driver is there but never answers the egress subscription: the client creation fails, and the Aeron client it
// opened is closed, so its cnc mapping is released.
func TestNewAeronClusterReleasesTheAeronClientWhenTheEgressSubscriptionFails(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "driver")
	writeLiveCnc(t, dir)
	aeronCtx := aeron.NewContext().AeronDir(dir).MediaDriverTimeout(300 * time.Millisecond)

	ac, err := NewAeronCluster(aeronCtx, testOptions(), &listenerRecorder{})

	require.Error(t, err)
	assert.Nil(t, ac)
	assert.NotErrorIs(t, err, aeron.ErrDriverTimeout, "the driver was found: the failure is the subscription's")
	assert.Zero(t, mappingsOf(t, filepath.Join(dir, "cnc.dat")), "the Aeron client is closed")
}
