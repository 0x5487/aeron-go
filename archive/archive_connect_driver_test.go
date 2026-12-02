package archive

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/systests/driver"
)

// startDriver starts the Java media driver of the systests (no Archive behind it). The driver's jar path is relative to
// the systests directory, so the test works from there while the driver starts.
func startDriver(t *testing.T) *driver.MediaDriver {
	t.Helper()
	wd, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(filepath.Join("..", "systests")))
	md, err := driver.StartMediaDriver()
	require.NoError(t, os.Chdir(wd))
	require.NoError(t, err)
	t.Cleanup(md.StopMediaDriver)
	return md
}

// With a driver and no Archive behind it, or a request channel the driver rejects, NewArchive fails after it has
// created its subscription (and publication): it returns the error, releases the Aeron client, subscription and
// publication it created, and writes no Error line.
func TestNewArchiveFailureWithADriverReleasesResourcesAndWritesNoErrorLine(t *testing.T) {
	tests := []struct {
		name           string
		requestChannel string // empty: the default channel, no Archive listens on it
		listen         bool   // something subscribes to the request channel but never answers
		wantErr        string
	}{
		{name: "no Archive listens, the connect request cannot be offered", wantErr: "connect request: Offer failed: -1"},
		{name: "an Archive that never answers", requestChannel: "aeron:udp?endpoint=localhost:18010", listen: true,
			wantErr: "operation timed out"},
		{name: "the driver rejects the request channel", requestChannel: "aeron:udp?mtu=1408", wantErr: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			md := startDriver(t)
			cnc := filepath.Join(md.TempDir, "cnc.dat")

			logs := captureArchiveLog(t)

			options := DefaultOptions()
			options.Timeout = 500 * time.Millisecond
			if tt.requestChannel != "" {
				options.RequestChannel = tt.requestChannel
			}
			if tt.listen {
				silent, err := aeron.Connect(aeron.NewContext().AeronDir(md.TempDir))
				require.NoError(t, err)
				t.Cleanup(func() { _ = silent.Close() })
				_, err = silent.AddSubscription(tt.requestChannel, options.RequestStream)
				require.NoError(t, err)
			}
			mappingsBefore := mappingsOf(t, cnc) // the driver helper's own client
			goroutinesBefore := runtime.NumGoroutine()

			a, err := NewArchive(options, aeron.NewContext().AeronDir(md.TempDir))

			require.Error(t, err)
			assert.Nil(t, a)
			if tt.wantErr != "" {
				assert.EqualError(t, err, tt.wantErr)
			}
			assert.True(t, waitFor(5*time.Second, func() bool {
				return mappingsOf(t, cnc) == mappingsBefore && runtime.NumGoroutine() <= goroutinesBefore
			}), "the Aeron client NewArchive opened is closed: mappings %d (was %d), goroutines %d (was %d)",
				mappingsOf(t, cnc), mappingsBefore, runtime.NumGoroutine(), goroutinesBefore)
			assert.Zero(t, logs.FilterLevelExact(zapcore.ErrorLevel).Len(), "the error is returned, not logged: %v", logs.All())
		})
	}
}

// waitFor polls cond until it holds or d has passed. It starts no goroutine (require.Eventually does, which would
// distort a goroutine count).
func waitFor(d time.Duration, cond func() bool) bool {
	deadline := time.NewTimer(d)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for !cond() {
		select {
		case <-deadline.C:
			return cond()
		case <-tick.C:
		}
	}
	return true
}
