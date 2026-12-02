package archive

import (
	"errors"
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
	restored := false
	restore := func() {
		if !restored {
			restored = true
			require.NoError(t, os.Chdir(wd))
		}
	}
	t.Cleanup(restore) // also when the start fails or the test stops inside it
	md, err := driver.StartMediaDriver()
	restore()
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
		auth           bool   // AuthEnabled: the authenticated connect request
		wantErr        string
		wantContains   string // the driver's message, whose registration id is not part of the contract
		wantCause      string // the message of the error the step wrapped (errors.Unwrap), when the step wraps one
	}{
		{name: "no Archive listens, the connect request cannot be offered",
			wantErr: "connect request: Offer failed: -1", wantCause: "Offer failed: -1"},
		{name: "no Archive listens, the authenticated connect request cannot be offered", auth: true,
			wantErr: "auth connect request: Offer failed: -1", wantCause: "Offer failed: -1"},
		{name: "an Archive that never answers", requestChannel: "aeron:udp?endpoint=localhost:18010", listen: true,
			wantErr: "operation timed out"},
		{name: "the driver rejects the request channel (AddExclusivePublication)", requestChannel: "aeron:udp?mtu=1408", wantContains: "java.lang.IllegalArgumentException: URIs for UDP must specify an endpoint"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			md := startDriver(t)
			cnc := filepath.Join(md.TempDir, "cnc.dat")

			logs := captureArchiveLog(t)

			options := DefaultOptions()
			options.Timeout = 500 * time.Millisecond
			options.AuthEnabled = tt.auth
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
			if tt.wantContains != "" {
				assert.ErrorContains(t, err, tt.wantContains)
			}
			if tt.wantCause != "" {
				// The proxy's error is a plain fmt error without identity, so %w is checked through Unwrap.
				cause := errors.Unwrap(err)
				require.Error(t, cause, "the step name wraps the cause with %%w")
				assert.EqualError(t, cause, tt.wantCause)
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
