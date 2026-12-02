package archive

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/archive/codecs"
)

// connectHandlerCase is the connect handshake's view of one response: the Archive state before it and the response.
type connectHandlerCase struct {
	name         string
	state        int
	response     encodable
	raw          []byte // used instead of response when set: a message whose header cannot be decoded
	wantState    int
	wantErr      string // empty: no error recorded
	wantListener int    // calls of ErrorListener: only errors with no caller to return to
}

// The connect handshake reports an Archive error through State.err, which NewArchive returns. Calling ErrorListener as
// well made the default listener write a second Error line for the same failure.
func TestConnectionControlFragmentHandlerReportsErrors(t *testing.T) {
	const correlationID = 42
	tests := []connectHandlerCase{
		{
			name:      "the Archive answers with an error",
			state:     ControlStateConnectRequestSent,
			response:  &codecs.ControlResponse{Code: codecs.ControlResponseCode.ERROR, CorrelationId: correlationID, ErrorMessage: []byte("boom")},
			wantState: ControlStateError, wantErr: "Control Response failure: boom",
		},
		{
			name:      "an OK answer when no request is outstanding",
			state:     ControlStateNew,
			response:  &codecs.ControlResponse{Code: codecs.ControlResponseCode.OK, CorrelationId: correlationID, ControlSessionId: 7},
			wantState: ControlStateError, wantErr: "Control Response not expecting response",
		},
		{
			name:      "an OK answer to the connect request connects",
			state:     ControlStateConnectRequestSent,
			response:  &codecs.ControlResponse{Code: codecs.ControlResponseCode.OK, CorrelationId: correlationID, ControlSessionId: 7},
			wantState: ControlStateConnected,
		},
		{
			name:      "an OK answer to the challenge response connects",
			state:     ControlStateChallenged,
			response:  &codecs.ControlResponse{Code: codecs.ControlResponseCode.OK, CorrelationId: correlationID, ControlSessionId: 7},
			wantState: ControlStateConnected,
		},
		{
			name:  "a header that cannot be decoded has no caller to return to",
			state: ControlStateConnectRequestSent,
			raw:   []byte{1, 2}, wantState: ControlStateConnectRequestSent, wantListener: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			control, _ := newTestControl(t)
			listenerCalls := 0
			control.archive.Listeners.ErrorListener = func(error) { listenerCalls++ }
			control.State.state = tt.state
			correlations.Store(int64(correlationID), control)
			t.Cleanup(func() { correlations.Delete(int64(correlationID)) })

			var buf *atomic.Buffer
			if tt.raw != nil {
				buf = atomic.MakeBuffer(tt.raw)
			} else {
				buf = encode(t, tt.response)
			}
			ConnectionControlFragmentHandler(&PollContext{control, correlationID}, buf, 0, buf.Capacity(), newTestHeader())

			assert.Equal(t, tt.wantState, control.State.state)
			if tt.wantErr == "" {
				assert.NoError(t, control.State.err)
			} else {
				require.Error(t, control.State.err)
				assert.Equal(t, tt.wantErr, control.State.err.Error())
				assert.Zero(t, control.archive.SessionID, "a failed handshake leaves no session")
			}
			assert.Equal(t, tt.wantListener, listenerCalls)
		})
	}
}

// writeLiveCnc writes the cnc file of a driver that is alive but answers nothing: valid header, ring buffer and
// broadcast buffer, a fresh heartbeat (128 bytes of meta data, the to-driver ring buffer of 1024 + 768 trailer, the
// to-clients broadcast buffer of 1024 + 128 trailer; the heartbeat is the ring buffer trailer's field at 10 cache lines).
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

// The driver is there but never answers: the control subscription cannot be added. NewArchive returns the error, the
// Aeron client it opened is closed (its cnc mapping is released), and it writes no Error line of its own.
func TestNewArchiveFailureReleasesTheClientAndWritesNoErrorLine(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "driver")
	writeLiveCnc(t, dir)

	logs := captureArchiveLog(t)

	options := DefaultOptions()
	options.Timeout = 300 * time.Millisecond
	aeronCtx := aeron.NewContext().AeronDir(dir).MediaDriverTimeout(300 * time.Millisecond)

	a, err := NewArchive(options, aeronCtx)

	require.Error(t, err)
	assert.Nil(t, a)
	assert.Eventually(t, func() bool { return mappingsOf(t, filepath.Join(dir, "cnc.dat")) == 0 },
		5*time.Second, 10*time.Millisecond, "the Aeron client is closed")
	assert.Zero(t, logs.FilterLevelExact(zapcore.ErrorLevel).Len(), "the error is returned, not logged: %v", logs.All())
}

// captureArchiveLog replaces the archive package's logger with one that records, for the rest of the test. The logger is
// package state: tests that use it do not run in parallel.
func captureArchiveLog(t *testing.T) *observer.ObservedLogs {
	t.Helper()
	core, logs := observer.New(zapcore.DebugLevel)
	prevLogger, prevSugar := logger.Logger(), logger.Sugar()
	zl := zap.New(core)
	logger.SetLogger(zl)
	logger.SetSugar(zl.Sugar())
	t.Cleanup(func() { logger.SetLogger(prevLogger); logger.SetSugar(prevSugar) })
	return logs
}
