package cluster

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/cluster/codecs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

const hangTimeout = 5 * time.Second

var snapshotFailedLinePattern = regexp.MustCompile(
	`^take snapshot failed: logPos=(-?\d+) leadershipTermId=(-?\d+) error=(.+)$`)

type snapshotFailedFields struct {
	logPos           int64
	leadershipTermId int64
	cause            string
}

func requireSnapshotFailedLine(t *testing.T, logs []string) snapshotFailedFields {
	t.Helper()
	require.Len(t, logs, 1, "snapshot failure writes exactly one Error line")
	match := snapshotFailedLinePattern.FindStringSubmatch(logs[0])
	require.NotNil(t, match, "Error line must carry logPos, leadershipTermId, and error: %q", logs[0])

	logPos, err := strconv.ParseInt(match[1], 10, 64)
	require.NoError(t, err)
	termID, err := strconv.ParseInt(match[2], 10, 64)
	require.NoError(t, err)
	return snapshotFailedFields{
		logPos:           logPos,
		leadershipTermId: termID,
		cause:            match[3],
	}
}

func runWithHangDetector(t *testing.T, msg string, fn func() error) error {
	t.Helper()
	errCh := make(chan error, 1)
	go func() {
		errCh <- fn()
	}()
	select {
	case err := <-errCh:
		return err
	case <-time.After(hangTimeout):
		require.FailNow(t, msg)
		return nil
	}
}

type idlerFunc func(int)

func (f idlerFunc) Idle(workCount int) {
	f(workCount)
}

type fakeSnapshotService struct {
	ClusteredService
	calls int
	offer func(*aeron.Publication)
}

func (s *fakeSnapshotService) OnTakeSnapshot(pub *aeron.Publication) {
	s.calls++
	if s.offer != nil {
		s.offer(pub)
	}
}

func newRecordingCounterPair(t *testing.T, counterID int32, typeID int32, recordingID int64, initialValue int64) (*counters.Reader, *atomic.Buffer, *atomic.Buffer) {
	t.Helper()
	records := int(counterID) + 2
	meta := atomic.MakeBuffer(make([]byte, records*int(counters.MetadataLength)))
	vals := atomic.MakeBuffer(make([]byte, records*int(counters.CounterLength)))
	off := counterID * counters.MetadataLength
	meta.PutInt32Ordered(off, counters.RecordAllocated)
	meta.PutInt32(off+counters.TypeIdOffset, typeID)
	meta.PutInt64(off+counters.KeyOffset, recordingID)
	vals.PutInt64Ordered(counterID*counters.CounterLength, initialValue)
	return counters.NewReader(vals, meta), meta, vals
}

func newServiceErrorCounter(t *testing.T, clusterID, serviceID int32) (*counters.Reader, *counters.AtomicCounter) {
	t.Helper()
	meta := atomic.MakeBuffer(make([]byte, 2*int(counters.MetadataLength)))
	vals := atomic.MakeBuffer(make([]byte, 2*int(counters.CounterLength)))
	meta.PutInt32Ordered(0, counters.RecordAllocated)
	meta.PutInt32(counters.TypeIdOffset, serviceErrorCountTypeId)
	meta.PutInt32(counters.KeyOffset, clusterID)
	meta.PutInt32(counters.KeyOffset+4, serviceID)
	reader := counters.NewReader(vals, meta)
	ac, err := counters.NewAtomicCounter(reader, 0)
	require.NoError(t, err)
	return reader, ac
}

func TestLoadSnapshotImage_FailsOnTruncatedClosedImage(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		fragments []scriptedFragment
	}{
		{
			name: "BEGIN only on closed image",
			fragments: []scriptedFragment{
				{buf: snapshotMarkerMessage(t, codecs.SnapshotMark.BEGIN, 1), flags: testFlagUnfragmented},
			},
		},
		{
			name:      "empty closed image",
			fragments: nil,
		},
	}

	for _, tt := range cases {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			service := &allCallsRecorder{}
			opts := NewOptions()
			opts.IdleStrategy = idlestrategy.Sleeping{SleepFor: time.Millisecond}
			agent := &ClusteredServiceAgent{
				opts:     opts,
				service:  service,
				sessions: map[int64]*containerClientSession{},
			}
			img := &scriptedImage{queue: tt.fragments, closed: true}

			err := runWithHangDetector(t, "loadSnapshotImage hung on closed truncated image", func() error {
				return agent.loadSnapshotImage(img)
			})
			require.ErrorContains(t, err, "snapshot ended unexpectedly")

			assert.Zero(t, service.calls, "service OnStart must not be called on incomplete snapshot")
			assert.Zero(t, agent.timeUnit, "timeUnit must not be applied from incomplete snapshot")
		})
	}
}

func TestLoadSnapshotImage_LoadsCompleteSnapshotOnClosedImage(t *testing.T) {
	t.Parallel()
	service := &allCallsRecorder{}
	agent := &ClusteredServiceAgent{
		opts:     NewOptions(),
		service:  service,
		sessions: map[int64]*containerClientSession{},
	}
	img := &scriptedImage{
		queue: []scriptedFragment{
			{buf: snapshotMarkerMessage(t, codecs.SnapshotMark.BEGIN, 1), flags: testFlagUnfragmented},
			{buf: snapshotMarkerMessage(t, codecs.SnapshotMark.END, 1), flags: testFlagUnfragmented},
		},
		closed: true,
	}

	err := runWithHangDetector(t, "loadSnapshotImage hung on closed complete image", func() error {
		return agent.loadSnapshotImage(img)
	})
	require.NoError(t, err)
	assert.Equal(t, 1, service.calls, "service OnStart must be called on complete snapshot")
	assert.Equal(t, codecs.ClusterTimeUnit.MILLIS, agent.timeUnit)
}

func TestOnServiceAction_SnapshotFailureSendsNullAckAndContinuesProcessing(t *testing.T) {
	logs := captureErrorLogs(t)
	proxy, readPayload := newProxyForConsensusRequestTest(t)
	errReader, errCounter := newServiceErrorCounter(t, 7, 3)

	opts := NewOptions()
	opts.ClusterId = 7
	opts.ServiceId = 3
	svc := &timerRecorder{}
	// No driver ever runs here: Connect gives up after the (short) MediaDriverTimeout.
	aeronCtx := aeron.NewContext().AeronDir(t.TempDir()).MediaDriverTimeout(10 * time.Millisecond)
	agent := &ClusteredServiceAgent{
		aeronCtx:     aeronCtx,
		opts:         opts,
		proxy:        proxy,
		service:      svc,
		errorCounter: errCounter,
	}
	proxy.idleStrategy = agent

	adapter := newBoundedLogAdapter(opts)
	adapter.agent = agent
	adapter.image = &scriptedImage{queue: []scriptedFragment{
		{
			buf: encodedClusterMessage(t, &codecs.ClusterActionRequest{
				LeadershipTermId: 5,
				LogPosition:      2048,
				Timestamp:        12345,
				Action:           codecs.ClusterAction.SNAPSHOT,
			}),
			flags: testFlagUnfragmented,
		},
		{
			buf: encodedClusterMessage(t, &codecs.TimerEvent{
				LeadershipTermId: 5,
				CorrelationId:    77,
				Timestamp:        12346,
			}),
			flags: testFlagUnfragmented,
		},
	}}

	require.NotPanics(t, func() { adapter.poll(math.MaxInt64) })

	assert.Equal(t, [][2]int64{{77, 12346}}, svc.events, "commands after failed snapshot must still apply")

	var ack codecs.ServiceAck
	decodeConsensusRequest(t, readPayload(), &ack)
	assert.EqualValues(t, 2048, ack.LogPosition)
	assert.EqualValues(t, 12345, ack.Timestamp)
	assert.EqualValues(t, NullValue, ack.RelevantId, "failed snapshot ack must carry NullValue")
	assert.EqualValues(t, 3, ack.ServiceId)

	errEntries := logs.FilterLevelExact(zapcore.ErrorLevel).All()
	msgs := make([]string, len(errEntries))
	for i, e := range errEntries {
		msgs[i] = e.Message
	}
	fields := requireSnapshotFailedLine(t, msgs)
	assert.EqualValues(t, 2048, fields.logPos)
	assert.EqualValues(t, 5, fields.leadershipTermId)
	assert.Contains(t, fields.cause, aeronCtx.CncFileName())
	assert.Contains(t, fields.cause, aeron.ErrDriverTimeout.Error())
	assert.EqualValues(t, 1, errReader.GetCounterValue(0), "service error counter must increment by 1")
}

func TestAckSnapshot(t *testing.T) {
	tests := []struct {
		name           string
		recordingID    int64
		err            error
		wantRelevantID int64
		wantErrCount   int64
		wantErrLines   int
	}{
		{
			name:           "success sends recording id",
			recordingID:    42,
			err:            nil,
			wantRelevantID: 42,
			wantErrCount:   0,
			wantErrLines:   0,
		},
		{
			name:           "failure sends NullValue, logs Error, increments counter",
			recordingID:    42,
			err:            errors.New("archive recording failed"),
			wantRelevantID: NullValue,
			wantErrCount:   1,
			wantErrLines:   1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := captureErrorLogs(t)
			proxy, readPayload := newProxyForConsensusRequestTest(t)
			errReader, errCounter := newServiceErrorCounter(t, 11, 2)

			opts := NewOptions()
			opts.ClusterId = 11
			opts.ServiceId = 2
			agent := &ClusteredServiceAgent{
				opts:         opts,
				proxy:        proxy,
				errorCounter: errCounter,
			}
			proxy.idleStrategy = agent

			agent.ackSnapshot(4096, 8888, 9, tt.recordingID, tt.err)

			var ack codecs.ServiceAck
			decodeConsensusRequest(t, readPayload(), &ack)
			assert.EqualValues(t, 4096, ack.LogPosition)
			assert.EqualValues(t, 8888, ack.Timestamp)
			assert.EqualValues(t, 0, ack.AckId)
			assert.EqualValues(t, tt.wantRelevantID, ack.RelevantId)
			assert.EqualValues(t, 2, ack.ServiceId)

			assert.EqualValues(t, tt.wantErrCount, errReader.GetCounterValue(0))
			errEntries := logs.FilterLevelExact(zapcore.ErrorLevel).All()
			require.Len(t, errEntries, tt.wantErrLines)
			if tt.wantErrLines == 1 {
				fields := requireSnapshotFailedLine(t, []string{errEntries[0].Message})
				assert.EqualValues(t, 4096, fields.logPos)
				assert.EqualValues(t, 9, fields.leadershipTermId)
				assert.Contains(t, fields.cause, tt.err.Error())
			}
		})
	}
}

func TestCompleteServiceSnapshot_WaitsForServiceSnapshotBytes(t *testing.T) {
	const (
		counterID   = int32(0)
		recordingID = int64(17)
	)
	lb, err := logbuffer.NewTestingLogbuffer()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, logbuffer.RemoveTestingLogbufferFile()) })

	pub := aeron.NewTestingPublication(lb, 4096, 1<<30)
	prefix := atomic.MakeBuffer(make([]byte, 64))
	initialPos := pub.Offer(prefix, 0, prefix.Capacity(), nil)
	require.Greater(t, initialPos, int64(0))

	reader, _, vals := newRecordingCounterPair(t, counterID, recordingPosCounterTypeId, recordingID, initialPos)

	var afterOfferPos int64
	svc := &fakeSnapshotService{
		offer: func(p *aeron.Publication) {
			payload := atomic.MakeBuffer(make([]byte, 256))
			pos := p.Offer(payload, 0, payload.Capacity(), nil)
			require.Greater(t, pos, initialPos)
			afterOfferPos = p.Position()
		},
	}

	stepCh := make(chan struct{})
	steppedCh := make(chan struct{})
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	t.Cleanup(func() {
		close(stopCh)
		<-doneCh
	})

	go func() {
		defer close(doneCh)
		// Step 1 advances partially; step 2 reaches pub.Position() written by OnTakeSnapshot.
		for step := 0; step < 2; step++ {
			select {
			case <-stepCh:
			case <-stopCh:
				return
			}
			nextPos := initialPos + 64
			if step == 1 {
				nextPos = afterOfferPos
			}
			vals.PutInt64Ordered(counterID*counters.CounterLength, nextPos)
			select {
			case steppedCh <- struct{}{}:
			case <-stopCh:
				return
			}
		}
	}()

	idleCalls := 0
	idle := idlerFunc(func(int) {
		idleCalls++
		select {
		case stepCh <- struct{}{}:
		case <-doneCh:
			runtime.Gosched()
			return
		}
		select {
		case <-steppedCh:
		case <-doneCh:
		}
	})

	err = runWithHangDetector(t, "completeServiceSnapshot hung waiting for service snapshot bytes", func() error {
		return completeServiceSnapshot(svc, pub, reader, counterID, recordingID, idle, func() error {
			return nil
		})
	})
	require.NoError(t, err)
	assert.Equal(t, 1, svc.calls)
	assert.Greater(t, afterOfferPos, initialPos)
	assert.Equal(t, pub.Position(), reader.GetCounterValue(counterID), "must not return until counter catches up to post-OnTakeSnapshot pub.Position()")
	assert.Equal(t, 2, idleCalls)
}

func TestCompleteServiceSnapshot_ReturnsErrorFromArchiveCheckBeforeAwait(t *testing.T) {
	const (
		counterID   = int32(0)
		recordingID = int64(17)
	)
	lb, err := logbuffer.NewTestingLogbuffer()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, logbuffer.RemoveTestingLogbufferFile()) })

	pub := aeron.NewTestingPublication(lb, 4096, 1<<30)
	var afterOfferPos int64
	svc := &fakeSnapshotService{
		offer: func(p *aeron.Publication) {
			payload := atomic.MakeBuffer(make([]byte, 128))
			require.Greater(t, p.Offer(payload, 0, payload.Capacity(), nil), int64(0))
			afterOfferPos = p.Position()
		},
	}

	// Counter starts at a large value so even if the pre-await error check is ignored,
	// awaitRecordingComplete returns nil immediately instead of hanging.
	reader, _, _ := newRecordingCounterPair(t, counterID, recordingPosCounterTypeId, recordingID, 1<<20)

	archiveErr := errors.New("archive error before await")
	checks := 0
	err = runWithHangDetector(t, "completeServiceSnapshot hung on pre-await archive error", func() error {
		return completeServiceSnapshot(svc, pub, reader, counterID, recordingID, idlestrategy.Yielding{}, func() error {
			checks++
			if checks == 1 {
				return archiveErr
			}
			return nil
		})
	})
	require.ErrorIs(t, err, archiveErr)
	assert.Equal(t, 1, svc.calls)
	assert.Greater(t, afterOfferPos, int64(0))
	assert.Equal(t, 1, checks)
}

func TestAwaitRecordingComplete_WaitsUntilCounterReachesPosition(t *testing.T) {
	t.Parallel()
	const (
		counterID   = int32(0)
		recordingID = int64(17)
		position    = int64(256 * 1024) // larger than a 128k IPC term
	)
	reader, _, vals := newRecordingCounterPair(t, counterID, recordingPosCounterTypeId, recordingID, 0)

	stepCh := make(chan struct{})
	steppedCh := make(chan struct{})
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	t.Cleanup(func() {
		close(stopCh)
		<-doneCh
	})

	go func() {
		defer close(doneCh)
		for _, v := range []int64{64 * 1024, 128 * 1024, 192 * 1024, position} {
			select {
			case <-stepCh:
			case <-stopCh:
				return
			}
			vals.PutInt64Ordered(counterID*counters.CounterLength, v)
			select {
			case steppedCh <- struct{}{}:
			case <-stopCh:
				return
			}
		}
	}()

	idleCalls := 0
	idle := idlerFunc(func(int) {
		idleCalls++
		select {
		case stepCh <- struct{}{}:
		case <-doneCh:
			runtime.Gosched()
			return
		}
		select {
		case <-steppedCh:
		case <-doneCh:
		}
	})

	errChecks := 0
	err := runWithHangDetector(t, "awaitRecordingComplete hung waiting for counter to reach position", func() error {
		return awaitRecordingComplete(reader, counterID, recordingID, position, idle, func() error {
			errChecks++
			return nil
		})
	})
	require.NoError(t, err)
	assert.Equal(t, position, reader.GetCounterValue(counterID), "recording position must equal publication position on return")
	assert.Equal(t, 4, idleCalls)
	assert.Equal(t, 4, errChecks)
}

func TestAwaitRecordingComplete_ReturnsErrorWhenRecordingStops(t *testing.T) {
	t.Parallel()
	const (
		counterID   = int32(0)
		recordingID = int64(17)
		position    = int64(1024)
	)

	tests := []struct {
		name   string
		mutate func(meta *atomic.Buffer)
	}{
		{
			name: "counter reclaimed",
			mutate: func(meta *atomic.Buffer) {
				meta.PutInt32Ordered(counterID*counters.MetadataLength, counters.RecordReclaimed)
			},
		},
		{
			name: "counter re-allocated to another recordingId",
			mutate: func(meta *atomic.Buffer) {
				meta.PutInt64(counterID*counters.MetadataLength+counters.KeyOffset, recordingID+1)
			},
		},
		{
			name: "counter re-allocated to another counter type",
			mutate: func(meta *atomic.Buffer) {
				meta.PutInt32(counterID*counters.MetadataLength+counters.TypeIdOffset, commitPosCounterTypeId)
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			reader, meta, _ := newRecordingCounterPair(t, counterID, recordingPosCounterTypeId, recordingID, 0)

			stepCh := make(chan struct{})
			steppedCh := make(chan struct{})
			stopCh := make(chan struct{})
			doneCh := make(chan struct{})
			t.Cleanup(func() {
				close(stopCh)
				<-doneCh
			})

			go func() {
				defer close(doneCh)
				select {
				case <-stepCh:
				case <-stopCh:
					return
				}
				tt.mutate(meta)
				select {
				case steppedCh <- struct{}{}:
				case <-stopCh:
					return
				}
			}()

			polls := 0
			idle := idlerFunc(func(int) {
				polls++
				select {
				case stepCh <- struct{}{}:
				case <-doneCh:
					runtime.Gosched()
					return
				}
				select {
				case <-steppedCh:
				case <-doneCh:
				}
			})

			err := runWithHangDetector(t, "awaitRecordingComplete hung after recording stopped", func() error {
				return awaitRecordingComplete(reader, counterID, recordingID, position, idle, func() error {
					if polls > 1 {
						return errors.New("kept waiting after recording stopped")
					}
					return nil
				})
			})
			require.Error(t, err)
			assert.ErrorContains(t, err, "recording stopped unexpectedly")
		})
	}
}

func TestAwaitRecordingComplete_ReturnsErrorOnArchiveErrorResponse(t *testing.T) {
	t.Parallel()
	const (
		counterID   = int32(0)
		recordingID = int64(17)
		position    = int64(1024)
	)
	reader, _, _ := newRecordingCounterPair(t, counterID, recordingPosCounterTypeId, recordingID, 0)

	archiveErr := errors.New("archive control error")
	calls := 0
	err := runWithHangDetector(t, "awaitRecordingComplete hung when Archive returned an error", func() error {
		return awaitRecordingComplete(reader, counterID, recordingID, position, idlestrategy.Yielding{}, func() error {
			calls++
			if calls == 2 {
				return archiveErr
			}
			return nil
		})
	})
	require.ErrorIs(t, err, archiveErr)
	assert.Equal(t, 2, calls)
}

func TestAwaitRecordingComplete_SmallSnapshotDoesNotWait(t *testing.T) {
	t.Parallel()
	const (
		counterID   = int32(0)
		recordingID = int64(17)
		position    = int64(64)
	)
	reader, _, _ := newRecordingCounterPair(t, counterID, recordingPosCounterTypeId, recordingID, position)

	idleCalls := 0
	idle := idlerFunc(func(int) {
		idleCalls++
	})

	err := runWithHangDetector(t, "awaitRecordingComplete hung on small snapshot", func() error {
		return awaitRecordingComplete(reader, counterID, recordingID, position, idle, func() error {
			return fmt.Errorf("unexpectedly polled after reaching position (idleCalls=%d)", idleCalls)
		})
	})
	require.NoError(t, err)
	assert.Zero(t, idleCalls, "small snapshot already at position must not idle")
}

func TestServiceErrorCounterMetadata(t *testing.T) {
	t.Parallel()
	key, label := serviceErrorCounterMetadata(7, 3)
	require.Equal(t, int32(8), key.Capacity())
	assert.Equal(t, int32(7), key.GetInt32(0))
	assert.Equal(t, int32(3), key.GetInt32(4))
	assert.Equal(t, "Cluster Container Errors - clusterId=7 serviceId=3", string(label.GetBytesArray(0, label.Capacity())))
}
