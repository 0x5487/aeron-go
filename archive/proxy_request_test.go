package archive

import (
	"bytes"
	"io"
	"testing"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/archive/codecs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// The proxy's control session ID is fixed; every value passed to a request is different from it and from
	// every other same-typed value in that request, so swapping any two arguments changes the offered bytes.
	testControlSessionID int64 = 11
	testChannelA               = "aeron:udp?endpoint=localhost:20111"
	testChannelB               = "aeron:udp?endpoint=localhost:20112"
	testChannelC               = "aeron:udp?endpoint=localhost:20113"
	testCredentials            = "\xd1\xd2\xd3"
)

type archiveRequest interface {
	Decode(*codecs.SbeGoMarshaller, io.Reader, uint16, uint16, bool) error
	SbeBlockLength() uint16
	SbeTemplateId() uint16
	SbeSchemaId() uint16
	SbeSchemaVersion() uint16
}

// newProxyForRequestTest builds a Proxy that offers into a testing log buffer, and returns a function that reads
// back the single offered frame's payload. The testing log buffer has a fixed file name, so these subtests must not
// run in parallel with each other or with other users of that file in this package.
func newProxyForRequestTest(t *testing.T) (*Proxy, func() []byte) {
	t.Helper()
	lb, err := logbuffer.NewTestingLogbuffer()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, logbuffer.RemoveTestingLogbufferFile()) })

	pub := aeron.NewTestingPublication(lb, 4096, 1<<30)
	proxy := &Proxy{
		Publication: pub,
		archive:     &Archive{Options: DefaultOptions(), SessionID: testControlSessionID},
		marshaller:  codecs.NewSbeGoMarshaller(),
	}
	readPayload := func() []byte {
		t.Helper()
		frames, err := aeron.ReadOfferedFrames(lb)
		require.NoError(t, err)
		require.Len(t, frames, 1)
		return frames[0]
	}
	return proxy, readPayload
}

// decodeArchiveRequest decodes the SBE header and body from the bytes actually offered to the publication. Every
// header field is checked against the codec that the proxy is expected to have used.
func decodeArchiveRequest(t *testing.T, payload []byte, request archiveRequest) {
	t.Helper()
	marshaller := codecs.NewSbeGoMarshaller()
	reader := bytes.NewReader(payload)
	var header codecs.MessageHeader
	require.NoError(t, header.Decode(marshaller, reader, 0))
	assert.Equal(t, request.SbeBlockLength(), header.BlockLength, "header BlockLength")
	assert.Equal(t, request.SbeTemplateId(), header.TemplateId, "header TemplateId")
	assert.Equal(t, request.SbeSchemaId(), header.SchemaId, "header SchemaId")
	assert.Equal(t, request.SbeSchemaVersion(), header.Version, "header Version")
	require.NoError(t, request.Decode(marshaller, reader, header.Version, header.BlockLength, false))
}

func TestProxyConnectRequest(t *testing.T) {
	tests := []struct {
		name            string
		correlationID   int64
		responseStream  int32
		responseChannel string
	}{
		{"distinct fields", 101, 202, testChannelA},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.ConnectRequest(tt.correlationID, tt.responseStream, tt.responseChannel))
			var got codecs.ConnectRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, codecs.SemanticVersion(), got.Version, "Version")
			assert.Equal(t, tt.responseStream, got.ResponseStreamId, "ResponseStreamId")
			assert.Equal(t, []byte(tt.responseChannel), got.ResponseChannel, "ResponseChannel")
		})
	}
}

func TestProxyCloseSessionRequest(t *testing.T) {
	tests := []struct {
		name string
	}{
		{"control session id"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.CloseSessionRequest())
			var got codecs.CloseSessionRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
		})
	}
}

func TestProxyStartRecordingRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		stream        int32
		isLocal       bool
		autoStop      bool
		channel       string
	}{
		{"distinct fields", 101, 202, false, true, testChannelA},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.StartRecordingRequest(tt.correlationID, tt.stream, tt.isLocal, tt.autoStop, tt.channel))
			var got codecs.StartRecordingRequest2
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.stream, got.StreamId, "StreamId")
			assert.Equal(t, codecs.SourceLocation.REMOTE, got.SourceLocation, "SourceLocation")
			assert.Equal(t, codecs.BooleanType.TRUE, got.AutoStop, "AutoStop")
			assert.Equal(t, []byte(tt.channel), got.Channel, "Channel")
		})
	}
}

func TestProxyStopRecordingRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		stream        int32
		channel       string
	}{
		{"distinct fields", 101, 202, testChannelA},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.StopRecordingRequest(tt.correlationID, tt.stream, tt.channel))
			var got codecs.StopRecordingRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.stream, got.StreamId, "StreamId")
			assert.Equal(t, []byte(tt.channel), got.Channel, "Channel")
		})
	}
}

func TestProxyReplayRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		recordingID   int64
		position      int64
		length        int64
		replayChannel string
		replayStream  int32
	}{
		{"distinct fields", 101, 202, 303, 404, testChannelA, 505},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.ReplayRequest(tt.correlationID, tt.recordingID, tt.position, tt.length, tt.replayChannel, tt.replayStream))
			var got codecs.ReplayRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
			assert.Equal(t, tt.position, got.Position, "Position")
			assert.Equal(t, tt.length, got.Length, "Length")
			assert.Equal(t, tt.replayStream, got.ReplayStreamId, "ReplayStreamId")
			assert.Equal(t, []byte(tt.replayChannel), got.ReplayChannel, "ReplayChannel")
		})
	}
}

func TestProxyStopReplayRequest(t *testing.T) {
	tests := []struct {
		name            string
		correlationID   int64
		replaySessionID int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.StopReplayRequest(tt.correlationID, tt.replaySessionID))
			var got codecs.StopReplayRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.replaySessionID, got.ReplaySessionId, "ReplaySessionId")
		})
	}
}

func TestProxyListRecordingsRequest(t *testing.T) {
	tests := []struct {
		name            string
		correlationID   int64
		fromRecordingID int64
		recordCount     int32
	}{
		{"distinct fields", 101, 202, 303},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.ListRecordingsRequest(tt.correlationID, tt.fromRecordingID, tt.recordCount))
			var got codecs.ListRecordingsRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.fromRecordingID, got.FromRecordingId, "FromRecordingId")
			assert.Equal(t, tt.recordCount, got.RecordCount, "RecordCount")
		})
	}
}

func TestProxyListRecordingsForUriRequest(t *testing.T) {
	tests := []struct {
		name            string
		correlationID   int64
		fromRecordingID int64
		recordCount     int32
		stream          int32
		channel         string
	}{
		{"distinct fields", 101, 202, 303, 404, testChannelA},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.ListRecordingsForUriRequest(tt.correlationID, tt.fromRecordingID, tt.recordCount, tt.stream, tt.channel))
			var got codecs.ListRecordingsForUriRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.fromRecordingID, got.FromRecordingId, "FromRecordingId")
			assert.Equal(t, tt.recordCount, got.RecordCount, "RecordCount")
			assert.Equal(t, tt.stream, got.StreamId, "StreamId")
			assert.Equal(t, []byte(tt.channel), got.Channel, "Channel")
		})
	}
}

func TestProxyListRecordingRequest(t *testing.T) {
	tests := []struct {
		name            string
		correlationID   int64
		fromRecordingID int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.ListRecordingRequest(tt.correlationID, tt.fromRecordingID))
			var got codecs.ListRecordingRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.fromRecordingID, got.RecordingId, "RecordingId")
		})
	}
}

func TestProxyExtendRecordingRequest(t *testing.T) {
	tests := []struct {
		name           string
		correlationID  int64
		recordingID    int64
		stream         int32
		sourceLocation codecs.SourceLocationEnum
		autoStop       bool
		channel        string
	}{
		{"distinct fields", 101, 202, 303, codecs.SourceLocation.LOCAL, true, testChannelA},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.ExtendRecordingRequest(tt.correlationID, tt.recordingID, tt.stream, tt.sourceLocation, tt.autoStop, tt.channel))
			var got codecs.ExtendRecordingRequest2
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
			assert.Equal(t, tt.stream, got.StreamId, "StreamId")
			assert.Equal(t, tt.sourceLocation, got.SourceLocation, "SourceLocation")
			assert.Equal(t, codecs.BooleanType.TRUE, got.AutoStop, "AutoStop")
			assert.Equal(t, []byte(tt.channel), got.Channel, "Channel")
		})
	}
}

func TestProxyRecordingPositionRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		recordingID   int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.RecordingPositionRequest(tt.correlationID, tt.recordingID))
			var got codecs.RecordingPositionRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
		})
	}
}

func TestProxyTruncateRecordingRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		recordingID   int64
		position      int64
	}{
		{"distinct fields", 101, 202, 303},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.TruncateRecordingRequest(tt.correlationID, tt.recordingID, tt.position))
			var got codecs.TruncateRecordingRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
			assert.Equal(t, tt.position, got.Position, "Position")
		})
	}
}

func TestProxyStopRecordingSubscriptionRequest(t *testing.T) {
	tests := []struct {
		name           string
		correlationID  int64
		subscriptionID int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.StopRecordingSubscriptionRequest(tt.correlationID, tt.subscriptionID))
			var got codecs.StopRecordingSubscriptionRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.subscriptionID, got.SubscriptionId, "SubscriptionId")
		})
	}
}

func TestProxyStopRecordingByIdentityRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		recordingID   int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.StopRecordingByIdentityRequest(tt.correlationID, tt.recordingID))
			var got codecs.StopRecordingByIdentityRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
		})
	}
}

func TestProxyStopPositionRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		recordingID   int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.StopPositionRequest(tt.correlationID, tt.recordingID))
			var got codecs.StopPositionRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
		})
	}
}

func TestProxyFindLastMatchingRecordingRequest(t *testing.T) {
	tests := []struct {
		name           string
		correlationID  int64
		minRecordingID int64
		sessionID      int32
		stream         int32
		channel        string
	}{
		{"distinct fields", 101, 202, 303, 404, testChannelA},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.FindLastMatchingRecordingRequest(tt.correlationID, tt.minRecordingID, tt.sessionID, tt.stream, tt.channel))
			var got codecs.FindLastMatchingRecordingRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.minRecordingID, got.MinRecordingId, "MinRecordingId")
			assert.Equal(t, tt.sessionID, got.SessionId, "SessionId")
			assert.Equal(t, tt.stream, got.StreamId, "StreamId")
			assert.Equal(t, []byte(tt.channel), got.Channel, "Channel")
		})
	}
}

func TestProxyListRecordingSubscriptionsRequest(t *testing.T) {
	tests := []struct {
		name              string
		correlationID     int64
		pseudoIndex       int32
		subscriptionCount int32
		applyStreamID     bool
		stream            int32
		channel           string
	}{
		{"distinct fields", 101, 202, 303, true, 404, testChannelA},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.ListRecordingSubscriptionsRequest(tt.correlationID, tt.pseudoIndex, tt.subscriptionCount, tt.applyStreamID, tt.stream, tt.channel))
			var got codecs.ListRecordingSubscriptionsRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.pseudoIndex, got.PseudoIndex, "PseudoIndex")
			assert.Equal(t, tt.subscriptionCount, got.SubscriptionCount, "SubscriptionCount")
			assert.Equal(t, codecs.BooleanType.TRUE, got.ApplyStreamId, "ApplyStreamId")
			assert.Equal(t, tt.stream, got.StreamId, "StreamId")
			assert.Equal(t, []byte(tt.channel), got.Channel, "Channel")
		})
	}
}

func TestProxyBoundedReplayRequest(t *testing.T) {
	tests := []struct {
		name           string
		correlationID  int64
		recordingID    int64
		position       int64
		length         int64
		limitCounterID int32
		replayStream   int32
		replayChannel  string
	}{
		{"distinct fields", 101, 202, 303, 404, 505, 606, testChannelA},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.BoundedReplayRequest(tt.correlationID, tt.recordingID, tt.position, tt.length, tt.limitCounterID, tt.replayStream, tt.replayChannel))
			var got codecs.BoundedReplayRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
			assert.Equal(t, tt.position, got.Position, "Position")
			assert.Equal(t, tt.length, got.Length, "Length")
			assert.Equal(t, tt.limitCounterID, got.LimitCounterId, "LimitCounterId")
			assert.Equal(t, tt.replayStream, got.ReplayStreamId, "ReplayStreamId")
			assert.Equal(t, []byte(tt.replayChannel), got.ReplayChannel, "ReplayChannel")
		})
	}
}

func TestProxyStopAllReplaysRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		recordingID   int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.StopAllReplaysRequest(tt.correlationID, tt.recordingID))
			var got codecs.StopAllReplaysRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
		})
	}
}

func TestProxyCatalogHeaderRequest(t *testing.T) {
	tests := []struct {
		name            string
		version         int32
		length          int32
		nextRecordingID int64
		alignment       int32
	}{
		{"distinct fields", 101, 202, 303, 404},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.CatalogHeaderRequest(tt.version, tt.length, tt.nextRecordingID, tt.alignment))
			var got codecs.CatalogHeader
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, tt.version, got.Version, "Version")
			assert.Equal(t, tt.length, got.Length, "Length")
			assert.Equal(t, tt.nextRecordingID, got.NextRecordingId, "NextRecordingId")
			assert.Equal(t, tt.alignment, got.Alignment, "Alignment")
			assert.Equal(t, int8(0), got.Reserved, "Reserved")
		})
	}
}

func TestProxyReplicateRequest(t *testing.T) {
	tests := []struct {
		name             string
		correlationID    int64
		srcRecordingID   int64
		dstRecordingID   int64
		srcControlStream int32
		srcControlChanel string
		liveDestination  string
	}{
		{"distinct fields", 101, 202, 303, 404, testChannelA, testChannelB},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.ReplicateRequest(tt.correlationID, tt.srcRecordingID, tt.dstRecordingID, tt.srcControlStream, tt.srcControlChanel, tt.liveDestination))
			var got codecs.ReplicateRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.srcRecordingID, got.SrcRecordingId, "SrcRecordingId")
			assert.Equal(t, tt.dstRecordingID, got.DstRecordingId, "DstRecordingId")
			assert.Equal(t, tt.srcControlStream, got.SrcControlStreamId, "SrcControlStreamId")
			assert.Equal(t, []byte(tt.srcControlChanel), got.SrcControlChannel, "SrcControlChannel")
			assert.Equal(t, []byte(tt.liveDestination), got.LiveDestination, "LiveDestination")
		})
	}
}

func TestProxyReplicateRequest2(t *testing.T) {
	tests := []struct {
		name             string
		correlationID    int64
		srcRecordingID   int64
		dstRecordingID   int64
		stopPosition     int64
		channelTagID     int64
		srcControlStream int32
		srcControlChanel string
		liveDestination  string
		replicationChnel string
	}{
		{"distinct fields", 101, 202, 303, 404, 505, 606, testChannelA, testChannelB, testChannelC},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.ReplicateRequest2(tt.correlationID, tt.srcRecordingID, tt.dstRecordingID, tt.stopPosition, tt.channelTagID, tt.srcControlStream, tt.srcControlChanel, tt.liveDestination, tt.replicationChnel))
			var got codecs.ReplicateRequest2
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.srcRecordingID, got.SrcRecordingId, "SrcRecordingId")
			assert.Equal(t, tt.dstRecordingID, got.DstRecordingId, "DstRecordingId")
			assert.Equal(t, tt.stopPosition, got.StopPosition, "StopPosition")
			assert.Equal(t, tt.channelTagID, got.ChannelTagId, "ChannelTagId")
			// The proxy has no subscription-tag argument; the encoder leaves this field at zero.
			assert.Equal(t, int64(0), got.SubscriptionTagId, "SubscriptionTagId")
			assert.Equal(t, tt.srcControlStream, got.SrcControlStreamId, "SrcControlStreamId")
			assert.Equal(t, []byte(tt.srcControlChanel), got.SrcControlChannel, "SrcControlChannel")
			assert.Equal(t, []byte(tt.liveDestination), got.LiveDestination, "LiveDestination")
			assert.Equal(t, []byte(tt.replicationChnel), got.ReplicationChannel, "ReplicationChannel")
		})
	}
}

func TestProxyStopReplicationRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		replicationID int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.StopReplicationRequest(tt.correlationID, tt.replicationID))
			var got codecs.StopReplicationRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.replicationID, got.ReplicationId, "ReplicationId")
		})
	}
}

func TestProxyStartPositionRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		recordingID   int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.StartPositionRequest(tt.correlationID, tt.recordingID))
			var got codecs.StartPositionRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
		})
	}
}

func TestProxyDetachSegmentsRequest(t *testing.T) {
	tests := []struct {
		name             string
		correlationID    int64
		recordingID      int64
		newStartPosition int64
	}{
		{"distinct fields", 101, 202, 303},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.DetachSegmentsRequest(tt.correlationID, tt.recordingID, tt.newStartPosition))
			var got codecs.DetachSegmentsRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
			assert.Equal(t, tt.newStartPosition, got.NewStartPosition, "NewStartPosition")
		})
	}
}

func TestProxyDeleteDetachedSegmentsRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		recordingID   int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.DeleteDetachedSegmentsRequest(tt.correlationID, tt.recordingID))
			var got codecs.DeleteDetachedSegmentsRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
		})
	}
}

func TestProxyPurgeSegmentsRequest(t *testing.T) {
	tests := []struct {
		name             string
		correlationID    int64
		recordingID      int64
		newStartPosition int64
	}{
		{"distinct fields", 101, 202, 303},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.PurgeSegmentsRequest(tt.correlationID, tt.recordingID, tt.newStartPosition))
			var got codecs.PurgeSegmentsRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
			assert.Equal(t, tt.newStartPosition, got.NewStartPosition, "NewStartPosition")
		})
	}
}

func TestProxyAttachSegmentsRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		recordingID   int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.AttachSegmentsRequest(tt.correlationID, tt.recordingID))
			var got codecs.AttachSegmentsRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.recordingID, got.RecordingId, "RecordingId")
		})
	}
}

func TestProxyMigrateSegmentsRequest(t *testing.T) {
	tests := []struct {
		name           string
		correlationID  int64
		srcRecordingID int64
		dstRecordingID int64
	}{
		{"distinct fields", 101, 202, 303},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.MigrateSegmentsRequest(tt.correlationID, tt.srcRecordingID, tt.dstRecordingID))
			var got codecs.MigrateSegmentsRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.srcRecordingID, got.SrcRecordingId, "SrcRecordingId")
			assert.Equal(t, tt.dstRecordingID, got.DstRecordingId, "DstRecordingId")
		})
	}
}

func TestProxyAuthConnectRequest(t *testing.T) {
	tests := []struct {
		name               string
		correlationID      int64
		responseStream     int32
		responseChannel    string
		encodedCredentials []uint8
	}{
		{"distinct fields", 101, 202, testChannelA, []uint8(testCredentials)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.AuthConnectRequest(tt.correlationID, tt.responseStream, tt.responseChannel, tt.encodedCredentials))
			var got codecs.AuthConnectRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, codecs.SemanticVersion(), got.Version, "Version")
			assert.Equal(t, tt.responseStream, got.ResponseStreamId, "ResponseStreamId")
			assert.Equal(t, []byte(tt.responseChannel), got.ResponseChannel, "ResponseChannel")
			assert.Equal(t, tt.encodedCredentials, got.EncodedCredentials, "EncodedCredentials")
		})
	}
}

func TestProxyChallengeResponse(t *testing.T) {
	tests := []struct {
		name               string
		correlationID      int64
		encodedCredentials []uint8
	}{
		{"distinct fields", 101, []uint8(testCredentials)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.ChallengeResponse(tt.correlationID, tt.encodedCredentials))
			var got codecs.ChallengeResponse
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.encodedCredentials, got.EncodedCredentials, "EncodedCredentials")
		})
	}
}

func TestProxyKeepAliveRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
	}{
		{"distinct fields", 101},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.KeepAliveRequest(tt.correlationID))
			var got codecs.KeepAliveRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
		})
	}
}

func TestProxyTaggedReplicateRequest(t *testing.T) {
	tests := []struct {
		name             string
		correlationID    int64
		srcRecordingID   int64
		dstRecordingID   int64
		channelTagID     int64
		subscriptionTag  int64
		srcControlStream int32
		srcControlChanel string
		liveDestination  string
	}{
		{"distinct fields", 101, 202, 303, 404, 505, 606, testChannelA, testChannelB},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.TaggedReplicateRequest(tt.correlationID, tt.srcRecordingID, tt.dstRecordingID, tt.channelTagID, tt.subscriptionTag, tt.srcControlStream, tt.srcControlChanel, tt.liveDestination))
			var got codecs.TaggedReplicateRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.srcRecordingID, got.SrcRecordingId, "SrcRecordingId")
			assert.Equal(t, tt.dstRecordingID, got.DstRecordingId, "DstRecordingId")
			assert.Equal(t, tt.channelTagID, got.ChannelTagId, "ChannelTagId")
			assert.Equal(t, tt.subscriptionTag, got.SubscriptionTagId, "SubscriptionTagId")
			assert.Equal(t, tt.srcControlStream, got.SrcControlStreamId, "SrcControlStreamId")
			assert.Equal(t, []byte(tt.srcControlChanel), got.SrcControlChannel, "SrcControlChannel")
			assert.Equal(t, []byte(tt.liveDestination), got.LiveDestination, "LiveDestination")
		})
	}
}

func TestProxyPurgeRecordingRequest(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		replaySession int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			require.NoError(t, proxy.PurgeRecordingRequest(tt.correlationID, tt.replaySession))
			var got codecs.PurgeRecordingRequest
			decodeArchiveRequest(t, payload(), &got)
			assert.Equal(t, testControlSessionID, got.ControlSessionId, "ControlSessionId")
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.replaySession, got.RecordingId, "RecordingId")
		})
	}
}

// TestProxyOffer covers the raw send path used by every request above: the bytes at offset..offset+length are the
// only bytes that may reach the publication. Offset and length are both int32, so swapping them must be detected.
func TestProxyOffer(t *testing.T) {
	tests := []struct {
		name   string
		offset int32
		length int32
		want   []byte
	}{
		{"distinct offset and length", 3, 5, []byte{0xee, 0x11, 0x22, 0x33, 0x44}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForRequestTest(t)
			src := []byte{0xaa, 0xbb, 0xcc, 0xee, 0x11, 0x22, 0x33, 0x44, 0x55, 0xdd}
			result := proxy.Offer(atomic.MakeBuffer(src), tt.offset, tt.length, nil)
			assert.Greater(t, result, int64(0))
			assert.Equal(t, tt.want, payload())
		})
	}
}
