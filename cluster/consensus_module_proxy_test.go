package cluster

import (
	"bytes"
	"io"
	"testing"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/cluster/codecs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type consensusRequest interface {
	Decode(*codecs.SbeGoMarshaller, io.Reader, uint16, uint16, bool) error
	SbeBlockLength() uint16
	SbeTemplateId() uint16
	SbeSchemaId() uint16
	SbeSchemaVersion() uint16
}

// newProxyForConsensusRequestTest builds a consensus module proxy whose offers land in a testing log buffer, and
// returns a function that reads back the single offered frame's payload. The testing log buffer has a fixed file
// name, so these subtests must not run in parallel with each other or with other users of that file in this package.
func newProxyForConsensusRequestTest(t *testing.T) (*consensusModuleProxy, func() []byte) {
	t.Helper()
	lb, err := logbuffer.NewTestingLogbuffer()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, logbuffer.RemoveTestingLogbufferFile()) })

	pub := aeron.NewTestingPublication(lb, 4096, 1<<30)
	proxy := newConsensusModuleProxy(&Options{}, pub)
	readPayload := func() []byte {
		t.Helper()
		frames, err := aeron.ReadOfferedFrames(lb)
		require.NoError(t, err)
		require.Len(t, frames, 1)
		return frames[0]
	}
	return proxy, readPayload
}

// decodeConsensusRequest decodes the SBE header and body from the bytes actually offered to the publication and
// checks every header field against the codec the proxy is expected to have used.
func decodeConsensusRequest(t *testing.T, payload []byte, request consensusRequest) {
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

func TestConsensusModuleProxyServiceAckRequest(t *testing.T) {
	tests := []struct {
		name        string
		logPosition int64
		timestamp   int64
		ackID       int64
		relevantID  int64
		serviceID   int32
	}{
		{"distinct fields", 101, 202, 303, 404, 505},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForConsensusRequestTest(t)
			proxy.serviceAckRequest(tt.logPosition, tt.timestamp, tt.ackID, tt.relevantID, tt.serviceID)
			var got codecs.ServiceAck
			decodeConsensusRequest(t, payload(), &got)
			assert.Equal(t, tt.logPosition, got.LogPosition, "LogPosition")
			assert.Equal(t, tt.timestamp, got.Timestamp, "Timestamp")
			assert.Equal(t, tt.ackID, got.AckId, "AckId")
			assert.Equal(t, tt.relevantID, got.RelevantId, "RelevantId")
			assert.Equal(t, tt.serviceID, got.ServiceId, "ServiceId")
		})
	}
}

func TestConsensusModuleProxyCloseSessionRequest(t *testing.T) {
	tests := []struct {
		name             string
		clusterSessionID int64
	}{
		{"distinct fields", 101},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForConsensusRequestTest(t)
			proxy.closeSessionRequest(tt.clusterSessionID)
			var got codecs.CloseSession
			decodeConsensusRequest(t, payload(), &got)
			assert.Equal(t, tt.clusterSessionID, got.ClusterSessionId, "ClusterSessionId")
		})
	}
}

func TestConsensusModuleProxyScheduleTimer(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
		deadline      int64
	}{
		{"distinct fields", 101, 202},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForConsensusRequestTest(t)
			assert.True(t, proxy.scheduleTimer(tt.correlationID, tt.deadline))
			var got codecs.ScheduleTimer
			decodeConsensusRequest(t, payload(), &got)
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
			assert.Equal(t, tt.deadline, got.Deadline, "Deadline")
		})
	}
}

func TestConsensusModuleProxyCancelTimer(t *testing.T) {
	tests := []struct {
		name          string
		correlationID int64
	}{
		{"distinct fields", 101},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForConsensusRequestTest(t)
			assert.True(t, proxy.cancelTimer(tt.correlationID))
			var got codecs.CancelTimer
			decodeConsensusRequest(t, payload(), &got)
			assert.Equal(t, tt.correlationID, got.CorrelationId, "CorrelationId")
		})
	}
}

// TestConsensusModuleProxyOffer2 covers the leader's session-message send path: both buffers contribute exactly the
// bytes at their offsets and lengths, in order. All four int32 positions and lengths are distinct, so swapping any
// pair changes the offered payload.
func TestConsensusModuleProxyOffer2(t *testing.T) {
	tests := []struct {
		name      string
		offsetOne int32
		lengthOne int32
		offsetTwo int32
		lengthTwo int32
		want      []byte
	}{
		{"distinct offsets and lengths", 2, 3, 5, 4, []byte{0x22, 0x33, 0x44, 0xf6, 0x07, 0x18, 0x29}},
	}
	first := []byte{0xa0, 0xb1, 0x22, 0x33, 0x44, 0xc5, 0xd6}
	second := []byte{0xe1, 0xf2, 0x03, 0x14, 0xe5, 0xf6, 0x07, 0x18, 0x29}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy, payload := newProxyForConsensusRequestTest(t)
			one := atomic.MakeBuffer(first)
			two := atomic.MakeBuffer(second)
			result := proxy.Offer2(one, tt.offsetOne, tt.lengthOne, two, tt.offsetTwo, tt.lengthTwo)
			assert.Greater(t, result, int64(0))
			assert.Equal(t, tt.want, payload())
		})
	}
}
