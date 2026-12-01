package aeron

import (
	"fmt"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/aeron/util"
)

// NewTestingPublication wraps a log buffer made by logbuffer.NewTestingLogbuffer in a Publication that is never
// attached to a driver, with its position limit set to limit. It lets tests in other packages (cluster, archive)
// drive Offer without a media driver.
func NewTestingPublication(lb *logbuffer.LogBuffers, mtu int32, limit int64) *Publication {
	lb.Meta().MTULen.Set(mtu)
	pub := NewPublication(lb)
	pub.channel = "aeron:ipc"
	pub.pubLimit = NewPosition(atomic.MakeBuffer(make([]byte, 256)), 0)
	pub.pubLimit.set(limit)
	return pub
}

// ReadOfferedFrames returns the payload of every frame in the first term of lb, in offer order. It walks the term
// using the frame length and alignment written by the term appender, so tests can inspect what a Publication
// offered without a media driver. A zero frame length marks the end of the written frames. It only reads partition 0
// and returns a padding frame's bytes as payload (it does not check the frame type).
func ReadOfferedFrames(lb *logbuffer.LogBuffers) ([][]byte, error) {
	term := lb.Buffer(0)
	capacity := term.Capacity()
	var frames [][]byte
	for offset := int32(0); offset+logbuffer.DataFrameHeader.Length <= capacity; {
		frameLength := logbuffer.GetFrameLength(term, offset)
		if frameLength == 0 {
			return frames, nil
		}
		if frameLength < logbuffer.DataFrameHeader.Length || offset+frameLength > capacity {
			return nil, fmt.Errorf("invalid frame length %d at term offset %d (term capacity %d)", frameLength, offset, capacity)
		}
		payload := make([]byte, frameLength-logbuffer.DataFrameHeader.Length)
		term.GetBytes(offset+logbuffer.DataFrameHeader.Length, payload)
		frames = append(frames, payload)
		offset += util.AlignInt32(frameLength, logbuffer.FrameAlignment)
	}
	return frames, nil
}
