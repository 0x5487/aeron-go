package aeron

import (
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/broadcast"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/stretchr/testify/require"
)

// stackHeaderIdler records the header line of the calling goroutine's stack (it carries ", locked to thread" while
// the goroutine is locked to its OS thread) and stops the conductor.
type stackHeaderIdler struct {
	cc     *ClientConductor
	header chan string
}

func (i *stackHeaderIdler) Idle(int) {
	buf := make([]byte, 256)
	buf = buf[:runtime.Stack(buf, false)]
	header, _, _ := strings.Cut(string(buf), "\n")
	i.cc.running.Set(false)
	select {
	case i.header <- header:
	default:
	}
}

// A conductor sleeps in its idle strategy; a goroutine locked to an OS thread makes the runtime hand its thread off
// and wake it on every park, so the conductor must not lock its thread.
func TestConductorDoesNotLockItsOSThread(t *testing.T) {
	t.Parallel()
	driverProxy := new(MockDriverProxy)
	driverProxy.On("NextCorrelationID").Return(int64(123))

	meta := counters.InitAndWrapMetaData(atomic.MakeBuffer(make([]byte, 256*1024)), 0, 0, 0, 24*1024, 24*1024, 0)
	receiver, err := broadcast.NewReceiver(atomic.MakeBuffer(make([]byte, 4096+128)))
	require.NoError(t, err)

	var cc ClientConductor
	cc.Init(driverProxy, broadcast.NewCopyReceiver(receiver), time.Minute, time.Minute, time.Minute, time.Minute, meta)

	idler := &stackHeaderIdler{cc: &cc, header: make(chan string, 1)}
	cc.Start(idler)

	header := <-idler.header
	require.Contains(t, header, "goroutine ")
	require.NotContains(t, header, "locked to thread")
}
