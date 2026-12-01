package counters

import (
	"testing"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAtomicCounterGetAndAddAndIncrement(t *testing.T) {
	t.Parallel()
	meta := atomic.MakeBuffer(make([]byte, 2*int(MetadataLength)))
	vals := atomic.MakeBuffer(make([]byte, 2*int(CounterLength)))
	meta.PutInt32Ordered(0, RecordAllocated)
	reader := NewReader(vals, meta)

	ac, err := NewAtomicCounter(reader, 0)
	require.NoError(t, err)
	assert.EqualValues(t, 0, ac.Get())

	assert.EqualValues(t, 0, ac.Increment())
	assert.EqualValues(t, 1, ac.Get())
	assert.EqualValues(t, 1, ac.GetAndAdd(5))
	assert.EqualValues(t, 6, ac.Get())
}
