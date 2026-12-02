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

func TestAtomicCounterCompareAndSet(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		initial    int64
		expected   int64
		update     int64
		wantSwap   bool
		wantResult int64
	}{
		{"expected matches", 1, 1, 4, true, 4},
		{"expected differs", 2, 1, 4, false, 2},
		{"update equals expected", 1, 1, 1, true, 1},
		{"zero value counter", 0, 0, 9, true, 9},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			meta := atomic.MakeBuffer(make([]byte, 2*int(MetadataLength)))
			vals := atomic.MakeBuffer(make([]byte, 2*int(CounterLength)))
			meta.PutInt32Ordered(0, RecordAllocated)
			reader := NewReader(vals, meta)
			ac, err := NewAtomicCounter(reader, 0)
			require.NoError(t, err)
			ac.Set(tt.initial)

			assert.Equal(t, tt.wantSwap, ac.CompareAndSet(tt.expected, tt.update))
			assert.Equal(t, tt.wantResult, vals.GetInt64Volatile(0), "value read from the raw buffer")
		})
	}
}

func TestReaderCompareAndSetCounterValueIgnoresIdsOutOfRange(t *testing.T) {
	t.Parallel()
	meta := atomic.MakeBuffer(make([]byte, 3*int(MetadataLength)))
	vals := atomic.MakeBuffer(make([]byte, 3*int(CounterLength)))
	reader := NewReader(vals, meta) // maxCounterID is 2: ids 0 and 1 are in range
	for _, id := range []int32{-1, 2, 3} {
		assert.False(t, reader.CompareAndSetCounterValue(id, 0, 7), "id %d", id)
	}
	for i := int32(0); i < 3; i++ {
		assert.Zero(t, vals.GetInt64Volatile(i*CounterLength), "record %d untouched", i)
	}
	assert.True(t, reader.CompareAndSetCounterValue(1, 0, 7))
	assert.EqualValues(t, 7, vals.GetInt64Volatile(CounterLength))
}
