package rb

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/lirm/aeron-go/aeron/atomic"
)

func TestManyToOneInitChecksTheCapacity(t *testing.T) {
	const trailer = 768 // descriptor.trailerLength: CacheLineLength * 12

	tests := []struct {
		name     string
		dataSize int
		panics   string // empty: Init accepts the buffer
	}{
		{name: "1024", dataSize: 1024},
		{name: "2048", dataSize: 2048},
		{name: "1000 is not a power of two", dataSize: 1000,
			panics: "capacity must be a positive power of 2 + TRAILER_LENGTH: capacity=1768"},
		{name: "768 is not a power of two", dataSize: 768,
			panics: "capacity must be a positive power of 2 + TRAILER_LENGTH: capacity=1536"},
		{name: "1025 is not a power of two", dataSize: 1025,
			panics: "capacity must be a positive power of 2 + TRAILER_LENGTH: capacity=1793"},
		{name: "no room for data", dataSize: 0, panics: "Undelying buffer capacity is infufficient"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := make([]byte, tt.dataSize+trailer)
			buf := atomic.MakeBuffer(raw, len(raw))
			var rb ManyToOne
			if tt.panics == "" {
				assert.NotPanics(t, func() { rb.Init(buf) })
				return
			}
			assert.PanicsWithValue(t, tt.panics, func() { rb.Init(buf) }, fmt.Sprint(tt.dataSize))
		})
	}
}
