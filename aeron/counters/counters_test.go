package counters

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/lirm/aeron-go/aeron/atomic"
)

func TestFileLengthSufficient(t *testing.T) {
	// The five declared buffer lengths are distinct primes so that a length left out of the sum changes the result.
	const toDriver, toClients, metadata, values, errorLog = 2, 3, 5, 7, 11
	meta := InitAndWrapMetaData(atomic.MakeBuffer(make([]byte, 4096)), 0, toDriver, toClients, metadata, values, errorLog)
	const required = 128 + 2 + 3 + 5 + 7 + 11 // literal: 128 byte meta data plus the buffers

	tests := []struct {
		name    string
		fileLen int
		want    bool
	}{
		{"exactly the required length", required, true},
		{"one byte short", required - 1, false},
		{"longer", required + 4096, true},
		{"meta data only", 128, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, meta.FileLengthSufficient(tc.fileLen))
		})
	}
}
