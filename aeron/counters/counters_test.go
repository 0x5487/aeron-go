package counters

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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

func writeFile(t *testing.T, size int, version int32) string {
	t.Helper()
	data := make([]byte, size)
	if size >= 4 {
		binary.LittleEndian.PutUint32(data, uint32(version))
	}
	path := filepath.Join(t.TempDir(), CncFile)
	require.NoError(t, os.WriteFile(path, data, 0o644))
	return path
}

func TestMapFile(t *testing.T) {
	tests := []struct {
		name    string
		size    int
		version int32
		wantErr error // nil: maps
		message string
	}{
		{"exactly the meta data length maps", 128, CurrentCncVersion, nil, ""},
		{"one byte short of the meta data", 127, CurrentCncVersion, ErrCncTooShort, ""},
		{"empty file", 0, 0, ErrCncTooShort, ""},
		{"driver has not written the version yet", 4096, 0, ErrCncNotInitialised, ""},
		{"another version", 4096, CurrentCncVersion + 1<<16, nil, "version not understood"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := writeFile(t, tc.size, tc.version)

			meta, cnc, err := MapFile(path)

			switch {
			case tc.message != "":
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.message)
				assert.NotErrorIs(t, err, ErrCncNotInitialised)
				assert.NotErrorIs(t, err, ErrCncTooShort)
			case tc.wantErr != nil:
				assert.ErrorIs(t, err, tc.wantErr)
			default:
				require.NoError(t, err)
				assert.Equal(t, CurrentCncVersion, meta.CncVersion.Get())
				require.NoError(t, cnc.Close())
			}
		})
	}
}

func TestMapFileMissingFile(t *testing.T) {
	_, _, err := MapFile(filepath.Join(t.TempDir(), CncFile))

	assert.ErrorIs(t, err, os.ErrNotExist)
}
