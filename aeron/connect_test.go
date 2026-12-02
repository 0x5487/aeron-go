package aeron

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lirm/aeron-go/aeron/counters"
)

const (
	testDriverTimeout = 3 * time.Second

	// Layout of the cnc files written by these tests: 128 bytes of meta data, then a to-driver ring buffer of 1024 bytes of
	// data plus its 768 byte trailer, then a to-clients broadcast buffer of 1024 bytes of data plus its 128 byte trailer.
	// The consumer heartbeat is the ring buffer trailer's field at 10 cache lines (Java RingBufferDescriptor
	// CONSUMER_HEARTBEAT_OFFSET).
	testToDriverLen   = 1024 + 768
	testToClientsLen  = 1024 + 128
	testHeartbeatAt   = 128 + 1024 + 640
	testFullCncLength = 128 + testToDriverLen + testToClientsLen
)

// fakeTime is the clock and sleep of a Connect under test: sleeping advances the clock instantly and may run an action,
// which stands in for the driver doing something while the client waits.
type fakeTime struct {
	now    time.Time
	sleeps []time.Duration
	onNth  map[int]func()
}

func newFakeTime() *fakeTime {
	return &fakeTime{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), onNth: map[int]func(){}}
}

func (f *fakeTime) nowMs() int64 { return f.now.UnixMilli() }

func (f *fakeTime) sleep(d time.Duration) {
	f.sleeps = append(f.sleeps, d)
	if len(f.sleeps) > 100000 {
		panic("connect never gives up")
	}
	f.now = f.now.Add(d)
	if fn := f.onNth[len(f.sleeps)]; fn != nil {
		fn()
	}
}

func (f *fakeTime) count(d time.Duration) int {
	n := 0
	for _, s := range f.sleeps {
		if s == d {
			n++
		}
	}
	return n
}

func (f *fakeTime) context(dir string) *Context {
	ctx := NewContext().AeronDir(dir).MediaDriverTimeout(testDriverTimeout)
	ctx.clock = func() time.Time { return f.now }
	ctx.sleep = f.sleep
	return ctx
}

type cncSpec struct {
	version   int32
	toDriver  int32
	toClients int32
	size      int
	heartbeat int64
}

func fullCnc(heartbeat int64) cncSpec {
	return cncSpec{counters.CurrentCncVersion, testToDriverLen, testToClientsLen, testFullCncLength, heartbeat}
}

func writeCnc(t *testing.T, dir string, s cncSpec) {
	t.Helper()
	data := make([]byte, s.size)
	if len(data) >= 12 {
		binary.LittleEndian.PutUint32(data[0:], uint32(s.version))
		binary.LittleEndian.PutUint32(data[4:], uint32(s.toDriver))
		binary.LittleEndian.PutUint32(data[8:], uint32(s.toClients))
	}
	if len(data) >= testHeartbeatAt+8 {
		binary.LittleEndian.PutUint64(data[testHeartbeatAt:], uint64(s.heartbeat))
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, counters.CncFile), data, 0o644))
}

// patchCnc overwrites bytes of the cnc file in place, as the driver does while a client has it mapped.
func patchCnc(t *testing.T, dir string, off int64, b []byte) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(dir, counters.CncFile), os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteAt(b, off)
	require.NoError(t, err)
	require.NoError(t, f.Close())
}

func setHeartbeat(t *testing.T, dir string, ms int64) {
	t.Helper()
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(ms))
	patchCnc(t, dir, testHeartbeatAt, b[:])
}

func setVersion(t *testing.T, dir string, v int32) {
	t.Helper()
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], uint32(v))
	patchCnc(t, dir, 0, b[:])
}

// mappings counts the memory mappings of the cnc file in this process.
func mappings(t *testing.T, dir string) int {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("needs /proc/self/maps")
	}
	raw, err := os.ReadFile("/proc/self/maps")
	require.NoError(t, err)
	n := 0
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.Contains(line, filepath.Join(dir, counters.CncFile)) {
			n++
		}
	}
	return n
}

func TestConnectToDriverDriverAlreadyLive(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	writeCnc(t, dir, fullCnc(ft.nowMs()))

	_, cnc, err := connectToDriver(ft.context(dir))
	require.NoError(t, err)
	defer cnc.Close()

	assert.Empty(t, ft.sleeps, "a live driver is connected to at once")
	assert.Equal(t, 1, mappings(t, dir))
}

func TestConnectToDriverWaitsForCncFile(t *testing.T) {
	tests := []struct {
		name  string
		start func(t *testing.T, dir string, ft *fakeTime)
	}{
		{"file missing", func(t *testing.T, dir string, ft *fakeTime) {}},
		{"file shorter than the meta data", func(t *testing.T, dir string, ft *fakeTime) {
			writeCnc(t, dir, cncSpec{size: 64})
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ft := newFakeTime()
			tc.start(t, dir, ft)
			ft.onNth[3] = func() { writeCnc(t, dir, fullCnc(ft.nowMs())) }

			_, cnc, err := connectToDriver(ft.context(dir))
			require.NoError(t, err)
			defer cnc.Close()

			assert.Len(t, ft.sleeps, 3, "polls until the driver has written the file, then connects")
			assert.Equal(t, 1, mappings(t, dir))
		})
	}
}

func TestConnectToDriverWaitsForVersion(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	spec := fullCnc(0)
	spec.version = 0
	writeCnc(t, dir, spec)
	ft.onNth[2] = func() {
		setVersion(t, dir, counters.CurrentCncVersion)
		setHeartbeat(t, dir, ft.nowMs())
	}

	_, cnc, err := connectToDriver(ft.context(dir))
	require.NoError(t, err)
	defer cnc.Close()

	assert.Len(t, ft.sleeps, 2)
	assert.Equal(t, 1, mappings(t, dir), "the mapping of the uninitialised file was released")
}

func TestConnectToDriverVersionMismatch(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	spec := fullCnc(ft.nowMs())
	spec.version = counters.CurrentCncVersion + 1<<16 // another major version
	writeCnc(t, dir, spec)

	_, _, err := connectToDriver(ft.context(dir))

	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrDriverTimeout, "a version the client does not understand is final, not a timeout")
	assert.Contains(t, err.Error(), "version not understood")
	assert.Empty(t, ft.sleeps)
	assert.Zero(t, mappings(t, dir))
}

func TestConnectToDriverWaitsForHeartbeat(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	writeCnc(t, dir, fullCnc(0))
	ft.onNth[5] = func() { setHeartbeat(t, dir, ft.nowMs()) }

	_, cnc, err := connectToDriver(ft.context(dir))
	require.NoError(t, err)
	defer cnc.Close()

	assert.Equal(t, []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond, time.Millisecond, time.Millisecond},
		ft.sleeps, "waits on the mapped file for the first heartbeat, no release and retry")
	assert.Equal(t, 1, mappings(t, dir))
}

func TestConnectToDriverRetriesOnStaleHeartbeat(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	writeCnc(t, dir, fullCnc(ft.nowMs()-30_000)) // the previous driver's last heartbeat
	ft.onNth[2] = func() { setHeartbeat(t, dir, ft.nowMs()) }

	_, cnc, err := connectToDriver(ft.context(dir))
	require.NoError(t, err)
	defer cnc.Close()

	assert.Equal(t, []time.Duration{100 * time.Millisecond, 100 * time.Millisecond}, ft.sleeps)
	assert.Equal(t, 1, mappings(t, dir), "the mapping of every stale attempt was released")
}

func TestConnectToDriverStaleHeartbeatBoundary(t *testing.T) {
	tests := []struct {
		name    string
		ageMs   int64
		retried bool
	}{
		{"exactly the timeout old is fresh", testDriverTimeout.Milliseconds(), false},
		{"one ms older is stale", testDriverTimeout.Milliseconds() + 1, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ft := newFakeTime()
			writeCnc(t, dir, fullCnc(ft.nowMs()-tc.ageMs))
			ft.onNth[1] = func() { setHeartbeat(t, dir, ft.nowMs()) }

			_, cnc, err := connectToDriver(ft.context(dir))
			require.NoError(t, err)
			defer cnc.Close()

			assert.Equal(t, tc.retried, len(ft.sleeps) > 0)
		})
	}
}

func TestConnectToDriverWaitsForFullLengthFile(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	spec := fullCnc(ft.nowMs())
	spec.size = testFullCncLength - 1 // the buffers the header declares do not all fit
	writeCnc(t, dir, spec)
	ft.onNth[2] = func() { writeCnc(t, dir, fullCnc(ft.nowMs())) }

	_, cnc, err := connectToDriver(ft.context(dir))
	require.NoError(t, err)
	defer cnc.Close()

	assert.Len(t, ft.sleeps, 2)
	assert.Equal(t, 1, mappings(t, dir), "the mapping of the short file was released")
}

func TestConnectToDriverTimesOut(t *testing.T) {
	short := fullCnc(0)
	short.size = testFullCncLength - 1
	tests := []struct {
		name    string
		setup   func(t *testing.T, dir string, ft *fakeTime)
		message string
	}{
		{"file never created", func(t *testing.T, dir string, ft *fakeTime) {}, "cnc file not created"},
		{"heartbeat stays zero", func(t *testing.T, dir string, ft *fakeTime) { writeCnc(t, dir, fullCnc(0)) },
			"no driver heartbeat detected"},
		{"heartbeat stays stale", func(t *testing.T, dir string, ft *fakeTime) {
			writeCnc(t, dir, fullCnc(ft.nowMs()-time.Minute.Milliseconds()))
		}, "no driver heartbeat detected"},
		{"file stays short", func(t *testing.T, dir string, ft *fakeTime) { writeCnc(t, dir, short) }, "cnc file not complete"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ft := newFakeTime()
			tc.setup(t, dir, ft)
			start := ft.now

			_, _, err := connectToDriver(ft.context(dir))

			require.Error(t, err)
			assert.ErrorIs(t, err, ErrDriverTimeout)
			assert.Contains(t, err.Error(), tc.message)
			assert.GreaterOrEqual(t, ft.now.Sub(start), testDriverTimeout, "gives up only after MediaDriverTimeout")
			assert.Less(t, ft.now.Sub(start), testDriverTimeout+time.Second, "and not much later")
			assert.Zero(t, mappings(t, dir))
		})
	}
}

func TestConnectReturnsDriverTimeout(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	writeCnc(t, dir, fullCnc(ft.nowMs()-time.Minute.Milliseconds()))

	a, err := Connect(ft.context(dir))

	assert.Nil(t, a)
	assert.ErrorIs(t, err, ErrDriverTimeout)
}

func TestConnectReleasesMappingWhenToClientsBufferIsInvalid(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	spec := fullCnc(ft.nowMs())
	spec.toClients = 1000 // not a power of two plus trailer: the broadcast receiver refuses it
	writeCnc(t, dir, spec)

	a, err := Connect(ft.context(dir))

	require.Error(t, err)
	assert.Nil(t, a)
	assert.Zero(t, mappings(t, dir))
}
