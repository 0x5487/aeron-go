package aeron

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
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
	clocks int
	ctxs   []context.Context // the context each sleep was given
	onNth  map[int]func()
}

// maxFakeCalls bounds both clock reads and sleeps: a Connect that loops without ever reaching the deadline fails the test
// at once instead of running until the test binary's timeout.
const maxFakeCalls = 100000

func (f *fakeTime) clock() time.Time {
	f.clocks++
	if f.clocks > maxFakeCalls {
		panic("connect never gives up: clock read too often")
	}
	return f.now
}

func newFakeTime() *fakeTime {
	return &fakeTime{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), onNth: map[int]func(){}}
}

func (f *fakeTime) nowMs() int64 { return f.now.UnixMilli() }

// sleep records the wait and moves the clock. Like the real sleep it returns the context's error when the context is done
// (the action of the call may be what cancels it).
func (f *fakeTime) sleep(ctx context.Context, d time.Duration) error {
	f.sleeps = append(f.sleeps, d)
	f.ctxs = append(f.ctxs, ctx)
	if len(f.sleeps) > maxFakeCalls {
		panic("connect never gives up: slept too often")
	}
	f.now = f.now.Add(d)
	if fn := f.onNth[len(f.sleeps)]; fn != nil {
		fn()
	}
	return ctx.Err()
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
	ctx.clock = f.clock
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

// mappings counts the memory mappings of this test's own cnc file (its path is unique to the test's temp directory, so
// mappings of other tests in the process are not counted). It reads /proc/self/maps, so on a system without it (not
// Linux) the test is skipped; the project's CI runs on Linux.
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

	_, cnc, err := connectToDriver(context.Background(), ft.context(dir))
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

			_, cnc, err := connectToDriver(context.Background(), ft.context(dir))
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

	_, cnc, err := connectToDriver(context.Background(), ft.context(dir))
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

	_, _, err := connectToDriver(context.Background(), ft.context(dir))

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

	_, cnc, err := connectToDriver(context.Background(), ft.context(dir))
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

	_, cnc, err := connectToDriver(context.Background(), ft.context(dir))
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

			_, cnc, err := connectToDriver(context.Background(), ft.context(dir))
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

	_, cnc, err := connectToDriver(context.Background(), ft.context(dir))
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

			_, _, err := connectToDriver(context.Background(), ft.context(dir))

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

func TestConnectToDriverWaitsForEmptyFile(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	writeCnc(t, dir, cncSpec{size: 0}) // the driver truncated or just created it
	ft.onNth[2] = func() { writeCnc(t, dir, fullCnc(ft.nowMs())) }

	_, cnc, err := connectToDriver(context.Background(), ft.context(dir))
	require.NoError(t, err)
	defer cnc.Close()

	assert.Len(t, ft.sleeps, 2)
	assert.Equal(t, 1, mappings(t, dir))
}

func TestConnectToDriverWaitsWhileCncFileIsNotAccessible(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can open any file")
	}
	dir := t.TempDir()
	ft := newFakeTime()
	writeCnc(t, dir, fullCnc(ft.nowMs()))
	path := filepath.Join(dir, counters.CncFile)
	require.NoError(t, os.Chmod(path, 0))
	ft.onNth[2] = func() { require.NoError(t, os.Chmod(path, 0o644)) }

	_, cnc, err := connectToDriver(context.Background(), ft.context(dir))
	require.NoError(t, err)
	defer cnc.Close()

	assert.Len(t, ft.sleeps, 2, "Java ignores AccessDeniedException and waits")
}

func TestConnectToDriverReturnsOtherFileErrors(t *testing.T) {
	notADir := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(notADir, nil, 0o644))
	ft := newFakeTime()

	_, _, err := connectToDriver(context.Background(), ft.context(notADir)) // the cnc path is below a regular file: ENOTDIR

	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrDriverTimeout, "an error that waiting cannot fix is returned as it is")
	assert.ErrorIs(t, err, syscall.ENOTDIR)
	assert.Empty(t, ft.sleeps)
}

func TestConnectToDriverDoesNotAcceptVersionZeroWithAHeartbeat(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	spec := fullCnc(ft.nowMs()) // a fresh heartbeat but the version is not written yet
	spec.version = 0
	writeCnc(t, dir, spec)
	ft.onNth[3] = func() { setVersion(t, dir, counters.CurrentCncVersion) }

	meta, cnc, err := connectToDriver(context.Background(), ft.context(dir))
	require.NoError(t, err)
	defer cnc.Close()

	assert.Len(t, ft.sleeps, 3)
	assert.Equal(t, counters.CurrentCncVersion, meta.CncVersion.Get())
}

func TestConnectWithDefaultContextGivesUpAfterTheTimeout(t *testing.T) {
	ctx := NewContext().AeronDir(t.TempDir()).MediaDriverTimeout(50 * time.Millisecond) // real clock and sleep, no driver
	start := time.Now()
	type result struct {
		a   *Aeron
		err error
	}
	done := make(chan result, 1)
	go func() {
		a, err := Connect(ctx)
		done <- result{a, err}
	}()

	select {
	case r := <-done:
		assert.Nil(t, r.a)
		assert.ErrorIs(t, r.err, ErrDriverTimeout)
		assert.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)
	case <-time.After(10 * time.Second):
		t.Fatal("Connect did not give up: the default clock does not reach the deadline")
	}
}

func TestConnectToDriverStopsWhenTheContextIsDone(t *testing.T) {
	short := fullCnc(0)
	short.size = testFullCncLength - 1
	tests := []struct {
		name  string
		setup func(t *testing.T, dir string, ft *fakeTime)
	}{
		{"waiting for the file", func(t *testing.T, dir string, ft *fakeTime) {}},
		{"waiting for the file to be populated", func(t *testing.T, dir string, ft *fakeTime) {
			writeCnc(t, dir, cncSpec{size: 64})
		}},
		{"waiting for the version", func(t *testing.T, dir string, ft *fakeTime) {
			writeCnc(t, dir, cncSpec{size: testFullCncLength})
		}},
		{"waiting for the file to be complete", func(t *testing.T, dir string, ft *fakeTime) { writeCnc(t, dir, short) }},
		{"waiting for the first heartbeat", func(t *testing.T, dir string, ft *fakeTime) { writeCnc(t, dir, fullCnc(0)) }},
		{"waiting after a stale heartbeat", func(t *testing.T, dir string, ft *fakeTime) {
			writeCnc(t, dir, fullCnc(ft.nowMs()-time.Minute.Milliseconds()))
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ft := newFakeTime()
			tc.setup(t, dir, ft)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ft.onNth[2] = cancel

			_, cnc, err := connectToDriver(ctx, ft.context(dir))

			require.Error(t, err)
			assert.Nil(t, cnc)
			assert.ErrorIs(t, err, context.Canceled)
			assert.NotErrorIs(t, err, ErrDriverTimeout)
			assert.Len(t, ft.sleeps, 2, "stops at the wait that saw the cancel, not at the deadline")
			for _, got := range ft.ctxs {
				assert.True(t, got == ctx, "every wait is given the caller's context")
			}
			assert.Zero(t, mappings(t, dir), "nothing stays mapped")
		})
	}
}

func TestConnectToDriverWithADoneContextDoesNotLook(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	writeCnc(t, dir, fullCnc(ft.nowMs()))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err := connectToDriver(ctx, ft.context(dir))

	assert.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, ft.sleeps)
	assert.Zero(t, mappings(t, dir))
}

func TestConnectContextStopsAWaitForAMissingDriver(t *testing.T) {
	c := NewContext().AeronDir(t.TempDir()).MediaDriverTimeout(time.Hour) // real clock and sleep, no driver
	ctx, cancel := context.WithCancel(context.Background())
	type result struct {
		a   *Aeron
		err error
	}
	done := make(chan result, 1)
	go func() {
		a, err := ConnectContext(ctx, c)
		done <- result{a, err}
	}()

	cancel()

	select {
	case r := <-done:
		assert.Nil(t, r.a)
		assert.ErrorIs(t, r.err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("ConnectContext did not return after the cancel: the sleep does not watch the context")
	}
}

func TestConnectToDriverWithAnExpiredDeadlineReturnsDeadlineExceeded(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	_, _, err := connectToDriver(ctx, ft.context(dir))

	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NotErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, ErrDriverTimeout, "the caller's deadline is not the driver timeout")
}

// The default sleep, the one a Context from NewContext has, returns at once when the context is done (a wait of an hour
// would otherwise run past the test's bound).
func TestDefaultSleepReturnsAtOnceWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan error, 1)
	go func() { done <- NewContext().sleep(ctx, time.Hour) }()

	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("the default sleep slept on after the context was done")
	}
	assert.NoError(t, NewContext().sleep(context.Background(), time.Millisecond))
}

func TestDefaultSleepReturnsDeadlineExceededAtTheDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- NewContext().sleep(ctx, time.Hour) }()

	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(10 * time.Second):
		t.Fatal("the default sleep ignored the context's deadline")
	}
}

// doneAfterFirstLook is a context that is not done at the first look and done at every later one: the caller cancelled
// while Connect was mapping and reading the file.
type doneAfterFirstLook struct {
	context.Context
	looks int
}

func (c *doneAfterFirstLook) Err() error {
	c.looks++
	if c.looks == 1 {
		return nil
	}
	return context.Canceled
}

// ConnectContext only stops the wait: a connect that has found a live driver returns it, even if the context is done by then.
func TestConnectToDriverThatFoundALiveDriverIgnoresALaterCancel(t *testing.T) {
	dir := t.TempDir()
	ft := newFakeTime()
	writeCnc(t, dir, fullCnc(ft.nowMs()))
	ctx := &doneAfterFirstLook{Context: context.Background()}

	meta, cnc, err := connectToDriver(ctx, ft.context(dir))

	require.NoError(t, err)
	require.NotNil(t, meta)
	defer cnc.Close()
	assert.Equal(t, 1, mappings(t, dir))
}
