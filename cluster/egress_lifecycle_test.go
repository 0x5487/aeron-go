package cluster

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
	"github.com/lirm/aeron-go/cluster/codecs"
	"github.com/lirm/aeron-go/systests/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

// startDriver starts the Java media driver of systests. The driver's jar path is relative to the systests directory,
// so the test temporarily changes working directory while starting it.
func startDriver(t *testing.T) *driver.MediaDriver {
	t.Helper()
	wd, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(filepath.Join("..", "systests")))
	restored := false
	restore := func() {
		if !restored {
			restored = true
			require.NoError(t, os.Chdir(wd))
		}
	}
	t.Cleanup(restore)
	md, err := driver.StartMediaDriver()
	restore()
	require.NoError(t, err)
	t.Cleanup(md.StopMediaDriver)
	return md
}

func waitForCondition(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for !cond() {
		select {
		case <-deadline.C:
			require.FailNow(t, msg)
		case <-tick.C:
		}
	}
}

func freeUDPPort(t *testing.T) int {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	port := pc.LocalAddr().(*net.UDPAddr).Port
	require.NoError(t, pc.Close())
	return port
}

func udpChannelWithTermLength(port int, termLength string) string {
	return fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d|term-length=%s", port, termLength)
}

type egressTestService struct {
	ClusteredService
	openCalls      int
	closeCalls     int
	roleChanges    []Role
	terminateCalls int
	onStartCalls   int
}

func (s *egressTestService) OnStart(Cluster, aeron.Image) { s.onStartCalls++ }
func (s *egressTestService) OnSessionOpen(ClientSession, int64) {
	s.openCalls++
}
func (s *egressTestService) OnSessionClose(ClientSession, int64, codecs.CloseReasonEnum) {
	s.closeCalls++
}
func (s *egressTestService) OnRoleChange(role Role) {
	s.roleChanges = append(s.roleChanges, role)
}
func (s *egressTestService) OnTerminate(Cluster) {
	s.terminateCalls++
}

type egressTestHarness struct {
	md           *driver.MediaDriver
	agent        *ClusteredServiceAgent
	service      *egressTestService
	helperClient *aeron.Aeron
	cmSub        *aeron.Subscription
	nextStreamID int32
}

func newEgressTestHarness(t *testing.T, initialRole Role) *egressTestHarness {
	t.Helper()
	md := startDriver(t)

	helperClient, err := aeron.Connect(aeron.NewContext().AeronDir(md.TempDir).MediaDriverTimeout(10 * time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { _ = helperClient.Close() })

	opts := NewOptions()
	opts.ClusterDir = t.TempDir()
	opts.IdleStrategy = idlestrategy.Yielding{}

	// Subscribe to the consensus module control stream so agent.proxy.serviceAckRequest never sees NotConnected.
	cmSub, err := helperClient.AddSubscription(opts.ControlChannel, opts.ConsensusModuleStreamId)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cmSub.Close() })

	svc := &egressTestService{}
	aeronCtx := aeron.NewContext().AeronDir(md.TempDir).MediaDriverTimeout(10 * time.Second)
	agent, err := NewClusteredServiceAgent(aeronCtx, opts, svc)
	require.NoError(t, err)
	t.Cleanup(func() {
		if agent.errorCounterHandle != nil {
			_ = agent.errorCounterHandle.Close()
		}
		if agent.aeronClient != nil {
			_ = agent.aeronClient.Close()
		}
	})

	agent.role = initialRole
	agent.logPosition = 0
	waitForCondition(t, 5*time.Second, "consensus module proxy publication did not connect", agent.proxy.publication.IsConnected)

	return &egressTestHarness{
		md:           md,
		agent:        agent,
		service:      svc,
		helperClient: helperClient,
		cmSub:        cmSub,
		nextStreamID: 2000,
	}
}

func (h *egressTestHarness) joinLog(t *testing.T, role Role, isStartup bool) {
	t.Helper()
	logStreamID := h.nextStreamID
	h.nextStreamID++
	logChannel := "aeron:ipc"

	logPub, err := h.helperClient.AddPublication(logChannel, logStreamID)
	require.NoError(t, err)
	t.Cleanup(func() { _ = logPub.Close() })

	event := &activeLogEvent{
		logPosition:    0,
		maxLogPosition: 1 << 20,
		memberId:       1,
		logSessionId:   logPub.SessionID(),
		logStreamId:    logStreamID,
		isStartup:      isStartup,
		role:           role,
		logChannel:     logChannel,
	}
	require.NoError(t, h.agent.joinActiveLog(event))
}

func sessionOf(t *testing.T, agent *ClusteredServiceAgent, id int64) *containerClientSession {
	t.Helper()
	s, ok := agent.getClientSession(id)
	require.True(t, ok, "expected session %d to exist", id)
	cs, ok := s.(*containerClientSession)
	require.True(t, ok)
	return cs
}

func assertTermLengthAvailableOnDriver(t *testing.T, client *aeron.Aeron, channelWithDifferentTerm string, streamID int32) {
	t.Helper()
	pub, err := client.AddPublication(channelWithDifferentTerm, streamID)
	require.NoError(t, err, "expected driver to accept publication with different term-length when old publication is absent/closed")
	require.NoError(t, pub.Close())
}

func assertTermLengthRejectedOnDriver(t *testing.T, client *aeron.Aeron, channelWithDifferentTerm string, streamID int32) {
	t.Helper()
	pub, err := client.AddPublication(channelWithDifferentTerm, streamID)
	if pub != nil {
		_ = pub.Close()
	}
	var regErr *aeron.RegistrationError
	require.ErrorAs(t, err, &regErr)
	assert.Contains(t, regErr.Message, "existing publication has different 'term-length'")
}

func TestEgressLifecycle_FollowerDoesNotOpenPublication(t *testing.T) {
	h := newEgressTestHarness(t, Follower)
	port := freeUDPPort(t)
	streamID := int32(101)
	ch64 := udpChannelWithTermLength(port, "64k")
	ch128 := udpChannelWithTermLength(port, "128k")

	require.NoError(t, h.agent.onSessionOpen(1, 100, 7, 1000, streamID, ch64, nil))

	sess := sessionOf(t, h.agent, 7)
	assert.Nil(t, sess.response, "follower must not open response publication on session open")
	assertTermLengthAvailableOnDriver(t, h.helperClient, ch128, streamID)

	buf := atomic.MakeBuffer([]byte("hello"))
	assert.Equal(t, int64(ClientSessionMockedOffer), sess.Offer(buf, 0, buf.Capacity(), nil))
	assert.Equal(t, 1, h.service.openCalls)
}

func TestEgressLifecycle_SessionCloseClosesPublicationOnDriver(t *testing.T) {
	h := newEgressTestHarness(t, Leader)
	port := freeUDPPort(t)
	streamID := int32(102)
	ch64 := udpChannelWithTermLength(port, "64k")
	ch128 := udpChannelWithTermLength(port, "128k")

	require.NoError(t, h.agent.onSessionOpen(1, 100, 7, 1000, streamID, ch64, nil))
	sess := sessionOf(t, h.agent, 7)
	pub := sess.response
	require.NotNil(t, pub)
	require.False(t, pub.IsClosed())
	assertTermLengthRejectedOnDriver(t, h.helperClient, ch128, streamID)

	h.agent.onSessionClose(1, 200, 7, 2000, codecs.CloseReason.CLIENT_ACTION)

	assert.True(t, pub.IsClosed(), "session close must close response publication")
	assert.Nil(t, sess.response, "session close must clear response pointer")
	_, exists := h.agent.getClientSession(7)
	assert.False(t, exists)
	assert.Equal(t, 1, h.service.closeCalls)

	// Reconnecting on the same endpoint/stream with a different term-length must now succeed on the driver.
	// Using h.agent.aeronClient preserves FIFO ordering in the to-driver ring buffer after RemovePublication.
	assertTermLengthAvailableOnDriver(t, h.agent.aeronClient, ch128, streamID)
}

func TestEgressLifecycle_BecomeLeaderConnectsExistingSessions(t *testing.T) {
	t.Run("non-startup promotion to leader connects existing follower sessions", func(t *testing.T) {
		h := newEgressTestHarness(t, Follower)
		port := freeUDPPort(t)
		streamID := int32(103)
		ch64 := udpChannelWithTermLength(port, "64k")
		ch128 := udpChannelWithTermLength(port, "128k")

		require.NoError(t, h.agent.onSessionOpen(1, 0, 7, 1000, streamID, ch64, nil))
		sess := sessionOf(t, h.agent, 7)
		require.Nil(t, sess.response)

		h.joinLog(t, Leader, false)

		require.NotNil(t, sess.response, "becoming leader with isStartup=false must connect existing sessions")
		assert.False(t, sess.response.IsClosed())
		assert.Equal(t, Role(Leader), h.agent.Role())
		assertTermLengthRejectedOnDriver(t, h.helperClient, ch128, streamID)
	})

	t.Run("startup join as leader does not connect existing sessions", func(t *testing.T) {
		h := newEgressTestHarness(t, Follower)
		port := freeUDPPort(t)
		streamID := int32(104)
		ch64 := udpChannelWithTermLength(port, "64k")
		ch128 := udpChannelWithTermLength(port, "128k")

		require.NoError(t, h.agent.onSessionOpen(1, 0, 7, 1000, streamID, ch64, nil))
		sess := sessionOf(t, h.agent, 7)
		require.Nil(t, sess.response)

		h.joinLog(t, Leader, true)

		assert.Nil(t, sess.response, "startup join as leader must not connect pre-existing sessions")
		assert.Equal(t, Role(Leader), h.agent.Role())
		assertTermLengthAvailableOnDriver(t, h.helperClient, ch128, streamID)
	})
}

func TestEgressLifecycle_StepDownAndTerminateDisconnectAllSessions(t *testing.T) {
	setupTwoLeaderSessions := func(t *testing.T, h *egressTestHarness) (int32, string, string, int32, string, string, *aeron.Publication, *aeron.Publication) {
		t.Helper()
		port1, port2 := freeUDPPort(t), freeUDPPort(t)
		stream1, stream2 := int32(105), int32(106)
		ch1_64, ch1_128 := udpChannelWithTermLength(port1, "64k"), udpChannelWithTermLength(port1, "128k")
		ch2_64, ch2_128 := udpChannelWithTermLength(port2, "64k"), udpChannelWithTermLength(port2, "128k")

		require.NoError(t, h.agent.onSessionOpen(1, 0, 7, 1000, stream1, ch1_64, nil))
		require.NoError(t, h.agent.onSessionOpen(1, 0, 8, 1001, stream2, ch2_64, nil))
		s1, s2 := sessionOf(t, h.agent, 7), sessionOf(t, h.agent, 8)
		require.NotNil(t, s1.response)
		require.NotNil(t, s2.response)
		return stream1, ch1_64, ch1_128, stream2, ch2_64, ch2_128, s1.response, s2.response
	}

	t.Run("closeLog disconnects all egress publications and allows reconnect on re-election", func(t *testing.T) {
		h := newEgressTestHarness(t, Follower)
		h.joinLog(t, Leader, false)
		stream1, _, ch1_128, stream2, _, ch2_128, pub1, pub2 := setupTwoLeaderSessions(t, h)

		h.agent.closeLog()

		s1, s2 := sessionOf(t, h.agent, 7), sessionOf(t, h.agent, 8)
		assert.True(t, pub1.IsClosed())
		assert.True(t, pub2.IsClosed())
		assert.Nil(t, s1.response)
		assert.Nil(t, s2.response)
		assert.Equal(t, Follower, h.agent.Role())
		assertTermLengthAvailableOnDriver(t, h.agent.aeronClient, ch1_128, stream1)
		assertTermLengthAvailableOnDriver(t, h.agent.aeronClient, ch2_128, stream2)

		// Re-election must allocate fresh publications instead of reusing closed ones.
		h.joinLog(t, Leader, false)
		require.NotNil(t, s1.response)
		require.NotNil(t, s2.response)
		assert.NotSame(t, pub1, s1.response)
		assert.NotSame(t, pub2, s2.response)
		assert.False(t, s1.response.IsClosed())
		assert.False(t, s2.response.IsClosed())
	})

	t.Run("joinActiveLog as follower disconnects all egress publications", func(t *testing.T) {
		h := newEgressTestHarness(t, Leader)
		stream1, _, ch1_128, stream2, _, ch2_128, pub1, pub2 := setupTwoLeaderSessions(t, h)

		h.joinLog(t, Follower, false)

		s1, s2 := sessionOf(t, h.agent, 7), sessionOf(t, h.agent, 8)
		assert.True(t, pub1.IsClosed())
		assert.True(t, pub2.IsClosed())
		assert.Nil(t, s1.response)
		assert.Nil(t, s2.response)
		assert.Equal(t, Follower, h.agent.Role())
		assertTermLengthAvailableOnDriver(t, h.agent.aeronClient, ch1_128, stream1)
		assertTermLengthAvailableOnDriver(t, h.agent.aeronClient, ch2_128, stream2)
	})

	t.Run("terminate disconnects all egress publications", func(t *testing.T) {
		h := newEgressTestHarness(t, Leader)
		stream1, _, ch1_128, stream2, _, ch2_128, pub1, pub2 := setupTwoLeaderSessions(t, h)

		h.agent.terminate()

		s1, s2 := sessionOf(t, h.agent, 7), sessionOf(t, h.agent, 8)
		assert.True(t, pub1.IsClosed())
		assert.True(t, pub2.IsClosed())
		assert.Nil(t, s1.response)
		assert.Nil(t, s2.response)
		assert.Equal(t, 1, h.service.terminateCalls)
		assertTermLengthAvailableOnDriver(t, h.agent.aeronClient, ch1_128, stream1)
		assertTermLengthAvailableOnDriver(t, h.agent.aeronClient, ch2_128, stream2)
	})
}

func TestEgressLifecycle_SnapshotLoadDoesNotOpenPublication(t *testing.T) {
	h := newEgressTestHarness(t, Follower)
	port := freeUDPPort(t)
	streamID := int32(107)
	ch64 := udpChannelWithTermLength(port, "64k")
	ch128 := udpChannelWithTermLength(port, "128k")

	sessionMsg := encodedClusterMessage(t, &codecs.ClientSession{
		ClusterSessionId: 7,
		ResponseStreamId: streamID,
		ResponseChannel:  []byte(ch64),
	})
	img := &scriptedImage{queue: []scriptedFragment{
		{buf: snapshotMarkerMessage(t, codecs.SnapshotMark.BEGIN, 1), flags: testFlagUnfragmented},
		{buf: sessionMsg, flags: testFlagUnfragmented},
		{buf: snapshotMarkerMessage(t, codecs.SnapshotMark.END, 1), flags: testFlagUnfragmented},
	}}

	require.NoError(t, h.agent.loadSnapshotImage(img))

	sess := sessionOf(t, h.agent, 7)
	assert.Nil(t, sess.response, "snapshot-loaded session must not open publication in follower")
	assert.Equal(t, 1, h.service.onStartCalls)
	assertTermLengthAvailableOnDriver(t, h.helperClient, ch128, streamID)
}

func TestEgressLifecycle_ConnectRegistrationErrorDoesNotFailOpen(t *testing.T) {
	logs := captureErrorLogs(t)
	h := newEgressTestHarness(t, Leader)

	// An existing publication with term-length=64k causes the session's term-length=128k AddPublication to be rejected
	// by the media driver with RegistrationError.
	port := freeUDPPort(t)
	streamID := int32(108)
	ch64 := udpChannelWithTermLength(port, "64k")
	ch128 := udpChannelWithTermLength(port, "128k")
	blockingPub, err := h.helperClient.AddPublication(ch64, streamID)
	require.NoError(t, err)
	t.Cleanup(func() { _ = blockingPub.Close() })

	beforeErrors := h.agent.errorCounter.Get()

	require.NoError(t, h.agent.onSessionOpen(1, 0, 7, 1000, streamID, ch128, nil))
	sess := sessionOf(t, h.agent, 7)
	assert.Nil(t, sess.response)
	assert.Equal(t, beforeErrors+1, h.agent.errorCounter.Get())
	warnEntries := logs.FilterLevelExact(zapcore.WarnLevel).All()
	require.Len(t, warnEntries, 1)
	assert.Contains(t, warnEntries[0].Message, "failed to connect session response publication")

	// Also verify joinActiveLog tolerates RegistrationError when connecting existing sessions as Leader.
	require.NoError(t, h.agent.onSessionOpen(1, 0, 8, 1001, streamID, ch128, nil))
	sess8 := sessionOf(t, h.agent, 8)
	assert.Nil(t, sess8.response)
	assert.Equal(t, beforeErrors+2, h.agent.errorCounter.Get())
	h.agent.role = Follower
	h.joinLog(t, Leader, false)
	assert.Nil(t, sess.response)
	assert.Nil(t, sess8.response)
	assert.Equal(t, Role(Leader), h.agent.Role())
	assert.Equal(t, beforeErrors+4, h.agent.errorCounter.Get())
}
