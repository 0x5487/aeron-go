package client

import (
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/0x5487/aeron-go/cluster/codecs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The value checks below are probabilistic (they need the goroutines to interleave); the deterministic evidence is the
// race detector (make check runs -race), which reports every unsynchronized access to the marshaller's scratch bytes.
const marshallerRounds = 20000

// Two clients of one process send connect requests at the same time (trading-poc runs one client per cluster in one
// process). Each request must carry its own block length and response stream id: the codecs write every value
// through the marshaller's scratch bytes, so clients that share a marshaller overwrite each other's fields.
func TestConcurrentClientsEncodeTheirOwnConnectRequest(t *testing.T) {
	const channel = "aeron:udp?endpoint=localhost:24101|term-length=64k"
	streams := []int32{102, 103}
	rigs := make([]*clientRig, len(streams))
	pubs := make([]*fakePublication, len(streams))
	for i := range rigs {
		rigs[i] = newConnectedRig(t, 0)
		rigs[i].ac.opts.EgressStreamId = streams[i]
		pubs[i] = rigs[i].driver.openOn(t, endpointOf(0))
		rigs[i].ac.ingressPub = pubs[i]
	}

	wantBlock := (&codecs.SessionConnectRequest{}).SbeBlockLength()
	var wg sync.WaitGroup
	bad := make([]int, len(rigs))
	for i := range rigs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for n := 0; n < marshallerRounds; n++ {
				pubs[i].offers = pubs[i].offers[:0]
				// a request the publication refuses is not an error of the test: only the bytes matter
				_ = rigs[i].ac.sendConnectRequest(channel)
				if len(pubs[i].offers) != 1 || len(pubs[i].offers[0]) < 20 {
					bad[i]++
					continue
				}
				b := pubs[i].offers[0]
				block := binary.LittleEndian.Uint16(b[0:])
				stream := int32(binary.LittleEndian.Uint32(b[16:]))
				if block != wantBlock || stream != streams[i] {
					bad[i]++
				}
			}
		}(i)
	}
	wg.Wait()
	for i := range rigs {
		assert.Zerof(t, bad[i], "client %d: connect requests with a wrong block length or response stream id", i)
	}
}

// Two clients of one process decode their connect replies at the same time; each must read its own session event.
func TestConcurrentClientsDecodeTheirOwnEgress(t *testing.T) {
	const sessions = 2
	var wg sync.WaitGroup
	bad := make([]int, sessions)
	for i := 0; i < sessions; i++ {
		rig := newConnectedRig(t, 0)
		session := int64(1000 + i)
		term := int64(50 + i)
		frame := sessionEventFrame(t, codecs.SessionEvent{
			CorrelationId: 7, ClusterSessionId: session, LeadershipTermId: term, Code: codecs.EventCode.OK,
		})
		wg.Add(1)
		go func(i int, rig *clientRig, session, term int64) {
			defer wg.Done()
			for n := 0; n < marshallerRounds; n++ {
				rig.ac.state = clientAwaitConnectReply
				rig.ac.correlationId = 7
				rig.ac.clusterSessionId, rig.ac.leadershipTermId = 0, 0
				rig.deliver(frame)
				if rig.ac.clusterSessionId != session || rig.ac.leadershipTermId != term {
					bad[i]++
				}
			}
		}(i, rig, session, term)
	}
	wg.Wait()
	require.Zero(t, bad[0]+bad[1], "session events decoded with another client's values")
}

// Two clients of one process decode a new leader event at the same time; each must read its own term and leader.
func TestConcurrentClientsDecodeTheirOwnNewLeaderEvent(t *testing.T) {
	const clients = 2
	var wg sync.WaitGroup
	bad := make([]int, clients)
	for i := 0; i < clients; i++ {
		rig := newConnectedRig(t, 0)
		rig.ac.opts.IngressEndpoints = "" // no endpoint update: only the decoded term and leader are applied
		term, leader := int64(50+i), int32(1+i)
		frame := newLeaderFrame(t, testSessionID, term, leader, "")
		wg.Add(1)
		go func(i int, rig *clientRig, term int64, leader int32) {
			defer wg.Done()
			for n := 0; n < marshallerRounds; n++ {
				rig.ac.state = clientConnected
				rig.ac.leadershipTermId, rig.ac.leaderMemberId = 0, 0
				rig.deliver(frame)
				if rig.ac.leadershipTermId != term || rig.ac.leaderMemberId != leader {
					bad[i]++
				}
			}
		}(i, rig, term, leader)
	}
	wg.Wait()
	require.Zero(t, bad[0]+bad[1], "new leader events decoded with another client's values")
}

// Two clients of one process decode a challenge at the same time. The client only logs it, so the log line is the
// observable result: each must name its own correlation id and session.
func TestConcurrentClientsDecodeTheirOwnChallenge(t *testing.T) {
	const clients = 2
	logs := captureClientLogs(t)
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		rig := newConnectedRig(t, 0)
		frame := challengeFrame(t, codecs.Challenge{CorrelationId: int64(70 + i), ClusterSessionId: int64(900 + i)})
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; n < marshallerRounds; n++ {
				rig.deliver(frame)
			}
		}()
	}
	wg.Wait()

	counts := map[string]int{}
	received := 0
	for _, entry := range logs.All() {
		counts[entry.Message]++
	}
	for i := 0; i < clients; i++ {
		want := fmt.Sprintf("received challenge, corrId=%d clusterSessionId=%d", 70+i, 900+i)
		assert.Equalf(t, marshallerRounds, counts[want], "client %d: %q", i, want)
	}
	for message := range counts {
		if strings.HasPrefix(message, "received challenge") {
			received++
		}
	}
	assert.Equal(t, clients, received, "no challenge line names another client's values")
}
