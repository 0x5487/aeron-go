package cluster

import (
	goatomic "sync/atomic"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
)

// ElectionState is the code the consensus module writes into its election state counter; the codes are those of Aeron's
// io.aeron.cluster.ElectionState (INIT 0 through CLOSED 17), not of this package's Role.
type ElectionState int32

// ElectionStateClosed is ElectionState.CLOSED: the election is over, the member has joined the cluster, and its service
// has acknowledged the log position the election was decided at.
const ElectionStateClosed ElectionState = 17

// electionStateCounterTypeId is ConsensusModule.Configuration.ELECTION_STATE_TYPE_ID, the type id of the counter the
// consensus module of a cluster publishes its election state in (AeronCounters.CLUSTER_ELECTION_STATE_TYPE_ID).
const electionStateCounterTypeId = 207

// keptCounter is a counter of this member's cluster found last: its id and its registration id. A value is never changed
// after it is stored, so several goroutines may read the same one (see ClusteredServiceAgent.electionCounter).
type keptCounter struct {
	id             int32
	registrationId int64
}

// ElectionState returns the election state of this cluster's consensus module. It reads the counter of type
// ELECTION_STATE_TYPE_ID whose key begins with this member's cluster id (see keptClusterCounter).
//
// ok is false when there is no such counter (yet): the state is unknown. Unknown is not ElectionStateClosed, so a caller
// that answers only in CLOSED must not answer on it.
//
// Several goroutines may call it at the same time: the kept counter is one atomic pointer to a value that is never
// changed, so a caller reads a whole id and registration id, never a mix. The trading-poc query gate reads it from the
// service goroutine and its bridge reads it from its own goroutine (cloud-perf 108).
func (agent *ClusteredServiceAgent) ElectionState() (ElectionState, bool) {
	id, ok := agent.keptClusterCounter(&agent.electionCounter, electionStateCounterTypeId)
	if !ok {
		return 0, false
	}
	return ElectionState(agent.counters.GetCounterValue(id)), true
}

// keptClusterCounter returns the id of this member's counter of the given type: the counter whose key begins with this
// member's cluster id (ClusterCounters.allocate writes the cluster id first in the key, so a counter of another cluster
// on the same media driver is not taken). ok is false when there is no such counter (yet).
//
// The id and the registration id of the counter found are kept in slot, so a call does not walk the media driver's
// counters (their number grows with every connection, publication and image). Before each use the kept id is checked, in
// constant time and without allocating: the record is allocated, its type is typeId, the cluster id in its key is this
// member's and its registration id is the one kept. The registration id is what tells a counter from a later one that the
// driver allocated at the same id after freeing it. A kept id that fails the check is dropped and the counter is looked
// up again (and the one found is kept), so a counter the consensus module re-creates (a restart) is used and a stale or
// foreign one never is. The one remaining window is the driver freeing and reusing the record between the check and the
// use of the id; Aeron's own clients have it too (an AtomicCounter is never re-checked), and the next call sees the change.
func (agent *ClusteredServiceAgent) keptClusterCounter(slot *goatomic.Pointer[keptCounter], typeId int32) (int32, bool) {
	kept := slot.Load()
	if kept == nil || !agent.keptCounterIsValid(kept, typeId) {
		kept = agent.findClusterCounter(typeId)
		slot.Store(kept)
		if kept == nil {
			return counters.NullCounterId, false
		}
	}
	return kept.id, true
}

// findClusterCounter looks up this member's counter of the given type, nil when there is none.
func (agent *ClusteredServiceAgent) findClusterCounter(typeId int32) *keptCounter {
	id := agent.counters.FindCounter(typeId, func(keyBuffer *atomic.Buffer) bool {
		return keyBuffer.GetInt32(0) == agent.opts.ClusterId
	})
	if id == counters.NullCounterId {
		return nil
	}
	return &keptCounter{id: id, registrationId: agent.counters.GetCounterRegistrationId(id)}
}

// keptCounterIsValid reports whether the kept id still names this member's counter of the given type.
func (agent *ClusteredServiceAgent) keptCounterIsValid(kept *keptCounter, typeId int32) bool {
	if !agent.counters.IsCounterAllocated(kept.id) ||
		agent.counters.GetCounterTypeId(kept.id) != typeId ||
		agent.counters.GetCounterRegistrationId(kept.id) != kept.registrationId {
		return false
	}
	clusterId, err := agent.counters.GetKeyPartInt32(kept.id, 0)
	return err == nil && clusterId == agent.opts.ClusterId
}
