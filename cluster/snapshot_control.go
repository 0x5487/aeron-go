package cluster

// ToggleResult is the outcome of RequestSnapshot.
type ToggleResult int

const (
	// ToggleResultToggled: the control toggle was NEUTRAL and is now SNAPSHOT; the consensus module takes a snapshot at its
	// next duty cycle.
	ToggleResultToggled ToggleResult = iota
	// ToggleResultBusy: the control toggle was not NEUTRAL, so it was left as it was. It is INACTIVE on a follower or while
	// an election runs, and SUSPEND, RESUME, SNAPSHOT, SHUTDOWN or ABORT while that action is pending.
	ToggleResultBusy
	// ToggleResultUnknown: this member's control toggle counter was not found (yet).
	ToggleResultUnknown
)

// String returns the lower case name of the result, fit for a metric label.
func (r ToggleResult) String() string {
	switch r {
	case ToggleResultToggled:
		return "toggled"
	case ToggleResultBusy:
		return "busy"
	case ToggleResultUnknown:
		return "unknown"
	default:
		return "invalid"
	}
}

const (
	// controlToggleCounterTypeId is ConsensusModule.Configuration.CONTROL_TOGGLE_TYPE_ID, the type id of the counter the
	// consensus module of a cluster polls for control requests (AeronCounters.CLUSTER_CONTROL_TOGGLE_TYPE_ID).
	controlToggleCounterTypeId = 202
	// snapshotCounterTypeId is ConsensusModule.Configuration.SNAPSHOT_COUNTER_TYPE_ID, the type id of the counter that
	// counts the snapshots the consensus module has completed (AeronCounters.CLUSTER_SNAPSHOT_COUNTER_TYPE_ID).
	snapshotCounterTypeId = 205

	// toggleNeutral and toggleSnapshot are the codes of ClusterControl.ToggleState.NEUTRAL and SNAPSHOT; the consensus
	// module's code is the ordinal of the state (INACTIVE 0, NEUTRAL 1, SUSPEND 2, RESUME 3, SNAPSHOT 4, SHUTDOWN 5, ABORT 6).
	toggleNeutral  = 1
	toggleSnapshot = 4
)

// RequestSnapshot asks this member's consensus module to take a snapshot: it sets the control toggle counter (type
// CONTROL_TOGGLE_TYPE_ID, keyed by this member's cluster id) from NEUTRAL to SNAPSHOT with one compare-and-set. This is
// ClusterControl.ToggleState.SNAPSHOT.toggle, what `ClusterTool snapshot` does. Only a leader's consensus module acts on
// it, and it sets the toggle back to NEUTRAL when the action is done.
//
// The result says only whether the request was made: ToggleResultToggled once, however many callers race (the others see
// ToggleResultBusy), ToggleResultBusy when the toggle was not NEUTRAL (nothing is written), ToggleResultUnknown when the
// counter is not found (nothing is written). A request that was made is complete when SnapshotCount has grown.
//
// The counter is kept and checked as keptClusterCounter says, so a call does not walk the media driver's counters and does
// not allocate. The window the check leaves (the driver freeing and re-using the record between the check and the
// compare-and-set) is the one Java's AtomicCounter has; the write succeeds only when that record's value is exactly
// NEUTRAL.
//
// Several goroutines may call it at the same time.
func (agent *ClusteredServiceAgent) RequestSnapshot() ToggleResult {
	id, ok := agent.keptClusterCounter(&agent.controlToggleCounter, controlToggleCounterTypeId)
	if !ok {
		return ToggleResultUnknown
	}
	if agent.counters.CompareAndSetCounterValue(id, toggleNeutral, toggleSnapshot) {
		return ToggleResultToggled
	}
	return ToggleResultBusy
}

// SnapshotCount returns the number of snapshots this member's consensus module has completed: the value of its snapshot
// counter (type SNAPSHOT_COUNTER_TYPE_ID, keyed by this member's cluster id). The consensus module adds one only after the
// snapshot's entry is in the recording log and forced, so a failed snapshot is not counted. ok is false when the counter
// is not found (yet). The counter is kept as for ElectionState.
//
// Several goroutines may call it at the same time.
func (agent *ClusteredServiceAgent) SnapshotCount() (int64, bool) {
	id, ok := agent.keptClusterCounter(&agent.snapshotCounter, snapshotCounterTypeId)
	if !ok {
		return 0, false
	}
	return agent.counters.GetCounterValue(id), true
}
