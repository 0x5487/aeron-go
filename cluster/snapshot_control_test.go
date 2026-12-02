package cluster

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lirm/aeron-go/aeron/counters"
)

// Control toggle codes as the consensus module's ClusterControl.ToggleState defines them, written as literals so the
// tests do not take them from the code under test.
const (
	litInactive = 0
	litNeutral  = 1
	litSuspend  = 2
	litSnapshot = 4
	litShutdown = 5

	// litSnapshotCounter is the type id of the snapshot counter (AeronCounters.CLUSTER_SNAPSHOT_COUNTER_TYPE_ID).
	litSnapshotCounter = 205
)

func (r *electionRecords) value(id int32) int64 {
	return r.vals.GetInt64Volatile(id * counters.CounterLength)
}

func TestRequestSnapshotTogglesNeutralToSnapshot(t *testing.T) {
	t.Parallel()
	const clusterID = int32(7)
	rec := newElectionRecords(t, 2)
	rec.set(0, commitPosCounterTypeId, clusterID, 1, 100)
	rec.set(1, 202, clusterID, 2, litNeutral)
	agent := electionAgent(t, clusterID, rec.reader)

	assert.Equal(t, ToggleResultToggled, agent.RequestSnapshot())

	assert.EqualValues(t, litSnapshot, rec.value(1), "SNAPSHOT written into the control toggle")
	assert.EqualValues(t, 100, rec.value(0), "no other counter touched")
}

func TestRequestSnapshotIsBusyWhenTheToggleIsNotNeutral(t *testing.T) {
	t.Parallel()
	const clusterID = int32(7)
	tests := []struct {
		name  string
		value int64
	}{
		{"inactive: follower or election", litInactive},
		{"suspend pending", litSuspend},
		{"snapshot already requested", litSnapshot},
		{"shutdown pending", litShutdown},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rec := newElectionRecords(t, 1)
			rec.set(0, 202, clusterID, 2, tt.value)
			agent := electionAgent(t, clusterID, rec.reader)

			assert.Equal(t, ToggleResultBusy, agent.RequestSnapshot())

			assert.Equal(t, tt.value, rec.value(0), "the toggle is left as it was")
		})
	}
}

func TestRequestSnapshotIsUnknownWithoutTheCounterOfThisCluster(t *testing.T) {
	t.Parallel()
	const clusterID = int32(7)
	tests := []struct {
		name  string
		setup func(rec *electionRecords)
	}{
		{"no counters", func(rec *electionRecords) {}},
		{"only another cluster's control toggle", func(rec *electionRecords) {
			rec.set(0, 202, 9, 2, litNeutral)
		}},
		{"this cluster's counter of another type", func(rec *electionRecords) {
			rec.set(0, litSnapshotCounter, clusterID, 2, litNeutral)
			rec.set(1, 202, 9, 3, litNeutral)
		}},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rec := newElectionRecords(t, 2)
			tt.setup(rec)
			before := []int64{rec.value(0), rec.value(1)}
			agent := electionAgent(t, clusterID, rec.reader)

			assert.Equal(t, ToggleResultUnknown, agent.RequestSnapshot())

			assert.Equal(t, before, []int64{rec.value(0), rec.value(1)}, "no counter is written")
		})
	}
}

// Several goroutines ask at once: the toggle is compare-and-set, so exactly one is told toggled and the rest busy. A
// fresh agent and counters per round, all released together by a closed channel.
func TestRequestSnapshotFromManyGoroutinesTogglesOnce(t *testing.T) {
	t.Parallel()
	const clusterID = int32(7)
	const callers = 8
	for round := 0; round < 2000; round++ {
		rec := newElectionRecords(t, 1)
		rec.set(0, 202, clusterID, 2, litNeutral)
		agent := electionAgent(t, clusterID, rec.reader)

		start := make(chan struct{})
		var wg sync.WaitGroup
		results := make([]ToggleResult, callers)
		for i := range results {
			i := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				results[i] = agent.RequestSnapshot()
			}()
		}
		close(start)
		wg.Wait()

		toggled := 0
		for _, r := range results {
			switch r {
			case ToggleResultToggled:
				toggled++
			default:
				require.Equal(t, ToggleResultBusy, r, "round %d", round)
			}
		}
		require.Equal(t, 1, toggled, "round %d: exactly one caller toggles", round)
		require.EqualValues(t, litSnapshot, rec.value(0))
	}
}

// The kept control toggle is checked before it is written: a record the driver freed and re-allocated is not written, the
// counter is looked up again.
func TestRequestSnapshotDoesNotWriteAReusedCounterId(t *testing.T) {
	t.Parallel()
	const clusterID = int32(7)
	tests := []struct {
		name string
		// reuse is applied after the first call; the real control toggle is then at record 0, with value neutral.
		reuse func(rec *electionRecords)
	}{
		{"same type and cluster, other registration id", func(rec *electionRecords) {
			rec.set(1, 202, clusterID, 99, litNeutral)
		}},
		{"another type", func(rec *electionRecords) {
			rec.set(1, litSnapshotCounter, clusterID, 99, litNeutral)
		}},
		{"another cluster", func(rec *electionRecords) {
			rec.set(1, 202, 9, 99, litNeutral)
		}},
		{"freed", func(rec *electionRecords) { rec.free(1) }},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rec := newElectionRecords(t, 2)
			rec.set(0, commitPosCounterTypeId, clusterID, 1, 100)
			rec.set(1, 202, clusterID, 2, litNeutral)
			agent := electionAgent(t, clusterID, rec.reader)
			require.Equal(t, ToggleResultToggled, agent.RequestSnapshot())

			tt.reuse(rec)
			rec.set(0, 202, clusterID, 3, litNeutral)
			reused := rec.value(1)

			assert.Equal(t, ToggleResultToggled, agent.RequestSnapshot())

			assert.Equal(t, reused, rec.value(1), "the record of the reused id is not written")
			assert.EqualValues(t, litSnapshot, rec.value(0), "the new control toggle is")
		})
	}
}

func TestSnapshotCountReadsTheCounterOfThisCluster(t *testing.T) {
	t.Parallel()
	const clusterID = int32(7)
	rec := newElectionRecords(t, 4)
	rec.set(0, 202, clusterID, 1, 11)
	rec.set(1, litSnapshotCounter, 9, 2, 22)
	rec.set(2, litSnapshotCounter, clusterID, 3, 3)
	agent := electionAgent(t, clusterID, rec.reader)

	got, ok := agent.SnapshotCount()
	require.True(t, ok)
	assert.EqualValues(t, 3, got, "this cluster's snapshot counter, not another cluster's or another type's")

	rec.vals.PutInt64(2*counters.CounterLength, 4)
	got, ok = agent.SnapshotCount()
	require.True(t, ok)
	assert.EqualValues(t, 4, got, "the next call reads the counter, not a copy")
}

func TestSnapshotCountIsUnknownWithoutTheCounterOfThisCluster(t *testing.T) {
	t.Parallel()
	const clusterID = int32(7)
	tests := []struct {
		name  string
		setup func(rec *electionRecords)
	}{
		{"no counters", func(rec *electionRecords) {}},
		{"another cluster's only", func(rec *electionRecords) { rec.set(0, litSnapshotCounter, 9, 1, 5) }},
		{"another type's only", func(rec *electionRecords) { rec.set(0, 202, clusterID, 1, 5) }},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rec := newElectionRecords(t, 1)
			tt.setup(rec)
			agent := electionAgent(t, clusterID, rec.reader)

			got, ok := agent.SnapshotCount()

			assert.False(t, ok)
			assert.Zero(t, got)
		})
	}
}

func TestSnapshotCountDoesNotReadAReusedCounterId(t *testing.T) {
	t.Parallel()
	const clusterID = int32(7)
	tests := []struct {
		name      string
		reuse     func(rec *electionRecords)
		wantValue int64
		wantOk    bool
	}{
		{"other registration id, the counter of this cluster at record 0", func(rec *electionRecords) {
			rec.set(0, litSnapshotCounter, clusterID, 98, 50)
			rec.set(1, litSnapshotCounter, clusterID, 99, 60)
		}, 50, true},
		{"freed", func(rec *electionRecords) { rec.free(1) }, 0, false},
		{"another type", func(rec *electionRecords) { rec.set(1, 202, clusterID, 99, 50) }, 0, false},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rec := newElectionRecords(t, 2)
			rec.set(0, commitPosCounterTypeId, clusterID, 1, 100)
			rec.set(1, litSnapshotCounter, clusterID, 2, 7)
			agent := electionAgent(t, clusterID, rec.reader)
			got, ok := agent.SnapshotCount()
			require.True(t, ok)
			require.EqualValues(t, 7, got)

			tt.reuse(rec)
			got, ok = agent.SnapshotCount()

			assert.Equal(t, tt.wantOk, ok)
			assert.Equal(t, tt.wantValue, got)
		})
	}
}

// Each method keeps its own counter: SnapshotCount's kept snapshot counter is not replaced by RequestSnapshot looking up
// the control toggle. Record 0 becomes a second snapshot counter of this cluster after the first call; a lookup would take
// it (lowest id), the kept record 2 is still valid and is what is read.
func TestSnapshotCountKeepsItsOwnCounterAcrossRequestSnapshot(t *testing.T) {
	t.Parallel()
	const clusterID = int32(7)
	rec := newElectionRecords(t, 3)
	rec.set(0, commitPosCounterTypeId, clusterID, 1, 100)
	rec.set(1, 202, clusterID, 2, litNeutral)
	rec.set(2, litSnapshotCounter, clusterID, 3, 5)
	agent := electionAgent(t, clusterID, rec.reader)
	got, ok := agent.SnapshotCount()
	require.True(t, ok)
	require.EqualValues(t, 5, got)

	rec.set(0, litSnapshotCounter, clusterID, 4, 77)
	require.Equal(t, ToggleResultToggled, agent.RequestSnapshot())
	got, ok = agent.SnapshotCount()

	require.True(t, ok)
	assert.EqualValues(t, 5, got, "the snapshot counter kept before, not the one a new lookup finds")
}

func TestToggleResultString(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "toggled", ToggleResultToggled.String())
	assert.Equal(t, "busy", ToggleResultBusy.String())
	assert.Equal(t, "unknown", ToggleResultUnknown.String())
}
