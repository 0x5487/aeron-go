package cluster

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/stretchr/testify/require"
)

// newAgentWithoutDriver calls NewClusteredServiceAgent with no driver running:
// the connect gives up after a short MediaDriverTimeout, so the call returns
// the driver error after everything it does before connecting.
func newAgentWithoutDriver(t *testing.T, clusterDir string) error {
	t.Helper()
	opts := NewOptions()
	opts.ClusterDir = clusterDir
	aeronCtx := aeron.NewContext().AeronDir(t.TempDir()).MediaDriverTimeout(10 * time.Millisecond)
	_, err := NewClusteredServiceAgent(aeronCtx, opts, &timerRecorder{})
	return err
}

func TestNewClusteredServiceAgent_CreatesClusterDir(t *testing.T) {
	t.Parallel()
	missing := filepath.Join(t.TempDir(), "a", "b", "cluster")

	err := newAgentWithoutDriver(t, missing)

	require.Error(t, err, "no driver runs, connect must fail")
	require.ErrorIs(t, err, aeron.ErrDriverTimeout)
	require.DirExists(t, missing)
}

func TestNewClusteredServiceAgent_ExistingClusterDir(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	marker := filepath.Join(dir, "keep.txt")
	require.NoError(t, os.WriteFile(marker, []byte("x"), 0o600))

	err := newAgentWithoutDriver(t, dir)

	require.ErrorIs(t, err, aeron.ErrDriverTimeout)
	require.FileExists(t, marker)
}

func TestNewClusteredServiceAgent_FileInTheWay(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "cluster")
	require.NoError(t, os.WriteFile(file, []byte("x"), 0o600))

	err := newAgentWithoutDriver(t, file)

	require.Error(t, err)
	require.NotErrorIs(t, err, aeron.ErrDriverTimeout)
	require.ErrorContains(t, err, file)
	require.ErrorContains(t, err, "cluster directory")
}
