package client

import (
	"context"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func missingDriverContext(t *testing.T, timeout time.Duration) *aeron.Context {
	t.Helper()
	return aeron.NewContext().AeronDir(t.TempDir() + "/no-driver").MediaDriverTimeout(timeout)
}

func testOptions() *Options {
	opts := NewOptions()
	opts.IngressChannel = "aeron:udp?endpoint=localhost:20110"
	return opts
}

// With no driver and a driver timeout of an hour, the wait ends with the caller's context.
func TestNewAeronClusterContextStopsWhenTheContextIsDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	type result struct {
		ac  *AeronCluster
		err error
	}
	done := make(chan result, 1)
	go func() {
		ac, err := NewAeronClusterContext(ctx, missingDriverContext(t, time.Hour), testOptions(), &listenerRecorder{})
		done <- result{ac, err}
	}()

	cancel()

	select {
	case r := <-done:
		assert.Nil(t, r.ac)
		require.ErrorIs(t, r.err, context.Canceled)
		assert.NotErrorIs(t, r.err, aeron.ErrDriverTimeout)
	case <-time.After(10 * time.Second):
		t.Fatal("NewAeronClusterContext kept waiting for the media driver after its context was done")
	}
}

// NewAeronCluster has no context to stop it: it gives up at the driver timeout, as before.
func TestNewAeronClusterGivesUpAtTheDriverTimeout(t *testing.T) {
	ac, err := NewAeronCluster(missingDriverContext(t, 50*time.Millisecond), testOptions(), &listenerRecorder{})

	assert.Nil(t, ac)
	assert.ErrorIs(t, err, aeron.ErrDriverTimeout)
}
