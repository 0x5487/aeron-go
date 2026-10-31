package counters

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// The conductor goroutine closes a ReadableCounter while the application polls IsClosed (Java: volatile isClosed).
// Run with -race: a plain bool is a data race.
func TestReadableCounterCloseIsVisibleAcrossGoroutines(t *testing.T) {
	t.Parallel()
	rc := &ReadableCounter{}
	assert.False(t, rc.IsClosed())

	closed := make(chan struct{})
	go func() {
		rc.Close()
		close(closed)
	}()
	assert.Eventually(t, rc.IsClosed, 5*time.Second, 100*time.Microsecond)
	<-closed
	assert.True(t, rc.IsClosed())
}
