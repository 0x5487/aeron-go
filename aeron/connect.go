package aeron

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/lirm/aeron-go/aeron/counters"
	rb "github.com/lirm/aeron-go/aeron/ringbuffer"
	"github.com/lirm/aeron-go/aeron/util/memmap"
)

// ErrDriverTimeout is wrapped by the error Connect returns when no live media driver showed up within the context's
// MediaDriverTimeout.
var ErrDriverTimeout = errors.New("aeron: media driver timeout")

const (
	// cncCreationPollInterval is how long Connect waits between looks at a cnc file the driver has not created or
	// populated yet; cncAwaitingPollInterval is the wait while the driver is initialising a file it has created (Java
	// Configuration.IDLE_SLEEP_DEFAULT_MS and AWAITING_IDLE_SLEEP_MS).
	cncCreationPollInterval = 16 * time.Millisecond
	cncAwaitingPollInterval = time.Millisecond

	// staleCncRetryInterval is how long Connect waits after it found the heartbeat of a previous driver in the cnc file.
	staleCncRetryInterval = 100 * time.Millisecond
)

func driverTimeoutError(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrDriverTimeout, fmt.Sprintf(format, args...))
}

// connectToDriver waits until the cnc file holds the heartbeat of a live driver and returns it mapped. It follows Java
// Aeron.Context.connectToDriver: a cnc file left by a previous driver is released and looked at again, because a
// restarting driver deletes and recreates it. The file is opened and its size read through one handle (counters.MapFile),
// so a driver deleting or truncating it between a separate size check and the open cannot make Connect fail. Everything
// it gives up on is unmapped before it returns or retries.
func connectToDriver(ctx *Context) (*counters.MetaDataFlyweight, *memmap.File, error) {
	path := ctx.CncFileName()
	deadline := ctx.clock().Add(ctx.mediaDriverTo)
	driverTimeoutMs := ctx.mediaDriverTo.Milliseconds()

	for {
		meta, cnc, err := counters.MapFile(path)
		switch {
		case errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission):
			// The driver has not created the file yet, or is deleting and recreating it (Java ignores
			// NoSuchFileException and AccessDeniedException the same way).
			if ctx.clock().After(deadline) {
				return nil, nil, driverTimeoutError("cnc file not created: %s", path)
			}
			ctx.sleep(cncCreationPollInterval)
			continue
		case errors.Is(err, counters.ErrCncTooShort):
			if ctx.clock().After(deadline) {
				return nil, nil, driverTimeoutError("cnc file is created but not populated: %s", path)
			}
			ctx.sleep(cncCreationPollInterval)
			continue
		case errors.Is(err, counters.ErrCncNotInitialised):
			if ctx.clock().After(deadline) {
				return nil, nil, driverTimeoutError("cnc file is created but not initialised: %s", path)
			}
			ctx.sleep(cncAwaitingPollInterval)
			continue
		case err != nil:
			return nil, nil, err
		}

		if !meta.FileLengthSufficient(cnc.GetMemorySize()) {
			_ = cnc.Close()
			if ctx.clock().After(deadline) {
				return nil, nil, driverTimeoutError("cnc file not complete: %s", path)
			}
			ctx.sleep(cncAwaitingPollInterval)
			continue
		}

		var toDriver rb.ManyToOne
		toDriver.Init(meta.ToDriverBuf.Get())

		for toDriver.ConsumerHeartbeatTime() == 0 {
			if ctx.clock().After(deadline) {
				_ = cnc.Close()
				return nil, nil, driverTimeoutError("no driver heartbeat detected: %s", path)
			}
			ctx.sleep(cncAwaitingPollInterval)
		}

		now := ctx.clock()
		if toDriver.ConsumerHeartbeatTime() < now.UnixMilli()-driverTimeoutMs {
			_ = cnc.Close()
			if now.After(deadline) {
				return nil, nil, driverTimeoutError("no driver heartbeat detected: %s", path)
			}
			ctx.sleep(staleCncRetryInterval)
			continue
		}

		return meta, cnc, nil
	}
}
