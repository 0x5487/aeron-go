# Changelog

This is the trading-poc fork of [lirm/aeron-go](https://github.com/lirm/aeron-go), branch `master`. It keeps the upstream
module path; trading-poc consumes it with `replace github.com/lirm/aeron-go => github.com/0x5487/aeron-go <commit>`. It lists the
changes the fork carries on top of upstream (last upstream merge: 8b05ad1, pull request #110). Every change records why
it was made and where it was found (trading-poc experiments under `docs/labs/aeron/`, tickets under `docs/tickets/`).

## Unreleased

### Added

- **cluster client: `NewAeronClusterContext(ctx, aeronCtx, options, listener)` stops the wait for a media driver when `ctx` is done** (trading-poc cloud-dev 08).
  - Why: `NewAeronCluster` connects to the driver through `aeron.Connect`, which waits up to `MediaDriverTimeout` for a live driver; a trading-poc writer told to stop while its driver was missing could not leave that wait (riskwatch shutdown test `rw-N.log did not exit`). `NewAeronClusterContext` connects with `aeron.ConnectContext`, so the wait ends with an error wrapping `ctx.Err()` as soon as `ctx` is done (see `ConnectContext`). `NewAeronCluster` is `NewAeronClusterContext(context.Background(), ...)`: it cannot be stopped, and since the `Connect` change (cloud-dev 08) it waits up to `MediaDriverTimeout` for a live driver instead of failing at once when `cnc.dat` is missing or stale. Also: when the egress subscription cannot be added, the Aeron client the function opened is now closed (it was left open with its `cnc.dat` mapped).
  - Java correspondence: Java's `AeronCluster` connect builds on `Aeron.connect`, which a thread interrupt stops (`CommonContext.sleep`, `CommonContext.java:1393-1404`); the Go form is a context. Not changed: the Archive client (`archive.NewArchive`) and the clustered service agent also connect through `aeron.Connect` without a context; they connect at start only and keep waiting up to `MediaDriverTimeout`.
- **client: `ConnectContext(ctx, c)` stops the wait for a media driver when `ctx` is done** (trading-poc cloud-dev 08).
  - Why: `Connect` now waits up to `MediaDriverTimeout` for a live driver, and it could not be stopped: a trading-poc process told to stop while its driver was missing kept waiting (30 s) before it could exit, which failed the riskwatch shutdown test (`rw-N.log did not exit`) and slows every restart that happens while a driver is down.
  - `ConnectContext` stops at its wait points: before each look at the cnc file and during every sleep between looks (the sleep selects on `ctx.Done()`, so it does not run its interval out), it returns an error wrapping `ctx.Err()` (`errors.Is(err, context.Canceled)` or `context.DeadlineExceeded`, never `ErrDriverTimeout`) and nothing stays mapped. A connect that has already found a live driver returns success even if `ctx` is done by then. `Connect(c)` is `ConnectContext(context.Background(), c)`. `ctx` only bounds the wait; an `Aeron` that is returned does not depend on it.
  - Java correspondence: Java's `CommonContext.sleep` (`CommonContext.java:1393-1404`) turns an interrupt of the connecting thread into `AeronException("unexpected interrupt")`, so a Java connect is stopped by interrupting its thread; the Go form of that is a context. Difference: Java's exception is not the `DriverTimeoutException`, here the error wraps the context's error and never `ErrDriverTimeout`.

- **cluster: `ClusteredServiceAgent.RequestSnapshot()` and `SnapshotCount()`; `counters.AtomicCounter.CompareAndSet`** (trading-poc cloud-perf 110/156).
  - Why: trading-poc takes periodic snapshots so a restart replays a short log. Open-source Aeron has no snapshot interval; a member has to trigger the snapshot itself and know that it completed. Found with `ClusterTool snapshot` on the DEV cluster (`docs/labs/snapshot-retention/01`).
  - `RequestSnapshot()` compare-and-sets the consensus module's control toggle counter (type 202, key begins with the member's cluster id) from NEUTRAL (1) to SNAPSHOT (4) and returns `ToggleResultToggled`, `ToggleResultBusy` (toggle not NEUTRAL, value unchanged) or `ToggleResultUnknown` (counter not found). `SnapshotCount()` returns the value of the snapshot counter (type 205), which the consensus module raises only after the snapshot entry is in the recording log and forced; `false` when the counter is not found. `ToggleResult.String()` gives `toggled`/`busy`/`unknown`.
  - The 202 and 205 counters are kept and re-validated exactly as the election state counter (type 207) was: kept id plus registration id, constant-time check before each use, re-lookup when it fails. The three share `keptClusterCounter`; `ElectionState()` behaves as before. `counters.Reader.CompareAndSetCounterValue` is new (ids outside the buffer are never written), `AtomicCounter.CompareAndSet` uses it.
  - Java correspondence: `RequestSnapshot` is `ClusterControl.ToggleState.SNAPSHOT.toggle` (`controlToggle.compareAndSet(NEUTRAL.code(), code())`, `ClusterControl.java`), the same toggle `ClusterTool snapshot` and the admin request use (`ConsensusModuleAgent.java`). Differences: only SNAPSHOT is implemented (no SUSPEND, RESUME, SHUTDOWN, ABORT, no RESUME-from-SUSPEND special case, no node control toggle); Java holds an `AtomicCounter` and never re-checks it, the fork re-validates the kept id before every call; `Busy` covers INACTIVE (follower, election) as well as pending actions, as Java's boolean does.

### Changed

- **client: the client conductor goroutine no longer calls `runtime.LockOSThread()`** (trading-poc go-cpu 01).
  - Why: the conductor sleeps in its idle strategy (default 4 ms); a goroutine locked to an OS thread makes the Go runtime hand that thread off and wake it again on every park (`stoplockedm`/`startlockedm`, one futex each), about 250 times a second per client. A 30 s CPU profile of trading-poc DEV members showed `runtime.futex` at 54-62% of the Go process CPU, `startlockedm`/`stoplockedm` about 28% of it. Locking does not make the goroutine faster: Go does not pin a thread to a CPU.
  - Java correspondence: Java starts the conductor with `AgentRunner.startOnThread` (`Aeron.java:174`): one agent, one thread, because a thread is Java's only unit of execution. The Go counterpart of that thread is the goroutine `Start` already launches. Difference: nothing in Java corresponds to `LockOSThread`, so it is removed; the conductor goroutine runs on whichever thread the scheduler gives it.
  - Side effect: stopping a conductor no longer ends an OS thread. `systests` `startProcess` (Pdeathsig fires when the thread that forked the child ends) does not depend on that: it forks from a goroutine of its own that locks its thread until the child ended; only its comments changed.

### Fixed

- **cluster: `ClusteredServiceAgent` manages session egress publications by role and closes them on session close, step-down, and termination** (DEV egress-close).
  - Why: `newContainerClientSession` opened the egress publication unconditionally on creation (including on followers, during log replay, and when loading snapshots), and `onSessionClose`, `closeLog`, `joinActiveLog`, and `terminate` never closed it. Closed sessions left `ACTIVE` publications on the member's media driver; because Aeron shares publications by `(endpoint, stream)` and checks `term-length` (`PublicationParams.java:283, 309-317`, `DriverConductor.java:659, 674-682, 1837-1858`), a client reconnecting with a different `term-length` failed with `existing publication has different 'term-length'`. Restarting a member reopened the stale publications during snapshot/log replay as well.
  - Now `newContainerClientSession` leaves `response == nil` (including in `snapshotLoader`), `onSessionOpen` calls `session.connect` only when `agent.role == Leader`, `joinActiveLog` calls `disconnectEgress` at entry when `event.role != Leader` and connects existing sessions at exit only when `event.role == Leader && !event.isStartup`, `onSessionClose` calls `session.disconnect()` before `service.OnSessionClose`, `closeLog` and `terminate` call `disconnectEgress()`, and `offerToSession` returns `aeron.NotConnected` (`-1`) when `publication == nil` in `Leader` mode (`Follower` still returns `ClientSessionMockedOffer`). `connect` logs `*aeron.RegistrationError` at Warning level, increments `errorCounter` (if set), and leaves `response == nil` instead of failing the open/join; non-registration errors are returned. When `joinActiveLog` hits a non-registration error while connecting sessions, it rolls back only the publications opened during that `joinActiveLog` (preserving pre-existing `Leader` connections) before returning without changing `role`; `pollServiceAdapter` logs any `joinActiveLog` error at Error level (with `Role.String()`, `isStartup`, `logPosition`, `logSessionId`, `logStreamId`, and `error`) and increments `errorCounter`. `agent.sessions` is now `map[int64]*containerClientSession` (`getClientSession` returns untyped `nil, false` when missing). `systests/driver` adds `StartMediaDriverWithJar(jarPath)` so `cluster` tests start the media driver without `os.Chdir`.
  - Java correspondence: follows `ClusteredServiceAgent.java` (`:240`, `:523-529`, `:563`, `:614-624`, `:666-674`, `:812`, `:816-821`, `:826-829`, `:869-878`) and `ContainerClientSession.java` (`:38-50`, `:101-115`, `:127-131`).
  - Differences from Java: (1) `Options` has no `IsRespondingService` field — `aeron-go` treats every service as responding (equivalent to Java's `RESPONDER_SERVICE_DEFAULT = true`), avoiding the Go struct-literal zero-value `false` trap; (2) Java calls `disconnectEgress` in `onClose()` only when `!ctx.ownsAeronClient()` (otherwise `ctx.close()` closes `aeron`), whereas `aeron-go` has no `onClose`/`Close` and `StartAndRun` does not close `aeronClient`, so `terminate()` calls `disconnectEgress()` directly; (3) `isClosing`/`markClosing`/`resetClosing` and `ClientSession.IsClosing()` remain unimplemented (`closeClientSession`'s existing TODO is unchanged), and `ClientSession` still has only `Offer` (no vector `Offer` or `TryClaim`); (4) in Java, an exception thrown by `joinActiveLog` escapes `doWork()` (`ClusteredServiceAgent.java:248-282, 1133-1144`) and is recorded and counted by `AgentRunner`'s error handler (`ClusteredServiceContainer.java:129`) while the agent continues running; here `pollServiceAdapter` logs and increments `errorCounter` directly with the same effect; (5) Java's connect loop in `joinActiveLog` does not roll back on an exception (the publications it opened before the failure stay open), whereas `joinActiveLog` here closes the publications it opened in that call, so a member that failed to become `Leader` holds no egress publication, and pre-existing `Leader` sessions stay intact.

- **cluster: `NewClusteredServiceAgent` creates `options.ClusterDir` before it connects** (trading-poc cloud-dev 13).
  - Why: after a reset deploy the Go service started before the Java consensus module had created the cluster directory, and `NewClusterMarkFile` failed with `open .../cluster-mark-service-N.dat: no such file or directory`; the service exited and systemd restarted it (found on DEV, `NRestarts=1`). `os.MkdirAll(options.ClusterDir, 0o755)` now runs after the parameter checks and before `aeron.Connect`; an existing directory is fine, and a failure (a file in the way, no permission) returns `cluster directory <path>: <cause>`.
  - Java correspondence: `ClusteredServiceContainer.Context.conclude()` calls `IoUtil.ensureDirectoryExists(clusterDir, "cluster")` before it creates the mark file (`ClusteredServiceContainer.java:883-884`). Difference: Java also ensures a separate mark file directory (`markFileDir`); aeron-go has no such option, the mark file lives in the cluster directory.

- **archive: `NewArchive` returns a connect failure without writing an Error line of its own, and the connect handshake reports an Archive error only through the returned error** (trading-poc cloud-perf 160).
  - Why: a failed connect was reported twice, as the returned error and as an Error line (`Connect failed: ...`, `ConnectRequest failed: ...`, `Resolving channel endpoint ... failed`); when the Archive answered with an error, `ConnectionControlFragmentHandler` also called `Listeners.ErrorListener`, whose default (`LoggingErrorListener`) wrote a further Error line. trading-poc opens a short-lived Archive client for every snapshot purge, where a busy Archive is a failure that recovers on the next round and the caller (not the library) decides the log level and counts it. Found while reviewing `snapretention`'s purge client.
  - Dropped the five `logger.Errorf`/`Error` calls in `NewArchive` (and the dead `state != Connected` branch, which the loop above cannot leave with no error); the `(Auth)ConnectRequest` error now names its step (`connect request: ...`, `auth connect request: ...`, `%w` keeps the cause). Errors that have no caller to return to (undecodable messages, `LoggingErrorListener` itself) are unchanged.
  - Also in `ConnectionControlFragmentHandler`: a response in an unexpected state set the error and then fell through and marked the connection `Connected` with the error cleared; it now returns. The handler accepts the response after a challenge (state `Challenged`) as the connect answer, as before.
  - Java correspondence: `AeronArchive.connect` closes what it opened with `quietClose` and rethrows the exception without logging (`AeronArchive.java:332-337` -> `AsyncConnect.close` `:3873-3892` -> `Context.close` `:3694-3700`, which closes the Aeron client when it owns it); an asynchronous error goes to `Context.errorHandler`. Not changed: `NewArchive` already released the Aeron client, subscription and publication of a failed connect (a deferred `Close()` since upstream `60fe11b`); tests now cover it. Difference: that `Close()` first sends a close-session request for session 0 when the request publication exists; Java's `AsyncConnect.close` sends none (the request is not delivered and its result is ignored).
- **ringbuffer: `ManyToOne.Init` panics when the data capacity is not a power of two** (trading-poc cloud-perf 160).
  - Why: `Init` called `util.IsPowerOfTwo` and dropped the result, so a to-driver buffer of another size was used with a wrong index mask. Found reading `aeron/ringbuffer/manytoone.go` while reviewing the Archive connect path; the driver always gives a valid size, so it did not trigger.
  - The panic message is Agrona's: `capacity must be a positive power of 2 + TRAILER_LENGTH: capacity=<buffer length>`, with the whole buffer length including the trailer.
  - Java correspondence: Agrona `RingBufferDescriptor.checkCapacity` (`agrona/src/main/java/org/agrona/concurrent/ringbuffer/RingBufferDescriptor.java`, github.com/real-logic/agrona) throws `IllegalArgumentException` with that message when `capacity - TRAILER_LENGTH` is not a power of two (checked against the GitHub source, which is not in the local tree). Difference: a Go panic instead of the exception, as the existing `capacity <= 0` check; Agrona's `minCapacity` check has no counterpart.

- **client: `Connect` waits for a live media driver instead of mapping whatever `cnc.dat` is there** (trading-poc cloud-dev 08).
  - Why: clients attached to a stale `cnc.dat` while the driver restarted. After `restart` of the trading-poc back end, `oms-a` and `me-a` mapped the previous driver's cnc file (the new driver, started with `aeron.dir.delete.on.start=true`, had not recreated it yet), the conductor then failed with `MediaDriver keepalive ... age=... > timeout=...` about 0.5 s later, and systemd restarted the service. Found when deploying cloud-perf 110 to the DEV VMs. The Archive client and the clustered service agent connect through `aeron.Connect` and benefit as well.
  - `Connect` now follows Java `Aeron.Context.connectToDriver` (`Aeron.java:2021-2072`) and `CommonContext.awaitCncFileCreation`, with `MediaDriverTimeout` as the deadline and as the freshness threshold: wait until `cnc.dat` exists and holds its meta data; wait until the driver wrote the version; check the file holds every declared buffer (`CncFileDescriptor.isCncFileLengthSufficient`, new `MetaDataFlyweight.FileLengthSufficient`); wait until the to-driver ring buffer's consumer heartbeat is non-zero; if it is older than `now - MediaDriverTimeout`, unmap the file, wait 100 ms and map again (a restarting driver recreates the file). On deadline it returns an error wrapping the new `aeron.ErrDriverTimeout` (`errors.Is`), with the Java messages (`cnc file not created`, `no driver heartbeat detected`, ...). A live driver is connected to without delay. A cnc file that does not exist now makes `Connect` wait up to `MediaDriverTimeout` instead of failing at once.
  - Every mapping `Connect` gives up on is unmapped: also the mapping `counters.MapFile` left behind on a version mismatch, and the one `Connect` left behind when the to-clients buffer was rejected. `counters.MapFile` returns the new `counters.ErrCncNotInitialised` for version 0 and the new `counters.ErrCncTooShort` for an empty file or one shorter than `counters.MetaDataLength` (`memmap.MapExisting` returns the new `memmap.ErrEmptyFile` for size 0). `Connect` treats a missing file, a permission error (Java ignores `NoSuchFileException` and `AccessDeniedException`), an empty or too short file and version 0 as "the driver is not ready" and keeps waiting under the same deadline, so a driver that deletes or truncates and rewrites the file at any moment cannot make it fail; any other error opening the file (for example `ENOTDIR`) is returned as it is, as Java throws `AeronException`. `memmap.File.Close` now removes the mapping from the registry it keeps (every map and unmap cycle left an entry behind, and the retry loop maps the file every 100 ms while it waits); closing a mapping twice returns an error instead of panicking.
  - Differences from Java: (1) the clock and sleep are fields of `Context` (tests replace them; no real waiting); (2) the error is a sentinel wrapped with `%w`, not `DriverTimeoutException`; (3) the "file too short for the declared buffers" path also honours the deadline, Java retries it without one and can loop forever; (4) the cnc version must equal `counters.CurrentCncVersion` as before, Java compares major and requires `minor >=`; a mismatch is final, as in Java. (5) the file is opened and sized through one handle in `counters.MapFile` instead of Java's separate existence/length check followed by the open; the outcomes are the same (wait), without the window between the two steps.

- **cluster: snapshot awaits Archive recording completion, acks failures with `NullValue`, and stops on truncated snapshot image** (cloud-perf 111).
  - `ClusteredServiceAgent.takeSnapshot` now calls `awaitRecordingComplete` after `service.OnTakeSnapshot(pub)`, reusing the `counterId` returned by `awaitRecordingId` (`ClusteredServiceAgent.java:982, 997-1015`). It waits with no timeout until the recording position counter reaches `pub.Position()`, idling and polling `arch.PollForErrorResponse()`, and returns an error if the Archive reports an error or the recording counter is no longer active.
  - When `takeSnapshot` fails, `onServiceAction` (`ackSnapshot`) still sends `serviceAckRequest` with `relevantId = NullValue` (instead of dropping the ack and stalling the consensus module), logs one Error line carrying `logPos`, `leadershipTermId`, and `error`, and increments the clustered service error counter (type id 215, keyed by `clusterId` and `serviceId`, allocated in `NewClusteredServiceAgent` and closed in `terminate`; `aeron/counters.AtomicCounter` gains `GetAndAdd` and `Increment`).
  - Differences from Java: (1) on Archive `STORAGE_SPACE`, Java throws `AgentTerminationException` (`ClusteredServiceAgent.java:988-991`); because the fork's Archive error responses do not expose structured error codes, all snapshot failures follow the `NullValue` ack + Error log + error counter path; (2) the service error counter label omits version info (`"Cluster Container Errors - clusterId=... serviceId=..."`), whereas Java's `ClusterCounters.allocateServiceErrorCounter` appends version and commit metadata.
  - `loadSnapshotImage` returns `"snapshot ended unexpectedly"` when a poll yields `0` fragments and `img.IsClosed()` (`ClusteredServiceAgent.java:941-948`), preventing an infinite loop on a truncated snapshot recording.

- **cluster client: Challenge decode error log text; gofmt; archive marshaller comment** (trading-poc perp-dev 10-23).
  The Challenge branch of `AeronCluster.onFragment` logged "new leader event decode error"; it now logs "challenge decode
  error" (the NewLeaderEvent branch keeps its text). `gofmt -w` on the files `gofmt -l` listed (format only). The
  `archive.Proxy.marshaller` comment now states the current fact: one per `Archive`, created in `NewArchive`, used only
  under the Archive's `mtx`, so it needs no lock. No behaviour change.

- **cluster client: one marshaller per `AeronCluster`, not one per process** (trading-poc perp-dev 10-15). `cluster/client`
  kept a package variable `marshaller = codecs.NewSbeGoMarshaller()` that every `AeronCluster` of the process used for
  `sendConnectRequest` and every egress decode. `SbeGoMarshaller` writes each value into its own scratch bytes
  (`b2`/`b4`/`b8`) and then to the writer, and reads through the same scratch, with no lock. Two clients on different
  goroutines overwrote each other: one connect request's header `Version` (8) became another's `BlockLength` (16), and
  another's channel length (50) replaced `ResponseStreamId` (102). The Java consensus module read that as a
  `SessionConnectRequest` with block length 8 and took four bytes of the channel string as the credentials length, then
  died with `OutOfMemoryError` in `IngressAdapter.onMessage`. `AeronCluster` now has a `marshaller` field created in
  `NewAeronCluster`. Java's `AeronCluster` keeps its message encoders and decoders as fields (`AeronCluster.java:116-124`). The other marshallers
  (`cluster` agent, adapters, snapshot loader and taker, consensus module proxy, `archive`) already belong to one
  instance or one call and stay.
  Known gap: no test builds the client through `NewAeronCluster` (it needs a media driver), so a constructor that
  forgets the marshaller is caught only by running a real cluster client (trading-poc e2e).

- **go vet clean, no `uintptr` pointer arithmetic, systests on Aeron 1.53.3** (cloud-perf 129). `go vet ./...` reported
  18 findings; it exits 0 now and `make check` (new `Makefile`: `go vet ./...` and `go test -race ./...`, JDK 17 or later for
  the systests, trading-poc runs 25) is the fork's gate.
  - `util.Memcpy(dest, src unsafe.Pointer, length int32)` replaces the `uintptr` form and is `copy` over
    `unsafe.Slice`; the `//go:nocheckptr` is gone. Java's `UnsafeBuffer.putBytes` is `Unsafe.copyMemory(srcObject,
    srcOffset, destObject, destOffset, n)`: the object and its offset travel together so the GC sees the source, and
    the semantics are memmove. A `uintptr` held in a variable lets the GC free or (for a stack object) move what it
    points to: `StringField.Set` copied from a local `[]byte` that had no reader after the conversion. The old 8 and
    4 byte batch loops compared a batch count with a byte offset (so almost everything went byte by byte) and copied
    front to back, so a copy with dest after src and overlapping gave wrong bytes (`dest = src+1`, 16 bytes: `[0 0 1 2
    3 4 5 6 7 7 7 7 …]`); now the result equals `copy`, like Java. `MemPrint` takes `unsafe.Pointer`.
  - `unsafe.Add` replaces every `uintptr(p) + off` stored in a variable: `atomic.Buffer.PutBytes` and
    `PutBytesArray`, `flyweight` `StringField.Wrap`, `RawDataField.Wrap`, `LengthAndRawDataField.Wrap`, `logbuffer.Wrap`
    and `NewTestingLogbuffer`. `StringField.Set` copies from `unsafe.StringData(value)` and `PutBytesArray` from
    `&arr[src]`, so the source is live during the copy; both used to panic (`index out of range`) on an empty string
    or array (so did `LengthAndRawDataField.CopyString("")`), and now copy nothing. Java's `putBytes` with length 0 is
    also a no-op.
  - `atomic.MakeBuffer` no longer accepts a `uintptr` (its only caller was a test; use `unsafe.Pointer`), and an
    argument of any type it does not know (a `uintptr`, a string, an int) now panics with `atomic.MakeBuffer:
    unsupported argument type <T>` instead of silently returning a buffer with a nil pointer. An untyped `nil` still
    gives an empty buffer. Java's `UnsafeBuffer` constructors are typed (`byte[]`, `ByteBuffer`, `long`+length), so the
    compiler rejects an unknown type there; Go has `...interface{}` and rejects it at run time.
  - `StringField.Set` drops its `length > 0` guard: `util.Memcpy` already returns for `length <= 0`.
  - `ReadableCounter.isClosed` is `atomic.Bool`: the conductor goroutine sets it in the unavailable-counter handler
    while the application polls `IsClosed()`, a data race under `-race` found by the systests (Java: `volatile`).
  - `archive.Control`: the two `return` statements after a `for {}` that cannot end are deleted (`unreachable`).
  - systests: the media driver is `aeron-all-1.53.3.jar` (sha256 `4c6c8a50...3749ef2`, the version trading-poc runs)
    instead of the 1.43.0 jar, which is Java 21 bytecode and did not start on JDK 17. Aeron 1.49+ Agrona reaches
    `jdk.internal.misc.Unsafe`, so the driver gets `--add-exports=java.base/jdk.internal.misc=ALL-UNNAMED` (Aeron's own
    build adds `--add-opens` for the same package). `GetCounterFromChanOrFail` takes `*suite.Suite` (`copylocks`).
  - systests: the test media driver is forked from a goroutine that owns its OS thread until the driver ended
    (`startProcess`). `Pdeathsig` kills the child when the thread that forked it ends, and a client conductor locks its
    thread for good (`runtime.LockOSThread`), so the runtime ends that thread when the conductor stops; a driver forked
    from such a thread was killed in the middle of a test (`TestShouldGetUnavailableCounterWhenOwningClientIsClosed`
    failed in 6 of 27 runs, "Shutdown Driver..." in the test output, strace: SIGTERM right after the forking thread
    exited). `MediaDriver.Exited()` reports the end of the driver.

- **driver**: unknown driver events are logged once at Warn and skipped instead of `Fatalf` (7371f05). Drivers from
  Aeron 1.49.0 on broadcast `ON_NEXT_AVAILABLE_SESSION_ID` (0x0F0D) to every client; the Java client ignores events it
  does not know, and the fork killed the process. Found in trading-poc experiment 01.
- **conductor**: `closeAllResources` reads and clears publications, subscriptions and counters under `adminLock`
  (1f1e528). Closing a client while the conductor was processing was a data race. Found in trading-poc experiment 07.
- **publication**: `Offer`, `Offer2` and `TryClaim` over the maximum message size return the new code
  `MessageTooLong` (-6) instead of panicking (7a08d71). A cluster leader replying with an oversized message died, and
  the retried command killed the next leader too. Adds `Publication.MaxMessageLength` and `NewTestingPublication`;
  `Cluster.Offer` returns the code to the caller. Found in trading-poc experiment 04.
- **archive**: `RecordingSignalEvent` reaches the listener on every poll path; template 106 (Ping) is skipped at debug
  level instead of printing "Unexpected message type" (cb253bc). `Control.Poll` decoded the signal and dropped it, and
  `PollForErrorResponse` called the listener twice for its own session and once for foreign ones. Found in trading-poc
  experiment 05.
- **archive tests**: the mock-based unit tests run when no media driver is available (bac340b); `TestMain` returned
  before `m.Run()` and every test was skipped silently. The rotted control tests are fixed.
- **cluster client**: a closed publication of a member is made again (cloud-perf 40).
  `onNewLeaderEvent` closed only `ingressPub`, so the old leader's entry in `memberByIdMap` kept a closed but non-nil
  publication; when the leader came back to that member (1 -> 0 -> 1) `updateMemberEndpoints` and `createPublications`
  saw a non-nil publication, did not make a new one, and used the closed one, which never connects. Now a new leader
  closes the publication of every member (`member.close()`, the entry becomes nil), and a closed publication counts as
  none in `updateMemberEndpoints` and `createPublications`. Java closes the whole member table on `onNewLeader` and on
  `REDIRECT`. Found in trading-poc `docs/labs/writer-reconnect/README.md`: after each leader change a writer got no
  answer for up to 15 s and returned 504.
- **cluster client**: after `NEW_LEADER` the new leader's publication, which has not connected yet, is no longer taken
  for a disconnect. The client leaves `Connected` for the new state `AwaitNewLeaderConnection`, keeps the session,
  polls the egress, and is `Connected` again when the publication connects (`OnConnect` is not called: the session is
  the same). It waits 5 s at most (Java: `AWAIT_NEW_LEADER_CONNECTION`, `messageTimeoutNs`), then the client closes and
  `OnError` says so. Before, `Poll` called `OnDisconnect` and opened a new session at once.
- **cluster client**: both waits of the connect treat their deadline the same way (cloud-perf 40 review). The client
  waited for the connect reply while `now < deadline` and so gave up exactly at the deadline, while the wait for the
  publication gives up only after it (`now > deadline`): two waits of one client read the same instant differently. It
  now reads the egress once more at the deadline and gives up one millisecond later.
- **cluster**: `ClusteredServiceAgent.ElectionState` is safe to call from several goroutines (cloud-perf 108). The kept
  election state counter was plain fields, so the service goroutine answering a query and the bridge goroutine asking for
  its term read and wrote them at the same time. The kept counter is now one atomic pointer to a value that is never
  changed (its id and registration id together), so a caller never mixes two counters. Found in trading-poc
  `docs/tickets/cloud-perf/issues/108-bridge-active-only-when-caught-up.md`.

- **archive, cluster**: the range check of decoded protocol messages is always on, and the `RangeChecking` option is
  deleted from `archive.Options`, `cluster.Options` and `cluster/client.Options` (cloud-perf 118). The Archive client kept
  the option in a package-level variable that every `Poll` wrote and every fragment handler read, so two Archive clients
  polled from two goroutines raced on it (`-race`). The Archive default was `false`, so a control response outside its
  schema, such as an unknown `ControlResponse` code, was accepted; it is now an error for `ErrorListener`. A decode error
  ends the fragment: it is reported once, and the half-decoded value is not delivered to a listener and does not set a
  result. The cluster log adapter range-checks its manually decoded timer event, session close event and session message
  header through the generated structs it reuses, without copying the message or allocating per message. A cluster log
  entry that does not decode stops the service: an out-of-range value, an unexpected schema or template, or a body too
  short to read writes one Error line with the template id, log position, leadership term, cause and raw payload as hex,
  then panics, so neither the entry nor anything after it is applied or read. A snapshot that does not decode stops the
  start the same way, and any other snapshot loader error ends the start instead of being ignored. A snapshot marker
  whose type is not this service's ends the snapshot load, so the sessions after it are not added to the agent. Found
  in trading-poc cloud-perf 118.

### Added

- **aeron**: `FindPublication`, `FindSubscription` and `FindCounter` return `*RegistrationError` (`RegistrationID`,
  `Code`, `Message`) for a driver rejection instead of a formatted string; `Error()` keeps the same text. Callers read the
  driver code with `errors.As` and compare it with `command.ErrorCodeResourceTemporarilyUnavailable`, so a retry is decided by
  the code, not the text. Found in trading-poc cloud-perf 75: a probe's replay subscription met the previous probe's endpoint
  still `CLOSING` (code 10) and the bisection gave up.
- **archive**: `DefaultPollInterval` and `Options.SetPollInterval` (5ed7628). The 50 ms sleep between control-response
  polls was a literal and the latency floor of every synchronous Archive call; the default stays 50 ms.
- **aeron**: `Context.InterServiceTimeout` reaches the client conductor (28c3dd0); unset, the driver's client liveness
  timeout still applies.
- **cluster**: `ClusteredServiceAgent.ElectionState` reads the consensus module's election state counter
  (`ELECTION_STATE_TYPE_ID`, keyed by cluster id) and reports "unknown" when there is no such counter. The trading-poc
  query gate (cloud-prep 67) answers only while the election is `CLOSED`, so it asks on every request instead of keeping
  a copy of the state. Found in trading-poc lab `docs/labs/aeron/11-election-state-query-gate.md` (V4).

### Changed

- **cluster client**: the client no longer waits and retries by itself; it closes and tells the listener (cloud-perf 40).
  A timeout waiting for the ingress publication (5 s) or the connect reply (3 s), an `ERROR` event, and
  `AUTHENTICATION_REJECTED` used to put the client in `Disconnected` and retry after a fixed 5 s, 30 s or 60 s. Now
  each of them calls `OnError` with the reason and sets the client closed (`IsClosed()` is true); the owner calls
  `Close` and builds a new client, as with the `CLOSED` event. Java closes the client on these timeouts. The state
  `Disconnected` and `nextRetryConnectTime` are gone. The two reconnect policies of trading-poc (a writer or bridge
  rebuilds after N seconds, and aeron-go waits 30 s) are one owner now. `ingressPublication` and `egressSubscription`
  are the interfaces the client uses of the driver objects; the tests replace them. The correlation id of a connect
  request comes from the driver through `nextCorrelationId`, another seam the tests replace.
- **cluster**: `ClusteredServiceAgent.ElectionState` keeps the id and registration id of the counter it found and checks
  them before each read instead of walking the media driver's counters on every call. The check is O(1) and allocates
  nothing: the record is allocated, its type is `ELECTION_STATE_TYPE_ID`, the cluster id in its key is this member's, and
  its registration id is the kept one (a counter freed and re-allocated at the same id has another registration id). A
  kept id that fails is dropped and the counter is looked up again, so a re-created counter is never read stale and no
  counter still reads as unknown. The old call walked every counter: 8.4 us with 1,000 counters and one allocation,
  35 ns and none now, independent of the count. The kept counter is not synchronised; call it from one goroutine (the
  trading-poc query gate calls it from the service goroutine). Found in trading-poc cloud-perf 19.
- **idlestrategy**: `Busy` is renamed to `NoOp`, the Java `NoOpIdleStrategy` it always was, and `BusySpin` is added as
  the Java `BusySpinIdleStrategy`: an idle round executes one CPU spin-wait hint (`PAUSE` on amd64, `YIELD` on arm64,
  an empty function on every other architecture) and returns. `BackoffIdleStrategy`'s spinning state calls the same
  hint instead of only counting spins, replacing the `We should call procyield here` TODO. Found in trading-poc
  `docs/tickets/cloud-perf/issues/10-explicit-idle-strategy.md` (second cloud round): the Go backoff's spin phase never
  told the CPU it was spinning, and the fork had no counterpart of `BusySpinIdleStrategy` to compare against. The old
  name is not aliased (trading-poc is pre-release, AGENTS.md §1.3); the examples use `NoOp`.
- **poll allocation**: the poll loops no longer allocate on every round. `Poll(x.onFragment, n)` passed a method value
  that Go boxes into a closure on the heap at each call, and the handler escapes through `aeron.Image`. The handler is
  now bound once at construction (`boundedLogAdapter`, `serviceAdapter`, `snapshotLoader`, `archive.Control`,
  `AeronCluster`'s egress), and `Control.PollForResponse` binds its handler before its loop. An idle round allocates
  nothing (`testing.AllocsPerRun` = 0 in each site's test); `-gcflags=-m` shows the bound escape only at construction.
  Found in trading-poc `docs/tickets/cloud-perf/issues/13-no-allocation-per-poll.md`: at mixed 20k/s the allocation
  profile charged 0.41 to 0.61 GB per 10 s to each of the two hottest sites (`docs/plan/stress_result_02.md` §8.4), and
  that garbage made GC run more often.
