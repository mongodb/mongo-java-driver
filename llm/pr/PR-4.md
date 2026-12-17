# PR-4: InternalStreamConnection: open, and sending and receiving messages

Notes for reviewers; see commit messages for per-file detail.

## What this PR does
- Generates the connection's open and its message I/O from the sync bodies: `openAsync`,
  `sendMessageAsync` and `receiveMessageAsync` (with `receiveResponseBuffersAsync`). The command
  round trip (`sendAndReceive` and what it calls) is a later PR.
- What production reaches after this PR:
  - `openAsync`: live; the connection pool opens connections through it on its async path.
  - `sendMessageAsync`: live; the still hand-written command path sends through it, the handshake
    included.
  - `receiveMessageAsync` and `receiveResponseBuffersAsync`: reached only by tests until the
    command-path PR. The hand-written command path reads through its own `readAsync` and
    `MessageHeaderCallback`, which stay live meanwhile; outside tests `receiveMessageAsync` is
    called only by the pool's and `UsageTrackingInternalConnection`'s delegating overrides, which
    nothing calls.
- `@HasAsync` goes on the `InternalConnection` declarations of `open`, `sendMessage`,
  `receiveMessage` and `sendAndReceive` (declarations only). `sendAndReceive`'s implementation is
  generated in the command-path PR.
- One reshape, a `PureRefactor:` commit made by tools/pure-refactor/refactor-ops, which carries its
  exact extract operations in its message and is checked by `refactor-ops validate <sha>`: it
  replays the operations from the parent and requires an identical resulting tree. The small hand
  commit before it scopes the uncompressed-buffer release.
- Generation follows, bottom-up so each method's callees are already generated. The hand-written
  async is kept as `*AsyncDefunct` under `@DeadAsync`.

## Follow-ups from review of the earlier PRs (one commit, on top)
- `OperationExecutorImpl` (reactive boundary): the subscriber is signalled in a `finally`, so a
  throwing tracing handler or error labeling can no longer leave it waiting; the wrap still logs
  that failure.
- `SubjectBoundSaslClient`: `hasInitialResponse`, `isComplete` and `dispose` also run under the
  Subject, as the sync conversation used to; `SaslAuthenticatorSubjectTest` checks them.
- `AsyncFunctionsTestBase`: async must keep every exception sync suppresses. One-directional: the
  async API also suppresses the exception a failing finally or error check replaces, where a sync
  try/finally drops it.

## Pure refactoring commits
- PureRefactor: Extract parseHeader and assembleResponse from receiveResponseBuffers

## Generated commits
Hold only async-generator output and record the invocation. Check with
`tools/async-generator/async-generator.sh validate <sha>`, which replays the record on the parent
and requires an identical tree. The generator places the `@HasAsync` itself; hand prep (review
comments, custom `@DeadAsync`), where there is any, is in the commit right before each.
- Generated: Generate receiveMessageAsync and receiveResponseBuffersAsync from their sync bodies
- Generated: Generate sendMessageAsync from its sync body
- Generated: Generate openAsync from its sync body

## Decisions
- `receiveResponseBuffers`'s uncompressed-buffer release: the generator handles one try/finally
  per method, so a hand commit nests the release in a try/catch scoped to exactly the guarded
  statements, ahead of the `parseHeader` + `assembleResponse` extraction.
- Extracted parameters follow declaration order (IntelliJ's rule), and `parseHeader` keeps a local
  plus return where a hand edit would inline the return. No behavior difference.
- `send`/`receive` (exhaust streaming; sync-only, used by `DefaultServerMonitor`) override
  `InternalConnection` methods that have no async half, so the generator's model skips them
  (one-sided overrides); they get no twins.
- A plain statement that may throw a checked exception between two async calls gets a
  pass-through guard (`catch (Exception e) { c.completeExceptionally(e); return; }`); the sync
  catch body appears once, at chain level.

## Divergences from the hand-written async (real ones marked `// bug:` at the line)
- Parse failures in the hand-written read path (`MessageHeaderCallback`, used by
  `receiveMessageAsyncDefunct` and by the hand-written command path) reach the callback raw after
  `close()`; sync and generated route them through `translateReadException`. The header and
  compressor checks throw `MongoException`s, which the translation returns unchanged, so the
  observable cases are inconsistent sizes: a truncated buffer (`BufferUnderflowException`) or a
  decompressed payload larger than the header says (`BufferOverflowException`), raw instead of
  wrapped in `MongoInternalException`. Since the generated receive pair is not yet reached in
  production, this stays live until the command-path PR.
- `openAsync`: a handshake failure that is not a `MongoException` is wrapped by
  `MongoException.fromThrowableNonNull`, and an `Error` is rethrown unwrapped, as in sync;
  `openAsyncDefunct` delivered the failure as it was.
- `openAsync`: if `initAfterHandshakeStart` or `initAfterHandshakeFinish` throws, the generated
  code closes the connection and completes the callback once, as sync closes and throws;
  in `openAsyncDefunct` the exception escaped the initializer's callback without `close()` and
  without completing the callback.
- No practical difference: closed-socket message text; `sendMessageAsyncDefunct` error wrapping;
  `openAsyncDefunct` closes and backpressure-labels on `streamFactory.create` failure (nothing is
  open yet, and the labeler only labels `MongoSocketException`s); a double open throws
  `AssertionError` from `openAsyncDefunct` itself, while the generated code delivers
  `IllegalStateException` (`isTrue`, as sync) through the callback.
