# PR-3: authenticators — first generated async code

Notes for reviewers; see commit messages for per-file detail.

## What this PR does
- The generator marks the sync authenticator methods `@HasAsync` (its model
  walks from the leaf pairs to their callers); their async twins are
  now GENERATED from the sync body (annotated `@GeneratedAsync`) and take the
  real `*Async` name. The previous hand-written body is kept verbatim as
  `*AsyncDefunct`, annotated `@DeadAsync`, for side-by-side review. All
  `@DeadAsync` code is deleted in one final cleanup PR at the end of the sequence.
- Generated bodies do not wrap the callback in `errorHandlingCallback`; that
  wrap now lives at the 4 `@CallbackBoundary` crossings (PR-2).
- The generator would live in a separate repo; its output is reviewed here like
  any other code. Regenerating a file is byte-idempotent.

## Pure refactoring commits
- The SaslAuthenticator conversation-helper extraction, the later split of
  `runSaslConversation`, and the final rename of that extraction's leftover identifiers are all
  `PureRefactor:` commits made by tools/pure-refactor/refactor-ops: each carries its exact operations in the
  commit message and is checked by `refactor-ops validate <sha>`, which replays them from the
  parent and requires an identical tree. Tiny hand commits before and after each hold the prep and
  residue that aren't refactoring.

## Decisions
- Generated methods take the real `*Async` name; the hand-written twin becomes
  `*AsyncDefunct` + `@DeadAsync`, loses `@Override`, body untouched.
- `Authenticator.authenticate`/`authenticateAsync` are a leaf pair
  (`@SyncLeaf`/`@AsyncLeaf`), so the generator reaches the X509, Default and
  Oidc overrides from there. `SaslAuthenticator.authenticate`'s async twin is
  generated the same way.
- SASL and the Subject: `Subject.doAs` holds only on the calling thread, so
  running the async chain inside `doAsSubject` lost the Subject after the first
  server reply. The SASL client is now created under the Subject and wrapped so
  every `evaluateChallenge` re-enters it, on whatever thread runs it; no server
  call runs under the Subject. `SaslAuthenticatorSubjectTest` covers it.

## Review fixes
- SASL and the Subject: the async conversation lost the Subject after the first
  server reply; the SASL client now re-enters the Subject in every
  `evaluateChallenge` (see Decisions). `SaslAuthenticatorSubjectTest` fails
  without the fix. It also checks that no call to the server runs under the
  Subject, and that a `SaslException` from a challenge stays the cause of the
  `MongoSecurityException`.
- `HoistedLocal` everywhere: generated code no longer uses one-element arrays
  (`BsonDocument[] x = new BsonDocument[1]`) for locals that live across async
  calls; SaslAuthenticator's 3 were regenerated. The AsyncFunctions tests'
  expected bodies follow.
- `authenticateUnderSubject[Async]` only existed as the body of the old `doAsSubject` lambda; both are inlined
  (one `PureRefactor:` commit) and `authenticateAsync` is regenerated from `authenticate`'s body.
- `catch (Exception e)` does not catch an `Error`, but the generator emitted `onErrorIf(t -> true, ...)` for it, so
  the async twin caught Errors too (the driver propagates Errors, never wraps them). It now emits
  `t -> t instanceof Exception`; only `catch (Throwable)` stays `t -> true`. SaslAuthenticator (2 sites) and
  DefaultAuthenticator (1) are regenerated.
- `AsyncFunctionsAbstractTest.testTryCatch` (153 lines, over checkstyle's 150)
  is split: its multiple-catch scenario is now `testTryCatchMultipleCatchBlocks`.
- `SaslAuthenticator.authenticate` and `OidcAuthenticator.authenticate` were `public` (and so, copied by the generator,
  their `authenticateAsync`); they are package-private now, like `Authenticator`'s. Nothing outside the package calls them.

## Alleged bugs in the replaced hand-written async code
Marked in the `*AsyncDefunct` bodies as `// bug:` comments, at the line concerned.
