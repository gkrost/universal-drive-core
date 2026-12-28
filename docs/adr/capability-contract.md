# Provider capability contract

> **Status: accepted and implemented** (amended 2026-11-27, #268, closed 2026-12-01). On `main`: `Capability` and `CapabilityResult`, the tier-2 descriptors, `deleteMany` (#972, PR #1191, 2026-12-01) and `CloudProviderConformanceTest` in `:app:core` testFixtures. Since #1519 the destructive verbs answer `CapabilityResult` too, and `UnsupportedCapabilityException` is gone (SPI change, [`core/app/core/SPI-CHANGELOG.md`](../../core/app/core/SPI-CHANGELOG.md)). Since #1626 there is no `deltaWithShared` either: shared items arrive in the plain delta, as shortcuts. The Context below names the SPI as it was.

## Context

The `CloudProvider` SPI is wide: `list`, `read`, `write`, `delete`, `delta`, `deltaWithShared`, `handleWebhookCallback`, `share`, `quota`, etc. In practice, adapters implement a subset:

- `deltaWithShared()` — OneDrive only; absent on Internxt.
- `handleWebhookCallback()` — OneDrive only; absent on Internxt.
- `share()` — OneDrive (sharing links); absent on Internxt.

Without a contract, upstream code cannot tell "feature not supported" from "feature supported and returned nothing", and feature work orphans because it cannot know who to call.

## Decision

Formalize a capability contract on `CloudProvider` in two tiers (amended 2026-11-27, gkrost/unidrive-cli#268):

**Tier 1: `Capability`, the optional verbs.** A verb the adapter may not offer at all (share, list views, permanent
delete, the remote trash and its restore, the provider's own versions, ...).

1. `CloudProvider.capabilities(): Set<Capability>` is mandatory and enumerates what the adapter actually supports.
2. An optional method whose capability is not declared answers `CapabilityResult.Unsupported(<capability>, <reason>)`
   instead of silently no-op-ing. This includes the destructive verbs (`deletePermanently`, `deletePermanentlyById`,
   `listTrash`, `emptyTrash`, `purgeTrash`) and `implicitFolder` (#1519). Their default answers without a request, and
   the CLI and IPC callers map the answer to the refusal tokens and exit codes they gave before (`remote_trash_unsupported`,
   `permanent_delete_unsupported`, `unsupported`). Nothing throws for an undeclared capability.

**Tier 2: behaviour descriptors, members of `CloudProvider`.** How a verb every adapter has behaves on this drive:
`deltaIsFullListing`, `allowsDuplicateNames`, `caseSensitivity`, `hashAlgorithm()`, `reportsItemVersions`,
`reportsContentIds`, `conditionalWrite` and `resumesDownloads`. A descriptor is a value, not a set member, because it has more than two
answers or qualifies a verb rather than naming one.

3. **A safety-relevant descriptor defaults to the safe side.** An adapter that declares nothing is taken to have the
   weaker behaviour, so a forgotten override costs a refusal or a lost optimisation, never data: `caseSensitivity`
   folds, `allowsDuplicateNames` is true, so the id-addressed defaults (`deleteById`, `moveById`, ...) refuse their
   path fallback until the adapter declares its names unique, `reloadCredentials` refuses until the adapter states its own non-interactive reload, and
   `conditionalWrite` is `NONE`.
4. **`conditionalWrite`** (#268, #47 item 4) declares, for `upload` and for `delete`, what the write does with the
   `ifMatchETag` it is handed: `ATOMIC` (the server checks it in the write), `EMULATED` (the provider reads the current
   token, then writes; a concurrent write in between is not caught) or `NONE` (ignored). Declared today: OneDrive and
   Dropbox atomic for both; S3 upload atomic on AWS, emulated elsewhere, delete emulated; Internxt upload emulated,
   delete none (it trashes); localfs none. A move is not part of the descriptor: `move` and `moveById` take an `ifMatchETag`
   too (#1623), S3 checks it when it copies the source, and the other providers ignore it.

   *OneDrive chunked uploads.* The guarded upload opens its Graph session with `If-Match`. In the
   [concurrent-write experiment](https://github.com/gkrost/universal-drive-core/issues/1069), another client changed the file
   between chunks. The final chunk received 404 `itemNotFound` because that session had been invalidated, and the other
   client's content survived. A separate attempt to create a session with the original eTag returned 412 `notAllowed`.
   The final chunk never reached a live session, so Graph's commit-time handling of the eTag remains unknown.

   The engine retries an invalidated session once with the original `If-Match` value. For the observed sequence, the
   stale eTag makes that retry fail with a conflict, preserving the concurrent write. This is the evidence for retaining
   the `ATOMIC` declaration for chunked uploads.
5. **`resumesDownloads`** (#47 item 2, #9, #41) declares whether a download that breaks keeps the bytes it staged and the
   retry asks for the rest with `Range: bytes=<staged>-` (`ResumableStaging` in `:app:core`), instead of starting from
   byte 0. The offset is the length of the staged partial, so it is not a parameter of `download`. A ranged body is taken
   only from a 206 whose `Content-Range` starts at that offset and ends at the last byte; a 200 restarts from zero and any
   other 206 is asked for again without Range. Default `false`: every attempt downloads the whole object. Declared today:
   OneDrive (against `@microsoft.graph.downloadUrl`) and Internxt (the signed shard URL, AES-CTR continued at the offset).

6. **`deleteMany`** (#972, #831, #885) is a `CloudProvider` member with the `Capability.BatchDelete` flag: delete many items by
   cloud id, one answer per item (null deleted, else the error that item's own `deleteById` would have thrown; a partial
   failure names each failed item). The default is one `deleteById` per item, so a provider that declares nothing keeps
   today's behaviour. Declared today: Internxt (the 50-item trash call) and S3 (`DeleteObjects`, 1,000 keys per call). The
   mount's coalescing window and the CLI's bulk deletes (`dedupe --apply`, `relocate --delete-source`) call it. A decorator
   built `CloudProvider by inner` hands the batch to the inner provider, so one that guards `deleteById` overrides
   `deleteMany` too (`ReadOnlyTrashProvider` does).

**The conformance suite holds both tiers to the behaviour.** `CloudProviderConformanceTest` (`:app:core` testFixtures)
runs in every provider module: an undeclared capability answers `Unsupported`, a declared write guard refuses a
stale token while an undeclared one writes, and a declared resume continues at the staged offset, takes a 200 whole and
refuses a mismatched or short `Content-Range`, while an undeclared one asks for no range. The declaration is the provider's, not a knob of its test module.

The `CapabilityRequired` annotations on `:app:sync` tools that this ADR first proposed were never built and are dropped:
callers test `Capability.X in provider.capabilities()` or read the descriptor where they branch.

## Consequences

- Callers branch on `Unsupported` explicitly; no silent degradation.
- Adding a new optional method requires every adapter to either implement it or declare `Unsupported`.
- Adding a descriptor needs a safe default and a conformance contract that pins the declared value to the behaviour.
- The engine can tell a real, an emulated and an absent write guard apart. What it does with `EMULATED` or `NONE`
  (refuse a modify whose remote changed, re-check itself, or only report it) is not decided here.
- Breaking change to the SPI shape; acceptable on the slim branch where there are only two implementations.

## Alternatives considered

- Runtime `throw UnsupportedOperationException` — loses type safety; callers still crash.
- Folding the descriptors into `Capability` (`DuplicateNames`, `ItemVersions`, `ConditionalWrite(...)`): one
  mechanism, but churn across every caller for no safety gain once the conformance suite checks the behaviour
  (#268, rejected 2026-11-21).
- Separate subinterfaces (e.g. `Shareable`, `Webhookable`) — Kotlin doesn't handle dynamic subinterface discovery cleanly; increases SPI churn.
