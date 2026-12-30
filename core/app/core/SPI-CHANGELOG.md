# `CloudProvider` SPI changelog

Source changes to the provider SPI in `:app:core` (`CloudProvider`, `Capability`, `CapabilityResult` and the types they
name) that a module compiling against `:app:core` must follow: the providers in this repository, the engine modules, and
the clients built outside it (the Android build compiles against `:app:core`). Newest first. A change of the IPC wire is
not listed here; that is the contract level in [`docs/dev/specs/unidrive-daemon-design.md`](../../../docs/dev/specs/unidrive-daemon-design.md).

## Unreleased

### A byte-rate cap per direction (#1445)

No change for a provider or a decorator. For a host that embeds the engine:

| Constructor | Before | Now |
|---|---|---|
| `SyncEngine`, `EngineCoreHost` | `maxBandwidthKbps: Int? = null` | `bandwidthLimits: BandwidthLimits = BandwidthLimits()` |

`BandwidthLimits(sharedKib, downloadKib, uploadKib)` is in `:app:engine-core` (package `org.krost.unidrive.sync`), in KiB/s; null
is not set, 0 or below is no cap, and a direction without its own value draws from the shared budget.

Migration: `maxBandwidthKbps = n` becomes `bandwidthLimits = BandwidthLimits(sharedKib = n)`, the same single budget for both
directions as before. A call with the old argument name no longer compiles; rebuild against the new modules, also where the call
relied on the default.

### A move can name the version it moves (#1623)

| Member | Before | Now |
|---|---|---|
| `move` | `(fromPath, toPath)` | `(fromPath, toPath, ifMatchETag: String? = null)` |
| `moveById` | `(remoteId, fromPath, toPath)` | `(remoteId, fromPath, toPath, ifMatchETag: String? = null)` |

`ifMatchETag` is the version of the file the caller recorded (`CloudItem.version`); null means no guard, as before. A provider
with a conditional move refuses another version with `RemoteConflictException` and leaves the source where it is. S3 does: its
move is a copy and a delete, and the copy carried whatever another device had written meanwhile. The others ignore it.

Migration:

- **A provider** adds the parameter to its overrides and may ignore it. One that leaves `moveById` at its default gets the guard in `move`.
- **A decorator** (`CloudProvider by inner`) that overrides `move` or `moveById` must hand the parameter on: a dropped guard fails no call, it lets the bug back in.
- **A caller** needs no change; one that has the recorded version of a file passes it and handles the refusal.

### The provider's own versions of a file (#850)

Additive: nothing to migrate. A provider that keeps versions overrides the new verbs and declares the capabilities.

| Member | What it is |
|---|---|
| `Capability.RemoteVersions` | the provider lists and restores versions of a file |
| `Capability.RemoteVersionsPrune` | the provider moves versions of a file to its trash |
| `listVersions(remotePath, remoteId?)` | `CapabilityResult<List<RemoteVersion>>`, newest first, the current content first; a missing file throws `RemoteItemNotFoundException` |
| `restoreVersion(remotePath, versionId, remoteId?)` | `CapabilityResult<VersionRestoreOutcome>`: `Restored(path)`, `NotAVersion`, `AlreadyCurrent` |
| `pruneVersions(remotePath, versions, remoteId?)` | `CapabilityResult<VersionPruneOutcome>`: to the provider's trash, never for good; what is no longer a version is skipped |
| `RemoteVersion`, `VersionRestoreOutcome`, `VersionPruneOutcome`, `versionsToPrune(...)` | new types, and the selection of `versions prune --keep / --older-than` |

OneDrive declares `RemoteVersions`. Internxt declares both: its `keep_overwritten` archives are the versions. A decorator that
guards writes (`ReadOnlyTrashProvider`) overrides `restoreVersion` and `pruneVersions`.

### The shared-items delta is gone (#1626)

| Member | Before | Now |
|---|---|---|
| `deltaWithShared(cursor)` | `CapabilityResult<DeltaPage>`, `Unsupported` by default | removed |
| `Capability.DeltaShared` | declared by a provider that overrides it | removed |

Migration: no provider in this repository declared it since `include_shared` was retired (#1247). Drop an override or a delegation
of `deltaWithShared` and call `delta`.

A host that embeds the engine: `includeShared` is also gone from the public constructors of `SyncEngine`, `EngineCoreHost` and
`RemoteGather.Options` (and from the `copy` of `Options`). Drop the argument (a call that passes it by position no
longer compiles) and rebuild against the new modules: code compiled against the old constructors does not link, even where it
relied on the default.

### The destructive verbs answer `CapabilityResult` (#1519)

The capability ADR's last open part ([`docs/adr/capability-contract.md`](../../../docs/adr/capability-contract.md),
decision 2): every optional verb answers `CapabilityResult.Unsupported` for an undeclared capability, and nothing throws.

| Member | Before | Now |
|---|---|---|
| `deletePermanently(remotePath)` | `Unit`, throws when undeclared | `CapabilityResult<Unit>` |
| `deletePermanentlyById(remoteId, remotePath)` | `Unit` | `CapabilityResult<Unit>` |
| `listTrash()` | `List<TrashItem>`, throws when undeclared | `CapabilityResult<List<TrashItem>>` |
| `emptyTrash()` | `TrashEmptyOutcome`, throws when undeclared | `CapabilityResult<TrashEmptyOutcome>` |
| `purgeTrash(items)` | `TrashPurgeOutcome`, throws when undeclared | `CapabilityResult<TrashPurgeOutcome>` |
| `implicitFolder(path)` | `CloudItem`, throws when undeclared | `CapabilityResult<CloudItem>` |
| `UnsupportedCapabilityException` | public class | removed |
| `CapabilityResult<T>.map { }` | none | new extension: maps a `Success`, keeps an `Unsupported` |

Migration:

- **A provider that implements a verb** wraps its answer: `CapabilityResult.Success(...)`. Failures still throw as
  before (`ProviderException` and its kin); only the "not this provider" answer moved into the result.
- **A provider that does not** removes nothing: the default answers `Unsupported` without a request.
- **A caller** matches the result instead of catching `UnsupportedCapabilityException`. A caller that checked
  `capabilities()` first keeps that check; the `Unsupported` arm then covers a provider that declares the capability
  and leaves the verb at its default.
- **A decorator** (`CloudProvider by inner`) that overrides one of these verbs returns the inner provider's result.
- **Tests** that expect a served verb can call `served()` from the `:app:core` testFixtures
  (`org.krost.unidrive.testing.served`): the value, or a failed assertion naming the capability.

No wire change and no exit-code change: the CLI keeps `remote_trash_unsupported` and `permanent_delete_unsupported`
with the exit codes they had, the daemon's `trash.empty` and `trash.purge` keep `unsupported`, and the mount's `rm --permanent` keeps its
`PermanentUnsupported` refusal. `trash.list` now answers `unsupported` (not `provider_error`) for a provider that
declares the capability and leaves `listTrash` at its default; no provider in this repository does that.
