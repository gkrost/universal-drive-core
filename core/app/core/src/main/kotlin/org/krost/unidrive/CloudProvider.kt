package org.krost.unidrive

import java.nio.file.Path

interface CloudProvider {
    val id: String
    val displayName: String

    /**
     * Hands the provider's HTTP client the sink to report request attempts to ([org.krost.unidrive.http.RequestMetricsSink]);
     * null detaches it. A provider without an HTTP client (local files) ignores it. The sink never blocks or throws.
     */
    fun attachRequestMetrics(sink: org.krost.unidrive.http.RequestMetricsSink?) {}

    /** Optional read-only stored-object audit surface; null when this provider cannot verify objects without downloading. */
    val remoteObjectAuditor: RemoteObjectAuditor? get() = null

    /**
     * Writable so the default [logout] can flip it. A provider that owns external state (tokens, sessions) overrides the
     * getter to compute it, and its setter then does nothing: a caller that must sign an instance out in memory calls
     * [forgetCredentials], not the setter.
     */
    var isAuthenticated: Boolean

    /** Whether enough credentials/config exist to attempt [authenticate]. */
    val canAuthenticate: Boolean get() = false

    /**
     * What this adapter implements; every adapter must override it. Optional methods whose capability is not in this set
     * return [CapabilityResult.Unsupported].
     */
    fun capabilities(): Set<Capability>

    /**
     * Authenticates with the credentials stored for this profile, never interactively: no browser, no
     * console, no device code. Throws [NotSignedInException] or [AuthRequiredException] (Internxt: missing or expired)
     * when no usable sign-in is stored. A client with a human to ask then calls [signIn].
     */
    suspend fun authenticate()

    /**
     * The interactive sign-in, for a client with a human to ask: everything it shows, opens or asks goes through
     * [console]. On return the instance is authenticated as after [authenticate]. The default is [authenticate]: a
     * provider whose stored configuration is the credential (S3 keys, a local root) has nothing to ask.
     */
    suspend fun signIn(console: SignInConsole) = authenticate()

    /**
     * The stable id of the user the current credentials belong to (one identity call, no sign-in), or null when this
     * provider has no user (S3, local folders) or the answer carries none. Read by
     * [AccountOwner.recordIfMissing] for a profile signed in before ids were kept. Personal data: never logged.
     */
    suspend fun currentAccountId(): String? = null

    /**
     * Proves the credentials this profile has stored against the provider with ONE authenticated call (the
     * cheapest the provider has: the drive root, the usage figure, one key listing), and returns what the provider says
     * about the account. It never signs in: no browser, no console, no device code, whatever is (or is not) stored. An
     * instance that holds no credentials yet reads the stored ones in place, as [reloadCredentials] does.
     *
     * Throws [NotSignedInException] when nothing is stored, an [AuthenticationException] when the provider refused the
     * credentials (revoked, expired beyond a refresh, wrong account), an [java.io.IOException] or a
     * [TransientNetworkException] when the provider could not be asked, any other [ProviderException] when it answered
     * with something unusable, and [UnsupportedOperationException] when the provider has no such call (the default).
     * The refresh a provider does for an expired token is its own, under the same latch as every other request of the
     * instance: a caller that must not race a running daemon's refresh asks the daemon's instance (`auth.check`), or
     * holds the profile lock.
     */
    suspend fun checkCredentials(): CredentialProof = throw UnsupportedOperationException("$id has no credential check")

    /**
     * Picks up credentials that were stored for this profile after this instance authenticated: a running daemon calls
     * it once a sign-in through it (`auth.login`, `auth.complete`) has written new credentials, so the same provider
     * instance, and every transfer that goes through it from then on, uses them without a restart.
     *
     * The default refuses: a reload must never reach a sign-in ([signIn]: a browser, a console prompt), and a daemon
     * has nobody to answer a prompt. Every provider overrides this with
     * its own explicit decision — reading the stored credentials in place, or [authenticate] again where that is
     * provably non-interactive (S3: the keys are the credential; localfs: the root is). The provider conformance
     * suite holds every adapter to it.
     */
    suspend fun reloadCredentials() {
        throw UnsupportedOperationException(
            "$id must override reloadCredentials: the default never runs signIn() (it can prompt for a sign-in), " +
                "it states its own reload decision instead",
        )
    }

    /**
     * Drops the credentials this instance holds in memory: a running daemon calls it on its own instance once a
     * sign-out (`auth.logout`) removed the stored ones, so the instance stops reporting itself [isAuthenticated] and
     * every later request fails as unauthenticated instead of going on with the cached token. A refresh still under
     * way when it is called stores nothing. Only the memory: the stored credentials are not touched, the provider is
     * not called and nothing is prompted for. [reloadCredentials] picks up a later sign-in. The default flips
     * [isAuthenticated]; a provider whose authenticated state is its in-memory token (its setter does nothing)
     * overrides this.
     */
    suspend fun forgetCredentials() {
        isAuthenticated = false
    }

    /** Forgets cached credentials in memory. The default flips [isAuthenticated]; a provider that owns external resources overrides it to release them. */
    suspend fun logout() {
        isAuthenticated = false
    }

    /**
     * Invalidates the stored token at the provider, so a stale copy of the credential files stops working.
     * [logout] only forgets it locally; a sign-out calls this first, then [logout]. Returns [TokenRevocation.REVOKED]
     * only after the provider confirmed the revocation. The default says the provider has no revoke call; a provider
     * that has one overrides this. Throws [AuthenticationException] when there is no valid credential to revoke, and
     * any other failure (the provider unreachable, the revocation refused) as itself: the caller still signs out locally.
     */
    suspend fun revokeToken(): TokenRevocation = TokenRevocation.UNSUPPORTED

    suspend fun listChildren(path: String): List<CloudItem>

    suspend fun getMetadata(path: String): CloudItem

    /**
     * Downloads [remotePath] to [destination] and returns the number of bytes written. A download that ends with fewer
     * bytes than the item has (a closed connection, a chunked response with no `Content-Length`) must throw, not return
     * the short count; the mount re-checks the count against the item's size and refuses a mismatch the provider does
     * not confirm, but a provider that knows the size should fail first.
     */
    suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long

    /** Download with optional SHA-256 of plaintext captured while the provider writes the staged file. */
    suspend fun downloadWithHash(
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long? = null,
    ): DownloadReceipt = DownloadReceipt(download(remotePath, destination))

    /** Download by known remote ID, skipping metadata lookup if the provider supports it. */
    suspend fun downloadById(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): Long = download(remotePath, destination)

    /** ID-addressed form of [downloadWithHash], preserving the existing fast path where supported. */
    suspend fun downloadByIdWithHash(
        remoteId: String,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long? = null,
    ): DownloadReceipt = DownloadReceipt(downloadById(remoteId, remotePath, destination))

    /**
     * Uploads a local file to [remotePath].
     *
     * A non-null [existingRemoteId] makes a provider with replace-in-place (Internxt `PUT /files/{uuid}`) overwrite that
     * entry instead of creating one; the reconciler passes it for MODIFIED actions. Path-based providers ignore it.
     *
     * A non-null [ifMatchETag] is the token the engine saw at plan time. A provider with conditional writes (OneDrive
     * `If-Match`) fails the write (412) on a concurrent remote edit instead of overwriting it; others ignore it, and null
     * means no guard. Providers declare which they are in [conditionalWrite] (`upload`); the conformance suite holds them to it.
     * Both precede [onProgress] so trailing-lambda call sites keep binding the lambda to it.
     */
    suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String? = null,
        ifMatchETag: String? = null,
        onProgress: ((Long, Long) -> Unit)? = null,
    ): CloudItem = upload(PathUploadSource(localPath), remotePath, existingRemoteId, ifMatchETag, onProgress)

    /**
     * [upload] from an [UploadSource] instead of a file: X-tra's ciphertext is re-derived on demand and
     * never written to a shared temp file. A provider overrides ONE of the two forms: one that reads only through the
     * source overrides this (its [upload] of a [Path] is then the default, a [PathUploadSource]); one that knows only files
     * overrides the [Path] form, and this default serves a source that has a real file by that file and refuses one that
     * has none, so such a provider fails loudly instead of staging the bytes somewhere. A provider that overrides neither
     * recurses between the two defaults on its first upload.
     */
    suspend fun upload(
        source: UploadSource,
        remotePath: String,
        existingRemoteId: String? = null,
        ifMatchETag: String? = null,
        onProgress: ((Long, Long) -> Unit)? = null,
    ): CloudItem {
        val path =
            source.localPath
                ?: throw UnsupportedOperationException("the $id provider cannot upload from a source that is no file")
        return upload(path, remotePath, existingRemoteId, ifMatchETag, onProgress)
    }

    /**
     * Discards any staged upload state the provider keeps for [localPath] — Internxt's
     * encrypted resume copy and its tombstone sidecar. The delete of a never-uploaded file calls
     * this so the user's deletion removes the only other copy of the content instead of leaving it
     * in the tombstone directory until the resume TTL expires. A provider without staged uploads
     * never needs to override this.
     */
    suspend fun discardStagedUpload(localPath: String) {}

    /**
     * gkrost/universal-drive-core#1385: the upload of the new file at [remotePath] is given up for good: the delete of its
     * never-uploaded row calls this before the row goes. A provider whose unfinished upload of a new name leaves state in the
     * cloud (OneDrive's upload session and the empty item it reserves) removes what is provably its own, and nothing else.
     * Throws a transient failure, so the caller keeps its row and asks again. A provider without such state never overrides it.
     */
    suspend fun abandonNewUpload(remotePath: String) {}

    /**
     * Delete the remote item at [remotePath].
     *
     * A non-null [ifMatchETag] makes the delete conditional on the caller's view of the item being current (OneDrive
     * sends `If-Match`): a concurrent edit flips the server-side eTag and the delete fails (412) instead of destroying a
     * version the engine never saw. Providers without it ignore it; null deletes unconditionally. Declared in
     * [conditionalWrite] (`delete`).
     */
    suspend fun delete(remotePath: String, ifMatchETag: String? = null)

    /**
     * Deletes the item with [remoteId] instead of resolving [remotePath] by name, which picks the first of same-named
     * siblings and can trash the wrong twin. Callers that hold the row's real cloud id (non-`local:`) route here.
     * [remotePath] is for error messages and for providers without an id-addressed delete: the default falls back to
     * [delete], but only where a path names one item. On a provider that [allowsDuplicateNames] it refuses, and the
     * provider must override this.
     */
    suspend fun deleteById(
        remoteId: String,
        remotePath: String,
    ) {
        refusePathFallbackWithTwins(this, "deleteById", remotePath)
        delete(remotePath)
    }

    /**
     * Deletes many items by cloud id. Each item keeps the semantics of its own [deleteById] (the same trash,
     * the same refusals, the same already-gone shapes); only the number of round trips may change. The answer has one slot per
     * item of [items], in order: null when that item was deleted, else the error its own delete would have thrown, so a
     * partial failure names every item that failed and never fails the batch silently. Only a cancellation propagates.
     *
     * The default asks item by item ([deleteOneCatching]). A provider with a real batch call overrides it and declares
     * [Capability.BatchDelete]. A decorator built `CloudProvider by inner` hands the batch to the inner provider, so one that
     * guards [deleteById] must override this too.
     */
    suspend fun deleteMany(items: List<DeleteRequest>): List<Throwable?> = items.map { deleteOneCatching(it) }

    /**
     * Deletes the item at [remotePath] FOR GOOD, bypassing the provider's trash where it has one (Internxt,
     * OneDrive, Dropbox). Never the default of any code path: only `rm --permanent` reaches it, behind its own
     * confirmation. Providers that declare [Capability.PermanentDelete] override this; the default answers
     * [CapabilityResult.Unsupported] without a request, not a silent trash-delete.
     */
    suspend fun deletePermanently(remotePath: String): CapabilityResult<Unit> =
        CapabilityResult.Unsupported(Capability.PermanentDelete, "Provider cannot delete for good")

    /**
     * [deletePermanently] by the row's cloud id, as [deleteById] is to [delete]: a delete for good must not reach
     * the wrong one of two same-named siblings. The default falls back to the path, and refuses on a provider that
     * [allowsDuplicateNames], as [deleteById] does.
     */
    suspend fun deletePermanentlyById(
        remoteId: String,
        remotePath: String,
    ): CapabilityResult<Unit> {
        if (Capability.PermanentDelete !in capabilities()) {
            return CapabilityResult.Unsupported(Capability.PermanentDelete, "Provider cannot delete for good")
        }
        refusePathFallbackWithTwins(this, "deletePermanentlyById", remotePath)
        return deletePermanently(remotePath)
    }

    /**
     * The items of the provider's OWN trash, the whole of it (the provider pages internally). Not the local
     * trash emulation of `TrashManager` — the items the provider's own deletes moved there, which count toward the
     * quota where the provider says so (Internxt). Providers that declare [Capability.RemoteTrash] override this;
     * the default answers [CapabilityResult.Unsupported] without a request.
     */
    suspend fun listTrash(): CapabilityResult<List<TrashItem>> =
        CapabilityResult.Unsupported(Capability.RemoteTrash, "Provider does not expose its trash")

    /**
     * [items] (as [listTrash] answered them) with [TrashItem.originalPath] filled in, the path each was trashed from. A
     * lookup per distinct folder, so it is asked for only by the verbs that filter by path (`trash.list`), never by
     * [listTrash]. An item whose path the provider cannot name stays as it is. The default names nothing.
     */
    suspend fun resolveTrashPaths(items: List<TrashItem>): List<TrashItem> = items

    /**
     * Empties the provider's OWN trash for good. Never the default of any code path: only the operator verbs
     * (`trash purge --remote --all`) reach it, behind their own confirmation. Answers [TrashEmptyOutcome]: a
     * provider that only enqueues the deletion (Internxt's does above 10,000 items) answers [TrashEmptyOutcome.Queued],
     * and the caller reports that, not a completion. Providers that declare [Capability.RemoteTrash] override this;
     * the default answers [CapabilityResult.Unsupported] without a request.
     */
    suspend fun emptyTrash(): CapabilityResult<TrashEmptyOutcome> =
        CapabilityResult.Unsupported(Capability.RemoteTrash, "Provider cannot empty its trash")

    /**
     * Purges the given items from the provider's OWN trash for good; the [TrashItem.id]s are the ones
     * [listTrash] answered, so a caller can only name items the provider itself holds in the trash. A provider
     * whose API has no delete conditional on the trash status checks the trash again right before it deletes and
     * leaves out what is no longer there (Internxt does); the answer names what was purged and what was skipped
     * ([TrashPurgeOutcome]). The operator verbs (`trash purge --remote`) reach it, behind their own confirmation, and
     * the daemon's `trash.purge` IPC verb (#1321) does, behind its presence guard. Providers that declare
     * [Capability.RemoteTrash] override this; the default answers [CapabilityResult.Unsupported] without a request.
     */
    suspend fun purgeTrash(items: List<TrashItem>): CapabilityResult<TrashPurgeOutcome> =
        CapabilityResult.Unsupported(Capability.RemoteTrash, "Provider cannot purge its trash")

    /**
     * Puts [item] (one [listTrash] answered) back in the folder it was trashed from, never anywhere else: a parent that
     * is gone or trashed answers [TrashRestoreOutcome.ParentGone], a name taken there [TrashRestoreOutcome.NameTaken].
     * Callers go through [restoreTrashItem], which checks the item is still in the trash and its parent is live first.
     * Providers that declare [Capability.RemoteTrashRestore] override this; the default answers
     * [TrashRestoreOutcome.Unsupported].
     */
    suspend fun restoreTrash(item: TrashItem): TrashRestoreOutcome = TrashRestoreOutcome.Unsupported

    /** Newest first, the current content first; [remoteId] decides between same-named files. No file: [RemoteItemNotFoundException]. */
    suspend fun listVersions(
        remotePath: String,
        remoteId: String? = null,
    ): CapabilityResult<List<RemoteVersion>> = CapabilityResult.Unsupported(Capability.RemoteVersions, "Provider keeps no versions")

    /** Makes old bytes current with no upload: a destructive-class write, behind the presence policy. */
    suspend fun restoreVersion(
        remotePath: String,
        versionId: String,
        remoteId: String? = null,
    ): CapabilityResult<VersionRestoreOutcome> = CapabilityResult.Unsupported(Capability.RemoteVersions, "Provider keeps no versions")

    /** To the provider's trash, never for good; a version a fresh listing no longer names is skipped. */
    suspend fun pruneVersions(
        remotePath: String,
        versions: List<RemoteVersion>,
        remoteId: String? = null,
    ): CapabilityResult<VersionPruneOutcome> = CapabilityResult.Unsupported(Capability.RemoteVersionsPrune, "Provider cannot prune versions")

    suspend fun createFolder(path: String): CloudItem

    /**
     * The folder item of [path] with no request, for a folder that is going to hold an item (the engine's end-of-pass
     * check writes the folder itself when it does not). Providers that declare [Capability.ImplicitFolders] override this.
     */
    fun implicitFolder(path: String): CapabilityResult<CloudItem> =
        CapabilityResult.Unsupported(Capability.ImplicitFolders, "Folders of this provider are not implicit")

    /**
     * Creates several folders in one round trip where the API allows (Internxt's bulk `POST /folders`, capped at 5 per
     * call); the default loops [createFolder]. Returns one [CloudItem] per requested path, in order. A bulk
     * implementation chunks against the server's cap and handles partial success and 409 conflicts itself.
     */
    suspend fun createFolders(paths: List<String>): List<CloudItem> = paths.map { createFolder(it) }

    /**
     * The reason this provider refuses to create, upload or move an item to [path] by its name alone, decided without a
     * request; null when it does not. The reason is the one the provider's own write would raise as
     * [NameRefusedException.reason] (Internxt with `internxt_strict_names`: `name_incompatible: <rule>`). The mount's
     * verbs that make a new name (mkdir, create, rename) ask here first, since a created file reaches the provider only
     * at its upload. Default: no such rules.
     */
    fun newNameIssue(path: String): String? = null

    /**
     * The reason this provider's own clients would not accept an item that is already in the cloud at [path], decided
     * without a request; null when they would accept it or when the strict-name mode is off. The gather asks this
     * before a cloud item is materialised locally: a refused item is quarantined instead — never materialised, never
     * uploaded over, reported as blocked by name — the way the official client skips it. Default: no such check.
     */
    fun existingNameIssue(path: String): String? = null

    /**
     * Whether this provider runs a strict-name mode (Internxt's `internxt_strict_names`), and whether it is on; null
     * when the provider has no such mode. `daemon.status` reports it under `provider_health.strict_names`.
     */
    val strictNameMode: Boolean? get() = null

    /**
     * A non-null [ifMatchETag] is the file version the caller recorded: a provider with a conditional move (S3) refuses another
     * one with [RemoteConflictException] and leaves the source; the others ignore it. A decorator hands it on, here and in [moveById].
     */
    suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String? = null,
    ): CloudItem

    /**
     * Moves the item with [remoteId] instead of resolving [fromPath] by name, for the reason given at [deleteById]; the engine
     * comes here whenever the row has a cloud id. The default falls back to [move], and refuses where [allowsDuplicateNames].
     */
    suspend fun moveById(
        remoteId: String,
        fromPath: String,
        toPath: String,
        ifMatchETag: String? = null,
    ): CloudItem {
        refusePathFallbackWithTwins(this, "moveById", fromPath)
        return move(fromPath, toPath, ifMatchETag)
    }

    /**
     * Walks the remote and returns the change set since [cursor].
     *
     * [onPageProgress], when supplied, fires as pages accumulate so the engine can show a heartbeat during long walks.
     * Fire often enough that a scan of 10 s or more emits at least once (see [ScanHeartbeat]). A provider whose listing
     * is one call may ignore it; the engine still emits a final count.
     *
     * [scanContext], when supplied, switches the provider into resumable mode: each fetched page is persisted via
     * [ScanContext.persistPage] before the next is requested, and [ScanContext.resumeMarker] (if non-null) says where the
     * interrupted scan stopped. A provider without resume may ignore it. The engine clears the staged inventory after a
     * complete scan; a partial scan leaves it for the next launch.
     */
    suspend fun delta(
        cursor: String?,
        onPageProgress: ((itemsSoFar: Int) -> Unit)? = null,
        scanContext: ScanContext? = null,
    ): DeltaPage

    /**
     * True when every [delta] call lists the WHOLE remote tree whatever cursor it is given and
     * reports deletions only by omission (localfs: a directory walk). The engine then runs the
     * absence sweep on every gather, as it does for a null cursor; without that, an item removed
     * remotely after the first sync would never be removed here, because no tombstone ever
     * arrives. Providers that return only changes since the cursor leave the default.
     */
    val deltaIsFullListing: Boolean get() = false

    /**
     * True when the drive can hold two live items with the same name in one folder (Internxt does). An item that an
     * incremental [delta] reports at a path the engine tracks for another item is then a duplicate, kept beside it under
     * a decorated local name, not a replacement of it. The default is the safe side, twins possible: an adapter that
     * declares nothing gets the id-addressed defaults' refusal instead of a path fallback that may hit the other twin. A
     * provider whose names are unique per folder declares false.
     */
    val allowsDuplicateNames: Boolean get() = true

    /**
     * Whether the drive tells names apart by case. The engine folds case for identity where this folds or the local file
     * system does: two names that differ only in case are one name then, and a second such name is refused instead of
     * landing on the first. The default is the safe side, folding: a drive that keeps case twins apart but declares
     * nothing only sees such twins refused, while a folding drive taken for a case-sensitive one would see one file
     * overwrite the other. Every provider in this repository declares its own.
     */
    val caseSensitivity: CaseSensitivity get() = CaseSensitivity.INSENSITIVE_PRESERVING

    /**
     * Delta that includes shared items. Providers that declare
     * [Capability.DeltaShared] must override. Default returns
     * [CapabilityResult.Unsupported] so callers fall back to [delta] explicitly.
     */
    suspend fun deltaWithShared(cursor: String?): CapabilityResult<DeltaPage> =
        CapabilityResult.Unsupported(Capability.DeltaShared, "Provider does not support delta-with-shared enumeration")

    /**
     * Fast first-sync bootstrap: returns a cursor for the remote state *now* without enumerating existing items, so
     * later [delta] calls report only future changes. Items that exist before the bootstrap stay invisible until they
     * change; callers should surface that. Providers that declare [Capability.FastBootstrap] must override (OneDrive:
     * `?token=latest`).
     *
     * [scanContext] carries the same scan plumbing [delta] receives; a provider must honour
     * [ScanContext.readOnly] here too — a preview's bootstrap must leave no persistent side effect
     * (OneDrive: no `delta_last_seen` stamp).
     */
    suspend fun deltaFromLatest(scanContext: ScanContext? = null): CapabilityResult<DeltaPage> =
        CapabilityResult.Unsupported(Capability.FastBootstrap, "Provider does not support token=latest bootstrap")

    suspend fun quota(): QuotaInfo

    /**
     * Per-file size cap in bytes the target server enforces: a positive count when the profile configures one or the
     * provider has a documented hard cap, else null. `CloudRelocator.preflightOversized` uses it to flag oversized files
     * at planning time, before a PUT runs to its full timeout.
     */
    fun maxFileSizeBytes(): Long? = null

    /**
     * Checks whether a remote item still exists by ID. Default is Unsupported: callers that require verification check
     * [capabilities] first.
     */
    suspend fun verifyItemExists(remoteId: String): CapabilityResult<Boolean> =
        CapabilityResult.Unsupported(Capability.VerifyItem, "Provider cannot verify item existence by ID")

    /**
     * What the provider says about the folder [remoteId] right now, asked by its id: [FolderState.LIVE],
     * [FolderState.TRASHED], or [FolderState.NOT_FOUND] from a call that succeeded and found no such folder. The
     * engine asks after an upload whose path walk proved a tracked folder gone, and tombstones that folder's rows only
     * on [FolderState.TRASHED] or [FolderState.NOT_FOUND]. A provider that cannot tell answers [FolderState.UNKNOWN]
     * (the default). A call that failed (unreachable, a 5xx, a timeout) throws: it proves nothing, and the engine
     * changes nothing on it.
     */
    suspend fun folderStateById(remoteId: String): FolderState = FolderState.UNKNOWN

    /**
     * What the provider says about the item [remoteId] (a file OR a folder) right now, asked
     * for by its id: [ItemRemoteState.Live] when the provider serves it in its live namespace (an item another client
     * moved still answers, under its new parent), [ItemRemoteState.Trashed] when it sits in the provider's trash,
     * [ItemRemoteState.NotFound] when the provider answered and has no such item (deleted for good), and
     * [ItemRemoteState.Unknown] when the provider cannot tell (no lookup by id — the default). The state decides; the
     * caller takes any path it shows from its own rows, which can lag a move done by another client. A call that failed
     * (unreachable, a 5xx, a timeout) throws: it proves nothing, and the caller changes nothing on it — same contract
     * as [folderStateById].
     */
    suspend fun itemStateById(remoteId: String): ItemRemoteState = ItemRemoteState.Unknown

    /**
     * Sets the modification time of the file [remoteId] at [remotePath] to [modified] without sending its bytes again (#968),
     * and answers the item as the provider now reports it: the time, write token and hash its next listing delivers, so
     * the caller records exactly that and the listing reads as no change. [ifMatch] is the write token of the version the
     * caller recorded; a provider refuses with [RemoteConflictException] when the cloud holds another version, so a time
     * change never adopts content the caller has not seen. Providers that declare [Capability.SetModifiedTime] override
     * this; the default answers [CapabilityResult.Unsupported], and a provider may answer it for one file it cannot change
     * in place (an S3 object above the single-copy limit, or one encrypted with a key the copy would need).
     */
    suspend fun setModifiedTime(
        remoteId: String,
        remotePath: String,
        modified: java.time.Instant,
        ifMatch: String?,
    ): CapabilityResult<CloudItem> =
        CapabilityResult.Unsupported(Capability.SetModifiedTime, "Provider cannot change a file's modification time without an upload")

    /**
     * Whether the time a listing reports is the one [setModifiedTime] writes (#968). True for a provider whose listing time is
     * the file's modification time (OneDrive's `fileSystemInfo`); false when they are two fields (S3 lists the service's
     * Last-Modified, but the writable time is `x-amz-meta-mtime`, #875), so a caller never takes "the row already holds this
     * time" for "the cloud does": it asks the provider, which compares the time it holds itself.
     */
    val listsSettableTime: Boolean get() = true

    /** Generate a shareable link for a file/folder, expiring after [expiryHours]; 0 or less asks for a link without expiry. */
    suspend fun share(
        path: String,
        expiryHours: Int = 24,
        password: String? = null,
    ): CapabilityResult<String> = CapabilityResult.Unsupported(Capability.Share, "Provider does not support generating share links")

    /** List active share links for a file/folder. */
    suspend fun listShares(path: String): CapabilityResult<List<ShareInfo>> =
        CapabilityResult.Unsupported(Capability.ListShares, "Provider does not support listing share links")

    /**
     * Every active share link of the account, not one path's — `share --list` without a
     * path asks for them. A provider that can only list the links of one path answers Unsupported, and the CLI then
     * refuses the path-less `share --list` with this reason instead of a bare usage error.
     */
    suspend fun listAllShares(): CapabilityResult<List<ShareInfo>> =
        CapabilityResult.Unsupported(Capability.ListShares, "Provider does not support listing share links across the account; give a path to list the links of one item")

    /** Revoke a share link by permission ID. */
    suspend fun revokeShare(
        path: String,
        shareId: String,
    ): CapabilityResult<Unit> = CapabilityResult.Unsupported(Capability.RevokeShare, "Provider does not support revoking share links")

    /**
     * The ordered references of the view [kind], at most [limit] of them, best first (see [ViewKind], [ViewRef]).
     * Providers that declare [Capability.View] for [kind] must override. Default is [CapabilityResult.Unsupported],
     * which is also what a provider answers for a kind it has but the server does not serve (a gateway without the
     * route): the engine then shows the view as unavailable instead of failing. A failure to reach the server throws,
     * like every other listing. A provider that cut the list (at [limit] or at a cap of its own) answers a [ViewList] with
     * `truncated` set, so the engine can say so; a plain list is one it did not cut.
     */
    suspend fun listView(
        kind: ViewKind,
        limit: Int,
    ): CapabilityResult<List<ViewRef>> = CapabilityResult.Unsupported(Capability.View(kind), "Provider does not support the $kind view")

    /**
     * Register a coarse-grained wake-signal callback. Providers that have a
     * server-pushed change feed (Internxt's socket.io `NOTIFICATIONS_URL`)
     * invoke [callback] once per observed remote mutation. A provider that
     * cannot tell its own mutations apart from another installation's on the
     * same account (Internxt: every unidrive sends the same client name) also
     * reports its own echoes. The callback is a "something changed,
     * walk the delta" hint — not authoritative payload — so the receiver
     * is expected to debounce and then trigger the normal [delta] walk.
     *
     * Default implementation is a no-op; providers without a push channel
     * inherit it.
     *
     * Called at most once per provider lifetime; the second call REPLACES
     * the first. Pass `{}` to detach. Implementations may invoke the
     * callback on any thread. The registration itself suspends instead of
     * blocking: the daemon calls it on its event loop, where a blocking
     * start (a token refresh over HTTP) would park every coroutine on it.
     */
    suspend fun onRemoteChangeHint(callback: () -> Unit) { /* default: no-op */ }

    /**
     * The daemon is paused ([paused] true) or resumed: a provider with a push channel closes it for the pause (a
     * channel that reconnects while nothing syncs is network and thread churn for nothing) and reopens it on resume.
     * Default: no-op.
     */
    suspend fun onRemoteChangePaused(paused: Boolean) { /* default: no-op */ }

    /**
     * The state of the push channel behind [onRemoteChangeHint], for `daemon.status` `notifications`. Null (the
     * default) means the provider reports none: the daemon shows `unsupported`. A provider that has a channel answers
     * a reading even while the channel is not open (`off`). Never carries the channel's endpoint: it is a credential.
     */
    fun remoteChangeChannelStatus(): RemoteChangeChannelStatus? = null

    /** Whether the daemon may stretch its remote poll to a safety interval while [remoteChangeChannelStatus] is connected. Default false: a channel that is only best effort leaves the poll at its interval. */
    fun remoteChangeChannelReplacesPoll(): Boolean = false

    fun close() {}

    /**
     * Algorithm this provider uses for `remoteHash` strings. Returning
     * null means the provider has no verifiable hash; callers MUST
     * treat that as "skip verification" rather than "verification
     * passed". Default null.
     */
    fun hashAlgorithm(): HashAlgorithm? = null

    /**
     * Whether [local] holds exactly the bytes of the cloud copy [remoteId] (at [remotePath]), proven WITHOUT downloading that copy,
     * for a provider whose rows carry no content hash of the plaintext ([hashAlgorithm] null; Internxt encrypts end to end, so the
     * network cannot hold one). The answer is a [ContentProof] only when a real comparison was made: same, or different. Null means
     * "this provider cannot tell" (the default, and every case the provider cannot prove: a stored shape it does not know, a
     * malformed record) and is never evidence of a difference; the caller falls back to a download and a byte compare.
     *
     * Reads [local] and the provider's metadata, writes nothing, and never logs or returns a hash value.
     * Throws what a metadata request throws (network, authentication); a caller treats that as "cannot tell" too.
     */
    suspend fun contentMatchesLocal(
        remoteId: String,
        remotePath: String,
        local: Path,
    ): ContentProof? = null

    /**
     * True when the provider reports a write token of its own in [CloudItem.version] and takes only that token as
     * `ifMatchETag` ([upload], [delete]): its content hash ([CloudItem.hash]) is never one, and handing it over would
     * refuse every conditional write (OneDrive compares `If-Match` with the Graph eTag). False (the default): the
     * provider has no separate token, and the engine's token for an item is its `remoteHash` (Internxt's version
     * token, or the content hash a provider checks itself).
     */
    val reportsItemVersions: Boolean get() = false

    /**
     * True when the provider's listings name a file's bytes ([CloudItem.contentId]; Internxt, OneDrive). A mount then fills the content id of rows written before it kept one, from one listing of their folders, once
     * per profile. False (the default): the provider names none, and nothing is listed for it.
     */
    val reportsContentIds: Boolean get() = false

    /**
     * Whether [upload] and [delete] check the `ifMatchETag` they are handed, and how: atomically on the
     * server, emulated by a read before the write, or not at all. The default is [ConditionalWrite.NONE], the safe side: a
     * provider that declares nothing is taken to guard nothing, so no caller counts on a token the provider may drop. A
     * provider whose writes do check the token overrides this, and the conformance suite holds the declaration to what the
     * writes do with a stale token.
     */
    val conditionalWrite: ConditionalWrite get() = ConditionalWrite.NONE

    /**
     * True when another download call for the same destination can reuse its staged bytes and ask for the rest with
     * `Range: bytes=<staged>-` ([org.krost.unidrive.http.ResumableStaging]), instead of starting from byte 0. A resuming
     * download takes a ranged body only from a 206 whose `Content-Range` starts at the staged offset and ends at the last
     * byte; a 200 restarts it from zero, and any other 206 is asked for again without Range. False means a new call
     * starts over; a transport may still retry internally during that call.
     */
    val resumesDownloads: Boolean get() = false

    /**
     * Hands the provider what an earlier answer said about the stored object of the item [remoteId]
     * names, for the engine to seed a download with ([StoredObject]; the row in state.db kept it over a daemon restart).
     * A provider that keeps no download hint ignores it. The seed never replaces an answer of this run: the engine hands it
     * over just before a download, and the provider reads only what no answer of its own has described.
     */
    fun seedStoredObject(
        remoteId: String,
        storedObject: StoredObject?,
    ) {}

    /**
     * Provider-specific status fields to render in `unidrive status`
     * after the shared fields (quota, tracked files, etc.). Empty
     * list (the default) means this provider contributes no extras.
     */
    fun statusFields(): List<StatusField> = emptyList()

    /**
     * The effective parallelism of this provider's multipart uploads, or null when it does not upload in parts.
     * `daemon.status` reports it so a client can show the configured setting.
     */
    fun multipartUploadConcurrency(): Int? = null

    /**
     * A runtime override of [multipartUploadConcurrency] (the daemon's
     * --upload-concurrency flag wins over the profile key). A provider that does
     * not upload in parts ignores it. Returns true when the override was applied.
     */
    fun overrideUploadConcurrency(
        concurrency: Int,
    ): Boolean = false

    /**
     * Optional warning for `relocate` when moving large data INTO this provider (`planSize` is the total bytes), e.g. a
     * known transport ceiling. Null (the default) means none.
     */
    fun transportWarning(planSize: Long): String? = null
}

/** What [CloudProvider.revokeToken] did at the provider. */
enum class TokenRevocation {
    /** The provider confirmed that the token (and the refresh token behind it) no longer works. */
    REVOKED,

    /** The provider has no call that revokes a token; the sign-out removed the local credentials only. */
    UNSUPPORTED,
}

data class ShareInfo(
    val id: String,
    val url: String,
    val type: String,
    val scope: String,
    val hasPassword: Boolean = false,
    val expiration: String? = null,
)

/** What [CloudProvider.folderStateById] found for a folder. */
enum class FolderState {
    /** The folder exists and is not in the trash. */
    LIVE,

    /** The folder itself is in the provider's trash. */
    TRASHED,

    /** The provider answered, and has no folder with this id. */
    NOT_FOUND,

    /** The provider cannot tell (the default for a provider without a lookup by id). */
    UNKNOWN,
}

/**
 * What [CloudProvider.itemStateById] found for an item asked for by its id. A folder flag
 * of null means the provider's meta did not say (the caller falls back to its own rows).
 */
sealed interface ItemRemoteState {
    /** The provider serves the item in its live namespace; a move by another client keeps it here, under its new parent. */
    data class Live(val isFolder: Boolean?) : ItemRemoteState

    /** The item sits in the provider's trash. */
    data class Trashed(val isFolder: Boolean?) : ItemRemoteState

    /** The provider answered and has no live or trashed item with this id (deleted for good). */
    data object NotFound : ItemRemoteState

    /** The provider cannot tell (the default for a provider without a lookup by id). */
    data object Unknown : ItemRemoteState
}

/**
 * Optional provider SPI: a tracked kind guides the lookup without changing the identity or the safety checks. The hint is advisory: a provider whose hinted endpoint answers 404 probes the other
 * kind with the same id before it reports absence, so a stale hint cannot turn a live item into a false not-found.
 * A provider without the interface keeps the two-argument deleteById; callers fall back to it when one is all they get.
 */
interface TypedDeleteProvider {
    suspend fun deleteById(remoteId: String, remotePath: String, isFolder: Boolean)
}

/**
 * The id-addressed defaults fall back to the path, which is the same item only where names are unique per folder. A
 * provider that [CloudProvider.allowsDuplicateNames] and forgot an override would act on whichever twin the path
 * resolves to, without a word; it fails here instead, before any request.
 */
internal fun refusePathFallbackWithTwins(
    provider: CloudProvider,
    operation: String,
    path: String,
) {
    if (provider.allowsDuplicateNames) {
        throw UnsupportedOperationException(
            "${provider.id} allows same-named siblings and must override $operation: a path may name the other twin (path: $path)",
        )
    }
}
