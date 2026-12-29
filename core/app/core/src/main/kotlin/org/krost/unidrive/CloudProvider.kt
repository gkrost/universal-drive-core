package org.krost.unidrive

import java.nio.file.Path

interface CloudProvider {
    val id: String
    val displayName: String

    /**
     * Sink for the request attempts of the provider's HTTP client; null detaches it. A provider without an HTTP client
     * ignores it. The sink never blocks or throws.
     */
    fun attachRequestMetrics(sink: org.krost.unidrive.http.RequestMetricsSink?) {}

    /** Read-only audit of stored objects; null when this provider cannot verify objects without downloading. */
    val remoteObjectAuditor: RemoteObjectAuditor? get() = null

    /**
     * The default [logout] sets it false. A provider that owns external state (tokens, sessions) computes it in the getter
     * and its setter then does nothing: a caller that must sign an instance out in memory calls [forgetCredentials].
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
     * Authenticates with the credentials stored for this profile, never interactively (no browser, console or device
     * code). Throws [NotSignedInException] or [AuthRequiredException] (Internxt: missing or expired) when no usable
     * sign-in is stored. A client with a human to ask then calls [signIn].
     */
    suspend fun authenticate()

    /**
     * The interactive sign-in: everything it shows, opens or asks goes through [console]. On return the instance is
     * authenticated as after [authenticate]. The default is [authenticate]: a provider whose stored configuration is the
     * credential (S3 keys, a local root) has nothing to ask.
     */
    suspend fun signIn(console: SignInConsole) = authenticate()

    /**
     * The stable id of the user the current credentials belong to (one identity call, no sign-in), or null when this
     * provider has no user (S3, local folders) or the answer carries none. Personal data: never logged.
     */
    suspend fun currentAccountId(): String? = null

    /**
     * Proves the stored credentials with ONE authenticated call (the cheapest the provider has) and returns what the
     * provider says about the account. It never signs in: no browser, console or device code, whatever is stored. An
     * instance that holds no credentials yet reads the stored ones in place, as [reloadCredentials] does.
     * Throws [NotSignedInException] when nothing is stored, an [AuthenticationException] when the provider refused the
     * credentials (revoked, expired beyond a refresh, wrong account), an [java.io.IOException] or a
     * [TransientNetworkException] when the provider could not be asked, any other [ProviderException] when it answered
     * with something unusable, and [UnsupportedOperationException] when the provider has no such call (the default).
     * The refresh of an expired token runs under the same latch as every other request of the instance: a caller that
     * must not race a running daemon's refresh asks the daemon's instance (`auth.check`), or holds the profile lock.
     */
    suspend fun checkCredentials(): CredentialProof = throw UnsupportedOperationException("$id has no credential check")

    /**
     * Picks up credentials stored for this profile after this instance authenticated: a running daemon calls it once
     * `auth.login` or `auth.complete` wrote new ones, so this instance and every later transfer use them without a
     * restart.
     * The default refuses: a reload must never reach a sign-in ([signIn]: browser, console prompt), and a daemon has
     * nobody to answer. Every provider overrides it: it reads the stored credentials in place, or calls [authenticate]
     * where that is provably non-interactive (S3: the keys are the credential; localfs: the root is). The provider
     * conformance suite holds every adapter to it.
     */
    suspend fun reloadCredentials() {
        throw UnsupportedOperationException(
            "$id must override reloadCredentials: the default never runs signIn() (it can prompt for a sign-in), " +
                "it states its own reload decision instead",
        )
    }

    /**
     * Drops the credentials held in memory: a running daemon calls it once `auth.logout` removed the stored ones, so
     * the instance stops reporting [isAuthenticated] and every later request fails as unauthenticated instead of using
     * the cached token. A refresh still under way stores nothing. The stored credentials are not touched, the provider
     * is not called and nothing is prompted for; [reloadCredentials] picks up a later sign-in. The default flips
     * [isAuthenticated]; a provider whose authenticated state is its in-memory token (setter does nothing) overrides.
     */
    suspend fun forgetCredentials() {
        isAuthenticated = false
    }

    /** Forgets cached credentials in memory. A provider that owns external resources overrides it to release them. */
    suspend fun logout() {
        isAuthenticated = false
    }

    /**
     * Invalidates the stored token at the provider, so a stale copy of the credential files stops working. [logout] only
     * forgets it locally; a sign-out calls this first, then [logout]. [TokenRevocation.REVOKED] only after the provider
     * confirmed. The default answers that there is no revoke call. Throws [AuthenticationException] when there is no
     * valid credential to revoke, and any other failure (unreachable, refused) as itself: the caller still signs out
     * locally.
     */
    suspend fun revokeToken(): TokenRevocation = TokenRevocation.UNSUPPORTED

    suspend fun listChildren(path: String): List<CloudItem>

    suspend fun getMetadata(path: String): CloudItem

    /**
     * Downloads [remotePath] to [destination] and returns the number of bytes written. A download that ends with fewer
     * bytes than the item has (closed connection, chunked response without `Content-Length`) must throw, not return the
     * short count. The mount re-checks the count against the item's size, but a provider that knows it should fail first.
     */
    suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long

    /** [download] that also captures the plaintext's SHA-256 while the staged file is written. */
    suspend fun downloadWithHash(
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long? = null,
    ): DownloadReceipt = DownloadReceipt(download(remotePath, destination))

    /** Download by remote ID, skipping the metadata lookup if the provider supports it. */
    suspend fun downloadById(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): Long = download(remotePath, destination)

    /** ID-addressed [downloadWithHash], keeping the fast path where supported. */
    suspend fun downloadByIdWithHash(
        remoteId: String,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long? = null,
    ): DownloadReceipt = DownloadReceipt(downloadById(remoteId, remotePath, destination))

    /**
     * Uploads a local file to [remotePath].
     * A non-null [existingRemoteId] makes a provider with replace-in-place (Internxt `PUT /files/{uuid}`) overwrite that
     * entry instead of creating one; the reconciler passes it for MODIFIED actions. Path-based providers ignore it.
     * A non-null [ifMatchETag] is the token the engine saw at plan time. A provider with conditional writes (OneDrive
     * `If-Match`) fails the write (412) on a concurrent remote edit instead of overwriting it; others ignore it, and null
     * means no guard. [conditionalWrite] (`upload`) declares which; the conformance suite holds providers to it.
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
     * [upload] from an [UploadSource]: X-tra ciphertext is re-derived on demand and never written to a shared temp file.
     * A provider overrides ONE of the two forms. One that reads only through the source overrides this (its [Path] form
     * is then the default, a [PathUploadSource]). One that knows only files overrides the [Path] form; this default
     * serves a source backed by a real file and refuses one that is not, rather than staging the bytes somewhere.
     * Overriding neither recurses between the two defaults on the first upload.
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
     * Discards staged upload state kept for [localPath] (Internxt's encrypted resume copy and its tombstone sidecar).
     * The delete of a never-uploaded file calls this, so the only other copy of the content goes with it.
     */
    suspend fun discardStagedUpload(localPath: String) {}

    /**
     * The upload of the new file at [remotePath] is given up for good; called before its never-uploaded row is deleted.
     * A provider whose unfinished upload of a new name leaves state in the cloud (OneDrive's upload session and the
     * empty item it reserves) removes what is provably its own, and nothing else. Throws a transient failure, so the
     * caller keeps its row and asks again.
     */
    suspend fun abandonNewUpload(remotePath: String) {}

    /**
     * Delete the remote item at [remotePath].
     * A non-null [ifMatchETag] makes the delete conditional (OneDrive sends `If-Match`): a concurrent edit fails it
     * (412) instead of destroying a version the engine never saw. Providers without it ignore it; null deletes
     * unconditionally. Declared in [conditionalWrite] (`delete`).
     */
    suspend fun delete(remotePath: String, ifMatchETag: String? = null)

    /**
     * Deletes by [remoteId] instead of resolving [remotePath] by name, which picks the first of same-named siblings and
     * can trash the wrong twin. Callers that hold the row's cloud id (non-`local:`) route here. [remotePath] is for error
     * messages and for providers without an id-addressed delete: the default falls back to [delete], but refuses on a
     * provider that [allowsDuplicateNames], which must override this.
     */
    suspend fun deleteById(
        remoteId: String,
        remotePath: String,
    ) {
        refusePathFallbackWithTwins(this, "deleteById", remotePath)
        delete(remotePath)
    }

    /**
     * Deletes many items by cloud id. Each keeps the semantics of its own [deleteById] (same trash, refusals,
     * already-gone shapes); only the number of round trips may differ. The answer has one slot per item of [items], in
     * order: null when deleted, else the error its own delete would have thrown, so a batch never fails silently. Only a
     * cancellation propagates.
     * The default asks item by item ([deleteOneCatching]). A provider with a real batch call overrides it and declares
     * [Capability.BatchDelete]. A decorator built `CloudProvider by inner` hands the batch to the inner provider, so one
     * that guards [deleteById] must override this too.
     */
    suspend fun deleteMany(items: List<DeleteRequest>): List<Throwable?> = items.map { deleteOneCatching(it) }

    /**
     * Deletes the item at [remotePath] FOR GOOD, bypassing the provider's trash where it has one. Never the default of
     * any code path: only `rm --permanent` reaches it, behind its own confirmation. Providers with
     * [Capability.PermanentDelete] override this; the default answers [CapabilityResult.Unsupported] without a request,
     * not a silent trash-delete.
     */
    suspend fun deletePermanently(remotePath: String): CapabilityResult<Unit> =
        CapabilityResult.Unsupported(Capability.PermanentDelete, "Provider cannot delete for good")

    /**
     * [deletePermanently] by the row's cloud id: a delete for good must not reach the wrong one of two same-named
     * siblings. The default falls back to the path, and refuses on a provider that [allowsDuplicateNames].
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
     * All items of the provider's OWN trash (the provider pages internally), not the local emulation of `TrashManager`.
     * Providers with [Capability.RemoteTrash] override this; the default answers [CapabilityResult.Unsupported] without
     * a request.
     */
    suspend fun listTrash(): CapabilityResult<List<TrashItem>> =
        CapabilityResult.Unsupported(Capability.RemoteTrash, "Provider does not expose its trash")

    /**
     * [items] of [listTrash] with [TrashItem.originalPath] filled in. A lookup per distinct folder, so only the verbs
     * that filter by path (`trash.list`) ask for it, never [listTrash]. An item whose path the provider cannot name stays
     * as it is.
     */
    suspend fun resolveTrashPaths(items: List<TrashItem>): List<TrashItem> = items

    /**
     * Empties the provider's OWN trash for good. Never the default of any code path: only `trash purge --remote --all`
     * reaches it, behind its own confirmation. A provider that only enqueues the deletion (Internxt above 10,000 items)
     * answers [TrashEmptyOutcome.Queued], and the caller reports that, not a completion. Providers with
     * [Capability.RemoteTrash] override this; the default answers [CapabilityResult.Unsupported] without a request.
     */
    suspend fun emptyTrash(): CapabilityResult<TrashEmptyOutcome> =
        CapabilityResult.Unsupported(Capability.RemoteTrash, "Provider cannot empty its trash")

    /**
     * Purges [items] from the provider's OWN trash for good; the ids are those [listTrash] answered, so a caller can
     * only name items the provider holds in the trash. A provider whose delete is not conditional on the trash status
     * checks the trash again right before deleting and leaves out what is gone (Internxt does); the answer names what was
     * purged and what skipped. Reached by `trash purge --remote`, behind its confirmation, and the daemon's
     * `trash.purge` verb, behind its presence guard. Providers with [Capability.RemoteTrash] override this; the default
     * answers [CapabilityResult.Unsupported] without a request.
     */
    suspend fun purgeTrash(items: List<TrashItem>): CapabilityResult<TrashPurgeOutcome> =
        CapabilityResult.Unsupported(Capability.RemoteTrash, "Provider cannot purge its trash")

    /**
     * Puts [item] (from [listTrash]) back in the folder it was trashed from, never anywhere else: a parent that is gone
     * or trashed answers [TrashRestoreOutcome.ParentGone], a name taken there [TrashRestoreOutcome.NameTaken]. Callers go
     * through [restoreTrashItem], which first checks the item is still trashed and its parent live. Providers with
     * [Capability.RemoteTrashRestore] override this; the default answers [TrashRestoreOutcome.Unsupported].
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
     * The folder item of [path] with no request, for a folder that is going to hold an item. Providers with
     * [Capability.ImplicitFolders] override this.
     */
    fun implicitFolder(path: String): CapabilityResult<CloudItem> =
        CapabilityResult.Unsupported(Capability.ImplicitFolders, "Folders of this provider are not implicit")

    /**
     * Creates several folders, in one round trip where the API allows (Internxt's bulk `POST /folders`, capped at 5 per
     * call). One [CloudItem] per requested path, in order. A bulk implementation chunks to the server's cap and handles
     * partial success and 409 conflicts itself.
     */
    suspend fun createFolders(paths: List<String>): List<CloudItem> = paths.map { createFolder(it) }

    /**
     * Why this provider refuses to create, upload or move an item to [path] by its name alone, decided without a
     * request; null when it does not. It is the [NameRefusedException.reason] the write would raise (Internxt with
     * `internxt_strict_names`: `name_incompatible: <rule>`). The mount's mkdir, create and rename ask here first, since a
     * created file reaches the provider only at its upload.
     */
    fun newNameIssue(path: String): String? = null

    /**
     * Why this provider's own clients would not accept a cloud item at [path], decided without a request; null when they
     * would or strict-name mode is off. The gather asks before materialising a cloud item: a refused one is quarantined
     * (never materialised, never uploaded over, reported as blocked by name), the way the official client skips it.
     */
    fun existingNameIssue(path: String): String? = null

    /**
     * Whether the strict-name mode (Internxt's `internxt_strict_names`) is on; null when the provider has none.
     * `daemon.status` reports it under `provider_health.strict_names`.
     */
    val strictNameMode: Boolean? get() = null

    /**
     * A non-null [ifMatchETag] is the file version the caller recorded: a provider with a conditional move (S3) refuses
     * another one with [RemoteConflictException] and leaves the source; others ignore it. A decorator hands it on, here
     * and in [moveById].
     */
    suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String? = null,
    ): CloudItem

    /**
     * Moves by [remoteId] instead of resolving [fromPath] by name, as [deleteById]; the engine comes here whenever the
     * row has a cloud id. The default falls back to [move], and refuses where [allowsDuplicateNames].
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
     * [onPageProgress] fires as pages accumulate, for a heartbeat: at least once in a scan of 10 s or more (see
     * [ScanHeartbeat]). A provider whose listing is one call may ignore it; the engine still emits a final count.
     * [scanContext] switches the provider into resumable mode: each page is persisted via [ScanContext.persistPage]
     * before the next is requested, and [ScanContext.resumeMarker] says where an interrupted scan stopped. A provider
     * without resume may ignore it. The engine clears the staged inventory after a complete scan; a partial one is left
     * for the next launch.
     */
    suspend fun delta(
        cursor: String?,
        onPageProgress: ((itemsSoFar: Int) -> Unit)? = null,
        scanContext: ScanContext? = null,
    ): DeltaPage

    /**
     * True when every [delta] lists the WHOLE remote tree whatever cursor it gets and reports deletions only by omission
     * (localfs). The engine then runs the absence sweep on every gather, as for a null cursor; otherwise an item removed
     * remotely after the first sync would never be removed here.
     */
    val deltaIsFullListing: Boolean get() = false

    /**
     * True when the drive can hold two live items with the same name in one folder (Internxt). An item that an
     * incremental [delta] reports at a path tracked for another item is then a duplicate, kept beside it under a
     * decorated local name, not a replacement. The default is the safe side: an adapter that declares nothing gets the
     * id-addressed defaults' refusal instead of a path fallback that may hit the other twin. A provider whose names are
     * unique per folder declares false.
     */
    val allowsDuplicateNames: Boolean get() = true

    /**
     * Whether the drive tells names apart by case. The engine folds case for identity where this folds or the local
     * file system does: a second name differing only in case is then refused instead of landing on the first. The default
     * is the safe side, folding: a case-sensitive drive taken for folding only sees twins refused, while the reverse
     * mistake would let one file overwrite the other. Every provider in this repository declares its own.
     */
    val caseSensitivity: CaseSensitivity get() = CaseSensitivity.INSENSITIVE_PRESERVING

    /**
     * Fast first-sync bootstrap: a cursor for the remote state *now* without enumerating, so later [delta] calls report
     * only future changes. Existing items stay invisible until they change; callers should surface that. Providers with
     * [Capability.FastBootstrap] must override (OneDrive: `?token=latest`). A provider must honour
     * [ScanContext.readOnly] here too: a preview's bootstrap leaves no persistent side effect (OneDrive: no
     * `delta_last_seen` stamp).
     */
    suspend fun deltaFromLatest(scanContext: ScanContext? = null): CapabilityResult<DeltaPage> =
        CapabilityResult.Unsupported(Capability.FastBootstrap, "Provider does not support token=latest bootstrap")

    suspend fun quota(): QuotaInfo

    /**
     * Per-file size cap in bytes: the profile's configured one or the provider's documented hard cap, else null.
     * `CloudRelocator.preflightOversized` flags oversized files with it at planning time, before a PUT runs to its full
     * timeout.
     */
    fun maxFileSizeBytes(): Long? = null

    /** Whether a remote item still exists by ID. Callers that require verification check [capabilities] first. */
    suspend fun verifyItemExists(remoteId: String): CapabilityResult<Boolean> =
        CapabilityResult.Unsupported(Capability.VerifyItem, "Provider cannot verify item existence by ID")

    /**
     * The state of folder [remoteId] now, asked by id. The engine asks after an upload whose path walk proved a tracked
     * folder gone, and tombstones that folder's rows only on [FolderState.TRASHED] or [FolderState.NOT_FOUND], which must
     * come from a call that succeeded. A provider that cannot tell answers [FolderState.UNKNOWN] (the default). A failed
     * call (unreachable, 5xx, timeout) throws: it proves nothing, and the engine changes nothing on it.
     */
    suspend fun folderStateById(remoteId: String): FolderState = FolderState.UNKNOWN

    /**
     * The state of item [remoteId] (file OR folder) now, asked by id: [ItemRemoteState.Live] when served in the live
     * namespace (moved by another client included), [ItemRemoteState.Trashed], [ItemRemoteState.NotFound] when the
     * provider answered and has no such item (deleted for good), [ItemRemoteState.Unknown] when it cannot tell (the
     * default). The state decides; a path the caller shows comes from its own rows, which can lag another client's move.
     * A failed call (unreachable, 5xx, timeout) throws: it proves nothing, and the caller changes nothing on it.
     */
    suspend fun itemStateById(remoteId: String): ItemRemoteState = ItemRemoteState.Unknown

    /**
     * Sets the modification time of file [remoteId] at [remotePath] without sending its bytes again, and answers the
     * item as the provider now reports it (time, write token, hash, as the next listing delivers them), so the caller
     * records that and the listing reads as no change. [ifMatch] is the recorded write token: another cloud version is
     * refused with [RemoteConflictException], so a time change never adopts unseen content. Providers with
     * [Capability.SetModifiedTime] override this and may still answer Unsupported for a file they cannot change in place
     * (an S3 object above the single-copy limit, or encrypted with a key the copy would need).
     */
    suspend fun setModifiedTime(
        remoteId: String,
        remotePath: String,
        modified: java.time.Instant,
        ifMatch: String?,
    ): CapabilityResult<CloudItem> =
        CapabilityResult.Unsupported(Capability.SetModifiedTime, "Provider cannot change a file's modification time without an upload")

    /**
     * Whether the listing's time is the one [setModifiedTime] writes. False for S3, which lists Last-Modified while the
     * writable time is `x-amz-meta-mtime`: a caller then never takes "the row holds this time" for "the cloud does" and
     * asks the provider, which compares the time it holds itself.
     */
    val listsSettableTime: Boolean get() = true

    /** A shareable link expiring after [expiryHours]; 0 or less asks for a link without expiry. */
    suspend fun share(
        path: String,
        expiryHours: Int = 24,
        password: String? = null,
    ): CapabilityResult<String> = CapabilityResult.Unsupported(Capability.Share, "Provider does not support generating share links")

    /** List active share links for a file/folder. */
    suspend fun listShares(path: String): CapabilityResult<List<ShareInfo>> =
        CapabilityResult.Unsupported(Capability.ListShares, "Provider does not support listing share links")

    /**
     * Every active share link of the account, for `share --list` without a path. A provider that can only list one
     * path's links answers Unsupported, and the CLI refuses the path-less form with this reason.
     */
    suspend fun listAllShares(): CapabilityResult<List<ShareInfo>> =
        CapabilityResult.Unsupported(Capability.ListShares, "Provider does not support listing share links across the account; give a path to list the links of one item")

    /** Revoke a share link by permission ID. */
    suspend fun revokeShare(
        path: String,
        shareId: String,
    ): CapabilityResult<Unit> = CapabilityResult.Unsupported(Capability.RevokeShare, "Provider does not support revoking share links")

    /**
     * The references of view [kind], best first, at most [limit] (see [ViewKind], [ViewRef]). Providers with
     * [Capability.View] for [kind] must override. [CapabilityResult.Unsupported] is also the answer for a kind the server
     * does not serve (a gateway without the route): the engine shows the view as unavailable instead of failing. A
     * failure to reach the server throws. A list cut at [limit] or an own cap is a [ViewList] with `truncated` set.
     */
    suspend fun listView(
        kind: ViewKind,
        limit: Int,
    ): CapabilityResult<List<ViewRef>> = CapabilityResult.Unsupported(Capability.View(kind), "Provider does not support the $kind view")

    /**
     * Registers a coarse wake-up callback for a server-pushed change feed (Internxt's socket.io `NOTIFICATIONS_URL`),
     * invoked once per observed remote mutation. A provider that cannot tell its own mutations from another
     * installation's on the same account (Internxt: every unidrive sends the same client name) reports its echoes too.
     * It is a "something changed, walk the delta" hint, not a payload: the receiver debounces and runs [delta].
     * The default is a no-op. A second call REPLACES the first callback; `{}` detaches. The callback may run on any
     * thread. Registration suspends rather than blocks: the daemon calls it on its event loop, where a blocking start (a
     * token refresh over HTTP) would park every coroutine.
     */
    suspend fun onRemoteChangeHint(callback: () -> Unit) { /* default: no-op */ }

    /** The daemon is paused or resumed: a provider with a push channel closes it for the pause and reopens it on resume. */
    suspend fun onRemoteChangePaused(paused: Boolean) { /* default: no-op */ }

    /**
     * State of the push channel behind [onRemoteChangeHint], for `daemon.status` `notifications`. Null means none
     * (`unsupported`). A provider with a channel answers even while it is not open (`off`). Never carries the channel's
     * endpoint: it is a credential.
     */
    fun remoteChangeChannelStatus(): RemoteChangeChannelStatus? = null

    /** Whether the daemon may stretch its poll to a safety interval while the channel is connected (best effort: false). */
    fun remoteChangeChannelReplacesPoll(): Boolean = false

    fun close() {}

    /**
     * Algorithm of this provider's `remoteHash` strings. Null means no verifiable hash: callers MUST treat that as
     * "skip verification", not "verification passed".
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
     * True when the provider has a write token of its own in [CloudItem.version] and takes only that as `ifMatchETag`
     * ([upload], [delete]): its content hash ([CloudItem.hash]) would refuse every conditional write (OneDrive compares
     * `If-Match` with the Graph eTag). False: the engine's token for an item is its `remoteHash` (Internxt's version
     * token, or a content hash the provider checks itself).
     */
    val reportsItemVersions: Boolean get() = false

    /**
     * True when listings name a file's bytes ([CloudItem.contentId]; Internxt, OneDrive). A mount then fills the content
     * id of rows written without one, from one listing of their folders, once per profile.
     */
    val reportsContentIds: Boolean get() = false

    /**
     * Whether and how [upload] and [delete] check `ifMatchETag`: atomically on the server, emulated by a read before the
     * write, or not at all. The default is [ConditionalWrite.NONE], the safe side, so no caller counts on a token the
     * provider may drop. The conformance suite holds the declaration to what a write does with a stale token.
     */
    val conditionalWrite: ConditionalWrite get() = ConditionalWrite.NONE

    /**
     * True when another download call for the same destination can reuse the staged bytes with `Range: bytes=<staged>-`
     * ([org.krost.unidrive.http.ResumableStaging]). A resuming download takes a ranged body only from a 206 whose
     * `Content-Range` starts at the staged offset and ends at the last byte; a 200 restarts from zero, and any other 206
     * is asked for again without Range. False means a new call starts over (a transport may still retry within one).
     */
    val resumesDownloads: Boolean get() = false

    /**
     * Hands over what an earlier answer said about the stored object of item [remoteId] ([StoredObject], kept in
     * state.db over a restart) just before a download. The provider reads only what no answer of this run has described:
     * the seed never replaces one.
     */
    fun seedStoredObject(
        remoteId: String,
        storedObject: StoredObject?,
    ) {}

    /** Provider-specific fields for `unidrive status`, after the shared ones. */
    fun statusFields(): List<StatusField> = emptyList()

    /**
     * Effective parallelism of multipart uploads, or null when it does not upload in parts. Reported by
     * `daemon.status`.
     */
    fun multipartUploadConcurrency(): Int? = null

    /**
     * Runtime override of [multipartUploadConcurrency] (the daemon's `--upload-concurrency` wins over the profile key).
     * A provider that does not upload in parts ignores it. Returns true when applied.
     */
    fun overrideUploadConcurrency(
        concurrency: Int,
    ): Boolean = false

    /** Optional warning for `relocate` when moving [planSize] bytes INTO this provider (e.g. a transport ceiling). */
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
 * What [CloudProvider.itemStateById] found. A folder flag of null means the provider's meta did not say (the caller
 * falls back to its own rows).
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
 * Optional SPI: a tracked kind guides the lookup without changing identity or safety checks. The hint is advisory:
 * on a 404 from the hinted endpoint the provider probes the other kind with the same id before reporting absence, so
 * a stale hint cannot turn a live item into a false not-found. Without the interface callers use the two-argument
 * deleteById.
 */
interface TypedDeleteProvider {
    suspend fun deleteById(remoteId: String, remotePath: String, isFolder: Boolean)
}

/**
 * The id-addressed defaults fall back to the path, the same item only where names are unique per folder. A provider
 * that [CloudProvider.allowsDuplicateNames] and forgot an override fails here, before any request, instead of acting
 * on whichever twin the path resolves to.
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
