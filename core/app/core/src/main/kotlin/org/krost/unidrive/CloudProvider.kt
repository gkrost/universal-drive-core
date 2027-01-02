package org.krost.unidrive

import java.nio.file.Path

interface CloudProvider {
    val id: String
    val displayName: String

    /** Sink for the provider's HTTP request attempts; null detaches it. Never blocks or throws. */
    fun attachRequestMetrics(sink: org.krost.unidrive.http.RequestMetricsSink?) {}

    /** Read-only audit of stored objects; null when unsupported without downloading. */
    val remoteObjectAuditor: RemoteObjectAuditor? get() = null

    /** Providers that compute this from external state may make the setter a no-op; use [forgetCredentials] to sign out in memory. */
    var isAuthenticated: Boolean

    val canAuthenticate: Boolean get() = false

    /** Capabilities this adapter implements; unimplemented optional methods return [CapabilityResult.Unsupported]. */
    fun capabilities(): Set<Capability>

    /** Non-interactive auth using stored credentials; throws [NotSignedInException] or [AuthRequiredException] when none are usable. */
    suspend fun authenticate()

    /** Interactive sign-in through [console]; defaults to [authenticate] for non-interactive providers. */
    suspend fun signIn(console: SignInConsole) = authenticate()

    /** Stable account id from stored credentials (one identity call, no sign-in), or null. Personal data: never logged. */
    suspend fun currentAccountId(): String? = null

    /**
     * Proves stored credentials with one cheap non-interactive call (reading stored ones if none are held).
     * Throws [NotSignedInException], [AuthenticationException], [java.io.IOException]/[TransientNetworkException],
     * [ProviderException], or [UnsupportedOperationException] (default). Shares the instance's token-refresh latch.
     */
    suspend fun checkCredentials(): CredentialProof = throw UnsupportedOperationException("$id has no credential check")

    /**
     * Loads newly stored credentials into this instance without prompting. Default throws because a daemon has no
     * interactive user; every provider must override (conformance suite enforced).
     */
    suspend fun reloadCredentials() {
        throw UnsupportedOperationException(
            "$id must override reloadCredentials: the default never runs signIn() (it can prompt for a sign-in), " +
                "it states its own reload decision instead",
        )
    }

    /**
     * Drops in-memory credentials without touching stored state or calling the provider. An in-flight refresh must
     * store nothing. Providers whose [isAuthenticated] setter is a no-op must override.
     */
    suspend fun forgetCredentials() {
        isAuthenticated = false
    }

    suspend fun logout() {
        isAuthenticated = false
    }

    /** Revokes stored tokens at the provider before local [logout]. Returns [TokenRevocation.REVOKED] only when confirmed. */
    suspend fun revokeToken(): TokenRevocation = TokenRevocation.UNSUPPORTED

    suspend fun listChildren(path: String): List<CloudItem>

    suspend fun getMetadata(path: String): CloudItem

    /** Downloads [remotePath] to [destination] and returns bytes written. Must throw on short reads, not return a short count. */
    suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long

    /** [download] that also captures the plaintext's SHA-256 while writing. */
    suspend fun downloadWithHash(
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long? = null,
    ): DownloadReceipt = DownloadReceipt(download(remotePath, destination))

    suspend fun downloadById(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): Long = download(remotePath, destination)

    suspend fun downloadByIdWithHash(
        remoteId: String,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long? = null,
    ): DownloadReceipt = DownloadReceipt(downloadById(remoteId, remotePath, destination))

    /**
     * Uploads [localPath] to [remotePath]. Non-null [existingRemoteId] overwrites in place where supported;
     * non-null [ifMatchETag] guards concurrent edits where [conditionalWrite] is enabled.
     */
    suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String? = null,
        ifMatchETag: String? = null,
        onProgress: ((Long, Long) -> Unit)? = null,
    ): CloudItem = upload(PathUploadSource(localPath), remotePath, existingRemoteId, ifMatchETag, onProgress)

    /**
     * [upload] from an [UploadSource]. Providers must override exactly one of the [Path] or [UploadSource] forms
     * (overriding neither recurses infinitely).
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

    /** Discards staged upload state kept for [localPath] when a never-uploaded file is deleted. */
    suspend fun discardStagedUpload(localPath: String) {}

    /** Cleans up provider-side state left by an abandoned upload of a new file at [remotePath]. Throws on transient failure. */
    suspend fun abandonNewUpload(remotePath: String) {}

    /** Deletes [remotePath]; non-null [ifMatchETag] makes it conditional where [conditionalWrite] is enabled. */
    suspend fun delete(remotePath: String, ifMatchETag: String? = null)

    /** Deletes by [remoteId]. Refuses path fallback when [allowsDuplicateNames] is true. */
    suspend fun deleteById(
        remoteId: String,
        remotePath: String,
    ) {
        refusePathFallbackWithTwins(this, "deleteById", remotePath)
        delete(remotePath)
    }

    /**
     * Deletes many items by id. Returns one slot per item (null on success, else its error); only cancellation
     * propagates. Decorators guarding [deleteById] must override this too.
     */
    suspend fun deleteMany(items: List<DeleteRequest>): List<Throwable?> = items.map { deleteOneCatching(it) }

    /** Deletes [remotePath] permanently, bypassing provider trash. Requires [Capability.PermanentDelete]. */
    suspend fun deletePermanently(remotePath: String): CapabilityResult<Unit> =
        CapabilityResult.Unsupported(Capability.PermanentDelete, "Provider cannot delete for good")

    /** [deletePermanently] by cloud id; refuses path fallback when [allowsDuplicateNames] is true. */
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

    /** Lists the provider's own trash (paged internally). Requires [Capability.RemoteTrash]. */
    suspend fun listTrash(): CapabilityResult<List<TrashItem>> =
        CapabilityResult.Unsupported(Capability.RemoteTrash, "Provider does not expose its trash")

    /** Fills [TrashItem.originalPath] where resolvable; separate from [listTrash] because it costs a lookup per folder. */
    suspend fun resolveTrashPaths(items: List<TrashItem>): List<TrashItem> = items

    /** Empties the provider's trash permanently; returns [TrashEmptyOutcome.Queued] if only enqueued. */
    suspend fun emptyTrash(): CapabilityResult<TrashEmptyOutcome> =
        CapabilityResult.Unsupported(Capability.RemoteTrash, "Provider cannot empty its trash")

    /** Purges [items] from provider trash; providers without conditional trash-delete must re-check membership first. */
    suspend fun purgeTrash(items: List<TrashItem>): CapabilityResult<TrashPurgeOutcome> =
        CapabilityResult.Unsupported(Capability.RemoteTrash, "Provider cannot purge its trash")

    /** Restores [item] to its original folder only; requires [Capability.RemoteTrashRestore]. */
    suspend fun restoreTrash(item: TrashItem): TrashRestoreOutcome = TrashRestoreOutcome.Unsupported

    /** Newest first, current content first; [remoteId] disambiguates twins. Throws [RemoteItemNotFoundException] if missing. */
    suspend fun listVersions(
        remotePath: String,
        remoteId: String? = null,
    ): CapabilityResult<List<RemoteVersion>> = CapabilityResult.Unsupported(Capability.RemoteVersions, "Provider keeps no versions")

    /** Makes old bytes current without uploading (destructive-class write). */
    suspend fun restoreVersion(
        remotePath: String,
        versionId: String,
        remoteId: String? = null,
    ): CapabilityResult<VersionRestoreOutcome> = CapabilityResult.Unsupported(Capability.RemoteVersions, "Provider keeps no versions")

    /** Moves selected versions to provider trash, never deleting permanently. */
    suspend fun pruneVersions(
        remotePath: String,
        versions: List<RemoteVersion>,
        remoteId: String? = null,
    ): CapabilityResult<VersionPruneOutcome> = CapabilityResult.Unsupported(Capability.RemoteVersionsPrune, "Provider cannot prune versions")

    suspend fun createFolder(path: String): CloudItem

    /** Returns a folder item for [path] without a request. Requires [Capability.ImplicitFolders]. */
    fun implicitFolder(path: String): CapabilityResult<CloudItem> =
        CapabilityResult.Unsupported(Capability.ImplicitFolders, "Folders of this provider are not implicit")

    /** Creates several folders, preserving order; bulk implementations chunk to server caps and handle 409/partial success. */
    suspend fun createFolders(paths: List<String>): List<CloudItem> = paths.map { createFolder(it) }

    /** Local check returning [NameRefusedException.reason] if this provider would refuse creating/moving to [path], else null. */
    fun newNameIssue(path: String): String? = null

    /** Local check returning why an existing cloud item at [path] would be rejected by official clients, else null. */
    fun existingNameIssue(path: String): String? = null

    /** Whether strict-name mode is enabled; null when the provider has none. */
    val strictNameMode: Boolean? get() = null

    /** Conditional move when [ifMatchETag] is supported; decorators must forward it here and in [moveById]. */
    suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String? = null,
    ): CloudItem

    /** Moves by [remoteId]; refuses path fallback when [allowsDuplicateNames] is true. */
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
     * Returns remote changes since [cursor]. [onPageProgress] fires for heartbeat (see [ScanHeartbeat]);
     * [scanContext] enables resumable page persistence via [ScanContext.persistPage].
     */
    suspend fun delta(
        cursor: String?,
        onPageProgress: ((itemsSoFar: Int) -> Unit)? = null,
        scanContext: ScanContext? = null,
    ): DeltaPage

    /** True when every [delta] lists the full tree regardless of cursor, requiring an absence sweep on each gather. */
    val deltaIsFullListing: Boolean get() = false

    /** True when a folder can hold same-named live items. Defaults to true so adapters without an id override fail safely. */
    val allowsDuplicateNames: Boolean get() = true

    /** Name case semantics; defaults to folding (the safe side). Every provider in this repository declares its own. */
    val caseSensitivity: CaseSensitivity get() = CaseSensitivity.INSENSITIVE_PRESERVING

    /** Returns a cursor for current remote state without enumerating; must honor [ScanContext.readOnly]. */
    suspend fun deltaFromLatest(scanContext: ScanContext? = null): CapabilityResult<DeltaPage> =
        CapabilityResult.Unsupported(Capability.FastBootstrap, "Provider does not support token=latest bootstrap")

    suspend fun quota(): QuotaInfo

    /** Per-file size cap in bytes (configured or provider hard cap), else null. */
    fun maxFileSizeBytes(): Long? = null

    suspend fun verifyItemExists(remoteId: String): CapabilityResult<Boolean> =
        CapabilityResult.Unsupported(Capability.VerifyItem, "Provider cannot verify item existence by ID")

    /** Current state of folder [remoteId]; returns [FolderState.UNKNOWN] if unsupported. Throws on request failure. */
    suspend fun folderStateById(remoteId: String): FolderState = FolderState.UNKNOWN

    /** Current state of item [remoteId]; returns [ItemRemoteState.Unknown] if unsupported. Throws on request failure. */
    suspend fun itemStateById(remoteId: String): ItemRemoteState = ItemRemoteState.Unknown

    /**
     * Updates modification time of [remoteId] without re-uploading, returning the updated item.
     * [ifMatch] rejects concurrent remote versions with [RemoteConflictException].
     */
    suspend fun setModifiedTime(
        remoteId: String,
        remotePath: String,
        modified: java.time.Instant,
        ifMatch: String?,
    ): CapabilityResult<CloudItem> =
        CapabilityResult.Unsupported(Capability.SetModifiedTime, "Provider cannot change a file's modification time without an upload")

    /** False when listings expose a different timestamp than [setModifiedTime] writes (e.g. S3 Last-Modified vs meta-mtime). */
    val listsSettableTime: Boolean get() = true

    /** Creates a shareable link expiring after [expiryHours] (<= 0 for no expiry). */
    suspend fun share(
        path: String,
        expiryHours: Int = 24,
        password: String? = null,
    ): CapabilityResult<String> = CapabilityResult.Unsupported(Capability.Share, "Provider does not support generating share links")

    suspend fun listShares(path: String): CapabilityResult<List<ShareInfo>> =
        CapabilityResult.Unsupported(Capability.ListShares, "Provider does not support listing share links")

    suspend fun listAllShares(): CapabilityResult<List<ShareInfo>> =
        CapabilityResult.Unsupported(Capability.ListShares, "Provider does not support listing share links across the account; give a path to list the links of one item")

    suspend fun revokeShare(
        path: String,
        shareId: String,
    ): CapabilityResult<Unit> = CapabilityResult.Unsupported(Capability.RevokeShare, "Provider does not support revoking share links")

    /** Lists up to [limit] items of view [kind] (best first). Returns Unsupported when the server lacks the route. */
    suspend fun listView(
        kind: ViewKind,
        limit: Int,
    ): CapabilityResult<List<ViewRef>> = CapabilityResult.Unsupported(Capability.View(kind), "Provider does not support the $kind view")

    /**
     * Registers a coarse wake-up hint for server-pushed changes (may include echoes). Replaces any previous callback;
     * may fire on any thread. Suspends so callers on an event loop are not blocked.
     */
    suspend fun onRemoteChangeHint(callback: () -> Unit) {  }

    /** Closes the push channel while paused and reopens on resume. */
    suspend fun onRemoteChangePaused(paused: Boolean) {  }

    /** Push channel state, or null if unsupported. Never carries the channel endpoint (it is a credential). */
    fun remoteChangeChannelStatus(): RemoteChangeChannelStatus? = null

    /** Whether polling may stretch to a safety interval while the push channel is connected. */
    fun remoteChangeChannelReplacesPoll(): Boolean = false

    fun close() {}

    /** Algorithm of `remoteHash`; null means no verifiable hash (skip verification, do not treat as passed). */
    fun hashAlgorithm(): HashAlgorithm? = null

    /**
     * Proves without downloading whether [local] matches [remoteId]. Returns null when unprovable (never means
     * different). Never logs or returns hash values. Throws on metadata request failure.
     */
    suspend fun contentMatchesLocal(
        remoteId: String,
        remotePath: String,
        local: Path,
    ): ContentProof? = null

    /** True when `ifMatchETag` must be [CloudItem.version] rather than [CloudItem.hash]. */
    val reportsItemVersions: Boolean get() = false

    /** True when listings populate [CloudItem.contentId]. */
    val reportsContentIds: Boolean get() = false

    /** How `ifMatchETag` is checked on [upload] and [delete]. Defaults to [ConditionalWrite.NONE]. */
    val conditionalWrite: ConditionalWrite get() = ConditionalWrite.NONE

    /** True when a subsequent download to the same destination can resume via `Range: bytes=<staged>-`. */
    val resumesDownloads: Boolean get() = false

    /** Seeds persisted [StoredObject] metadata for [remoteId] before a download; never overrides live metadata. */
    fun seedStoredObject(
        remoteId: String,
        storedObject: StoredObject?,
    ) {}

    fun statusFields(): List<StatusField> = emptyList()

    /** Effective multipart upload parallelism, or null if unsupported. */
    fun multipartUploadConcurrency(): Int? = null

    /** Overrides [multipartUploadConcurrency] at runtime. Returns true if applied. */
    fun overrideUploadConcurrency(
        concurrency: Int,
    ): Boolean = false

    fun transportWarning(planSize: Long): String? = null
}

enum class TokenRevocation {
    REVOKED,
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

enum class FolderState {
    LIVE,
    TRASHED,
    NOT_FOUND,
    UNKNOWN,
}

/** Result of [CloudProvider.itemStateById]; null `isFolder` means provider metadata omitted it. */
sealed interface ItemRemoteState {
    data class Live(val isFolder: Boolean?) : ItemRemoteState
    data class Trashed(val isFolder: Boolean?) : ItemRemoteState
    data object NotFound : ItemRemoteState
    data object Unknown : ItemRemoteState
}

/** Optional SPI for kind-hinted deletion; on 404 the provider must probe the other kind before reporting not-found. */
interface TypedDeleteProvider {
    suspend fun deleteById(remoteId: String, remotePath: String, isFolder: Boolean)
}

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
