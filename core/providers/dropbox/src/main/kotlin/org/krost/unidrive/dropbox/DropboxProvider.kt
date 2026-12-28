package org.krost.unidrive.dropbox

import io.ktor.client.engine.HttpClientEngine
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.slf4j.MDCContext
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CaseSensitivity
import org.krost.unidrive.CloudItem
import org.krost.unidrive.AccountName
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.ConditionalWrite
import org.krost.unidrive.WriteGuard
import org.krost.unidrive.CredentialProof
import org.krost.unidrive.NotSignedInException
import org.krost.unidrive.DeltaCursorExpiredException
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.HashAlgorithm
import org.krost.unidrive.PermanentDownloadFailureException
import org.krost.unidrive.PermanentUploadFailureException
import org.krost.unidrive.PageGuard
import org.krost.unidrive.ProviderException
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.RemoteItemNotFoundException
import org.krost.unidrive.RemoteNotAFolderException
import org.krost.unidrive.ScanContext
import org.krost.unidrive.ShareInfo
import org.krost.unidrive.TokenRevocation
import org.krost.unidrive.dropbox.DropboxApi.Companion.obj
import org.krost.unidrive.dropbox.DropboxItems.Companion.apiPath
import org.krost.unidrive.http.UploadWatchdogLimits
import org.krost.unidrive.http.progressTrackingSourceRangeBody
import org.krost.unidrive.http.progressTrackingSourceBody
import org.krost.unidrive.io.LogPath
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.temporal.ChronoUnit

/**
 * Dropbox through its HTTP API v2 (no SDK). The delta is `list_folder` (recursive, deletions included) and its
 * `continue`; a `reset` answer is [DeltaCursorExpiredException]. The write token is the content hash the engine last
 * saw: a guarded upload or delete reads the file's metadata, refuses when the hash moved on ([RemoteConflictException]),
 * and otherwise writes against its `rev`, so a change landing in between is refused by Dropbox itself.
 */
@Suppress("TooManyFunctions")
class DropboxProvider(
    internal val config: DropboxConfig,
    engine: HttpClientEngine? = null,
    uploadWatchdog: UploadWatchdogLimits = UploadWatchdogLimits.DEFAULT,
) : CloudProvider, org.krost.unidrive.RequestStatusReporting {
    override val id = "dropbox"
    override val displayName = "Dropbox"

    override val caseSensitivity: CaseSensitivity get() = CaseSensitivity.INSENSITIVE_PRESERVING

    override val allowsDuplicateNames: Boolean get() = false

    private val log = org.slf4j.LoggerFactory.getLogger(DropboxProvider::class.java)

    internal val api: DropboxApi = DropboxApi(config, { force, rejected -> auth.accessToken(force, rejected) }, engine, uploadWatchdog = uploadWatchdog)

    private val sessionStore = DropboxSessionStore(config.tokenPath)
    private val auth: DropboxAuth = DropboxAuth(config, api.httpClient)
    private val items = DropboxItems()

    internal val walkEntries: Int get() = items.walkSize

    private val pathRootLock = Mutex()

    @Volatile
    private var pathRootKnown = false

    @Volatile
    private var lastCursor: String? = null

    // The walk's running item total across its delta pages, and whether the last page said hasMore (if not, the next call begins a new walk).
    private var pageProgress = 0
    private var walkHasMore = false

    private val hintScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var hintJob: Job? = null

    @Volatile
    private var hintCallback: () -> Unit = {}

    override var isAuthenticated: Boolean
        get() = auth.isAuthenticated
        set(_) { /* the token is the state; logout() clears it */ }

    override val canAuthenticate: Boolean get() = Files.exists(config.tokenPath.resolve(DropboxAuth.TOKEN_FILE))

    override fun capabilities(): Set<Capability> =
        setOf(
            Capability.Delta,
            Capability.FastBootstrap,
            Capability.Share,
            Capability.ListShares,
            Capability.RevokeShare,
            Capability.QuotaExact,
            Capability.VerifyItem,
            Capability.PermanentDelete,
        )

    override fun hashAlgorithm(): HashAlgorithm = HashAlgorithm.DropboxContentHash

    // The token pins the item's rev; the server refuses an upload (update + strict_conflict) or a delete (parent_rev) whose rev moved on.
    override val conditionalWrite: ConditionalWrite get() = ConditionalWrite(upload = WriteGuard.ATOMIC, delete = WriteGuard.ATOMIC)

    override fun attachRequestMetrics(sink: org.krost.unidrive.http.RequestMetricsSink?) = api.attachRequestMetrics(sink)

    override fun requestStatus(): org.krost.unidrive.http.RequestStatusSnapshot = api.requestStatus()

    override suspend fun checkCredentials(): CredentialProof {
        if (!auth.isAuthenticated) auth.load()
        if (!auth.isAuthenticated) throw NotSignedInException("no Dropbox grant is stored for this profile")
        api.rpc("users/get_space_usage")
        return CredentialProof(AccountName.read(config.tokenPath))
    }

    override suspend fun authenticate() {
        auth.load()
        if (!auth.isAuthenticated) throw NotSignedInException("no Dropbox grant is stored for this profile")
    }

    override suspend fun signIn(console: org.krost.unidrive.SignInConsole) {
        auth.load()
        if (!auth.isAuthenticated) auth.signInWithBrowser(console)
    }

    // Never the browser sign-in: a reload has nobody to answer it.
    override suspend fun reloadCredentials() {
        auth.load()
    }

    // auth/token/revoke disables the access token the call carries and the refresh token behind it. The sign-out's
    // provider is built fresh, so the stored grant is read first.
    override suspend fun revokeToken(): TokenRevocation {
        auth.load()
        api.rpc("auth/token/revoke")
        return TokenRevocation.REVOKED
    }

    override suspend fun forgetCredentials() {
        auth.forget()
        pathRootKnown = false
        api.pathRoot = null
    }

    override suspend fun logout() {
        auth.forget(removeStored = true)
        pathRootKnown = false
        api.pathRoot = null
    }

    override fun close() {
        hintScope.cancel()
        api.close()
    }

    private suspend fun ready() {
        if (pathRootKnown) return
        pathRootLock.withLock {
            if (pathRootKnown) return
            val account = api.rpc("users/get_current_account")
            val rootInfo = account["root_info"]?.jsonObject
            val root = rootInfo?.get("root_namespace_id")?.jsonPrimitive?.contentOrNull
            val home = rootInfo?.get("home_namespace_id")?.jsonPrimitive?.contentOrNull
            api.pathRoot =
                if (root != null && root != home) {
                    log.info("Dropbox account is in a team space; paths start at the team root")
                    DropboxApi.headerSafeJson(obj(".tag" to "root", "root" to root))
                } else {
                    null
                }
            pathRootKnown = true
        }
    }

    override suspend fun listChildren(path: String): List<CloudItem> {
        ready()
        val out = mutableListOf<CloudItem>()
        val pages =
            PageGuard(
                "Dropbox repeated a listing cursor for '$path' it was already asked for; the listing stopped incomplete",
                "Dropbox was still listing '$path' after $MAX_PAGES pages; the listing stopped incomplete",
                MAX_PAGES,
            )
        var page =
            try {
                api.rpc("files/list_folder", listArgs(apiPath(path), recursive = false, includeDeleted = false))
            } catch (e: DropboxApiException) {
                // Dropbox answers a file with HTTP 409 `path/not_folder`, a missing path with `path/not_found`.
                throw when {
                    e.isA("path/not_folder") -> RemoteNotAFolderException("Not a folder on Dropbox: $path", e, e.requestId, e.status)
                    e.isA("path/not_found") -> RemoteItemNotFoundException("Item not found: $path", e, e.requestId)
                    else -> e
                }
            }
        while (true) {
            page["entries"]?.jsonArray?.forEach { out += items.toCloudItem(it.jsonObject) }
            if (page["has_more"]?.jsonPrimitive?.booleanOrNull != true) return out
            val next = page.cursor()
            // A repeated cursor would page for ever: the listing fails as incomplete (the engine retries), and a page
            // cap bounds fresh cursors too. Counts continuations only, so up to MAX_PAGES + 1 requests.
            pages.follow(next)
            page = api.rpc("files/list_folder/continue", obj("cursor" to next))
        }
    }

    override suspend fun getMetadata(path: String): CloudItem {
        val target = apiPath(path)
        if (target.isEmpty()) return ROOT
        ready()
        return try {
            items.toCloudItem(metadata(target))
        } catch (e: DropboxApiException) {
            // A missing path is HTTP 409 `path/not_found`, which no caller reads as absence.
            if (e.isA("path/not_found")) throw RemoteItemNotFoundException("Item not found: $path", e, e.requestId)
            throw e
        }
    }

    private suspend fun metadata(target: String): JsonObject = api.rpc("files/get_metadata", obj("path" to target, "include_deleted" to false))

    override suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long = fetch(apiPath(remotePath), remotePath, destination)

    override suspend fun downloadById(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): Long = fetch(if (remoteId.startsWith("id:")) remoteId else apiPath(remotePath), remotePath, destination)

    private suspend fun fetch(
        target: String,
        remotePath: String,
        destination: Path,
    ): Long {
        ready()
        return try {
            api.download(target, destination).second
        } catch (e: DropboxApiException) {
            if (e.isA("path/not_found")) {
                throw PermanentDownloadFailureException("Dropbox has no file at '$remotePath' any more", e, e.requestId)
            }
            throw e
        }
    }

    override suspend fun upload(
        source: org.krost.unidrive.UploadSource,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem {
        val target = apiPath(remotePath)
        val name = target.substringAfterLast('/')
        if (DropboxItems.isIgnoredName(name)) {
            throw PermanentUploadFailureException("Dropbox does not sync files named '$name'")
        }
        ready()
        val size = source.length
        // A create (nothing to replace, no token) adds: a file that appeared at the path after the plan is a conflict
        // for the caller to resolve, never overwritten. A replace without a token overwrites.
        val create = existingRemoteId == null && ifMatchETag == null
        val mode =
            when {
                ifMatchETag != null -> obj(".tag" to "update", "update" to currentRev(target, ifMatchETag))
                create -> obj(".tag" to "add")
                else -> obj(".tag" to "overwrite")
            }
        val commit =
            obj(
                "path" to target,
                "mode" to mode,
                "autorename" to false,
                // Dropbox keeps whole seconds.
                "client_modified" to java.time.Instant.ofEpochMilli(source.modifiedMillis).truncatedTo(ChronoUnit.SECONDS).toString(),
                "strict_conflict" to (ifMatchETag != null),
            )
        val meta =
            try {
                if (size <= config.simpleUploadMaxBytes) {
                    api.contentWatched("files/upload", commit, size) { progressTrackingSourceBody(source, it) }
                } else {
                    uploadInSession(remotePath, source, size, commit, onProgress)
                }
            } catch (e: DropboxApiException) {
                throw uploadFailure(e, remotePath, guarded = ifMatchETag != null || create)
            }
        onProgress?.invoke(size, size)
        return items.toCloudItem(meta)
    }

    // A token that is not a content hash is taken as a rev.
    private suspend fun currentRev(
        target: String,
        expectedHash: String,
    ): String {
        if (!CONTENT_HASH.matches(expectedHash)) return expectedHash
        val meta =
            try {
                metadata(target)
            } catch (e: DropboxApiException) {
                throw if (e.isA("path/not_found")) RemoteConflictException("'$target' was removed on Dropbox since it was last synced", e) else e
            }
        val sameContent = !items.isFolder(meta) && items.contentHash(meta)?.equals(expectedHash, ignoreCase = true) == true
        return items.rev(meta)?.takeIf { sameContent }
            ?: throw RemoteConflictException("'$target' changed on Dropbox since it was last synced")
    }

    private suspend fun uploadInSession(
        remotePath: String,
        source: org.krost.unidrive.UploadSource,
        size: Long,
        commit: JsonObject,
        onProgress: ((Long, Long) -> Unit)?,
    ): JsonObject {
        val mtime = source.modifiedMillis
        // A source without a resume key (X-tra's ciphertext) never resumes: no record is read or written.
        val resumable = source.resumeKey != null
        val stored = if (resumable) sessionStore.get(remotePath, size, mtime) else null
        var sessionId = stored?.sessionId
        var offset = stored?.committedOffset ?: 0L
        var offsetCorrected = false
        // The first chunk rides on the start and the last on the finish, so no request goes without a body.
        while (offset < size) {
            val length = minOf(config.uploadChunkBytes.toLong(), size - offset)
            if (sessionId != null && offset + length == size) break
            withContext(Dispatchers.IO) { source.ensureUnchanged() }
            if (sessionId == null) {
                sessionId = startSession(source, length)
                if (resumable) sessionStore.put(remotePath, sessionId, length, size, mtime)
                offset = length
                onProgress?.invoke(offset, size)
                continue
            }
            val corrected = appendChunkOrCorrect(remotePath, sessionId, source, offset, length, offsetCorrected)
            if (corrected != null) {
                offset = corrected
                offsetCorrected = true
                continue
            }
            offset += length
            if (resumable) sessionStore.put(remotePath, sessionId, offset, size, mtime)
            onProgress?.invoke(offset, size)
        }
        val meta = finishSession(remotePath, sessionId!!, source, offset, size - offset, commit)
        sessionStore.delete(remotePath)
        return meta
    }

    private suspend fun startSession(
        source: org.krost.unidrive.UploadSource,
        length: Long,
    ): String =
        api.contentWatched("files/upload_session/start", obj("close" to false), length) {
            progressTrackingSourceRangeBody(source, 0L, length, it)
        }["session_id"]?.jsonPrimitive?.contentOrNull ?: throw ProviderException("Dropbox started an upload session without an id")

    private suspend fun finishSession(
        remotePath: String,
        sessionId: String,
        source: org.krost.unidrive.UploadSource,
        offset: Long,
        length: Long,
        commit: JsonObject,
    ): JsonObject =
        try {
            api.contentWatched(
                "files/upload_session/finish",
                obj("cursor" to obj("session_id" to sessionId, "offset" to offset), "commit" to commit),
                length,
            ) { progressTrackingSourceRangeBody(source, offset, length, it) }
        } catch (e: DropboxApiException) {
            if (isDeadSession(e)) sessionStore.delete(remotePath)
            throw e
        }

    // Returns Dropbox's correction when it answers `incorrect_offset`: trusted once per session, a second mismatch
    // means the session is not ours. A dead session is dropped; any other failure keeps it for the next attempt.
    private suspend fun appendChunkOrCorrect(
        remotePath: String,
        sessionId: String,
        source: org.krost.unidrive.UploadSource,
        offset: Long,
        length: Long,
        offsetCorrected: Boolean,
    ): Long? {
        try {
            api.contentWatched(
                "files/upload_session/append_v2",
                obj("cursor" to obj("session_id" to sessionId, "offset" to offset), "close" to false),
                length,
            ) { progressTrackingSourceRangeBody(source, offset, length, it) }
            return null
        } catch (e: DropboxApiException) {
            val correct = correctOffsetOf(e)
            if (correct != null && offsetCorrected) {
                sessionStore.delete(remotePath)
                throw ProviderException(
                    "Dropbox upload session offset mismatch at $offset (server says $correct); the upload restarts",
                    e,
                    e.requestId,
                )
            }
            if (correct == null) {
                if (isDeadSession(e)) sessionStore.delete(remotePath)
                throw e
            }
            return correct
        }
    }

    // Gone on Dropbox's side (expired, closed, not this account's): the append answers `not_found` or `closed`, the finish `lookup_failed/...`.
    private fun isDeadSession(e: DropboxApiException): Boolean = e.isA("not_found") || e.isA("closed") || e.isA("lookup_failed/")

    private fun correctOffsetOf(e: DropboxApiException): Long? =
        runCatching {
            val reason = e.error?.get("reason")?.jsonObject
            (reason?.get("correct_offset") ?: e.error?.get("correct_offset"))
                ?.jsonPrimitive
                ?.content
                ?.toLongOrNull()
        }.getOrNull()

    private fun uploadFailure(
        e: DropboxApiException,
        remotePath: String,
        guarded: Boolean,
    ): Exception {
        val summary = e.summary.substringAfter("path/", e.summary)
        return when {
            guarded && (summary.startsWith("conflict") || e.summary.contains("/conflict")) ->
                RemoteConflictException("'$remotePath' changed on Dropbox since it was last synced", e, e.requestId)
            summary.startsWith("disallowed_name") || summary.startsWith("malformed_path") ->
                PermanentUploadFailureException("Dropbox refuses the name of '$remotePath' (${e.summary})", e, e.requestId)
            else -> e
        }
    }

    override suspend fun delete(
        remotePath: String,
        ifMatchETag: String?,
    ) = remove(apiPath(remotePath), ifMatchETag)

    override suspend fun deleteById(
        remoteId: String,
        remotePath: String,
    ) = remove(if (remoteId.startsWith("id:")) remoteId else apiPath(remotePath), null)

    // `files/permanently_delete` is plan-gated on Dropbox's side (a Basic account answers an error): a runtime failure
    // reported as a failed delete, not a missing capability. Already-gone is tolerated, as in remove().
    override suspend fun deletePermanently(remotePath: String) = CapabilityResult.Success(purge(apiPath(remotePath)))

    override suspend fun deletePermanentlyById(
        remoteId: String,
        remotePath: String,
    ) = CapabilityResult.Success(purge(if (remoteId.startsWith("id:")) remoteId else apiPath(remotePath)))

    private suspend fun purge(target: String) {
        if (target.isEmpty()) throw ProviderException("Refusing to delete the Dropbox root")
        ready()
        try {
            api.rpc("files/permanently_delete", obj("path" to target))
        } catch (e: DropboxApiException) {
            if (e.isA("path_lookup/not_found")) return
            throw e
        }
    }

    private suspend fun remove(
        target: String,
        ifMatchETag: String?,
    ) {
        if (target.isEmpty()) throw ProviderException("Refusing to delete the Dropbox root")
        ready()
        val parentRev = if (ifMatchETag != null) revUnlessGone(target, ifMatchETag) ?: return else null
        try {
            api.rpc("files/delete_v2", obj("path" to target, "parent_rev" to parentRev))
        } catch (e: DropboxApiException) {
            if (e.isA("path_lookup/not_found")) return
            throw if (parentRev != null && e.summary.contains("conflict")) {
                RemoteConflictException("'$target' changed on Dropbox since it was last synced", e, e.requestId)
            } else {
                e
            }
        }
    }

    private suspend fun revUnlessGone(
        target: String,
        expectedHash: String,
    ): String? =
        try {
            currentRev(target, expectedHash)
        } catch (e: RemoteConflictException) {
            if ((e.cause as? DropboxApiException)?.isA("path/not_found") == true) null else throw e
        }

    override suspend fun createFolder(path: String): CloudItem {
        val target = apiPath(path)
        if (target.isEmpty()) return ROOT
        ready()
        return try {
            items.toCloudItem(api.rpc("files/create_folder_v2", obj("path" to target, "autorename" to false))["metadata"]!!.jsonObject)
        } catch (e: DropboxApiException) {
            // A retry after a lost answer finds the folder there.
            if (e.isA("path/conflict/folder")) return getMetadata(path)
            throw e
        }
    }

    override suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem = relocate(apiPath(fromPath), apiPath(toPath))

    override suspend fun moveById(
        remoteId: String,
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem = relocate(if (remoteId.startsWith("id:")) remoteId else apiPath(fromPath), apiPath(toPath), apiPath(fromPath))

    // Dropbox compares names without case, so a rename that changes only the case goes through a temporary name.
    @Suppress("TooGenericExceptionCaught") // whatever fails the second move, the item is put back and the failure is rethrown unchanged
    private suspend fun relocate(
        from: String,
        to: String,
        fromPath: String = from,
    ): CloudItem {
        ready()
        if (fromPath != to && fromPath.equals(to, ignoreCase = true)) {
            val parked = "${to.substringBeforeLast('/')}/${org.krost.unidrive.FrozenNames.CASE_PARK_PREFIX}${java.util.UUID.randomUUID().toString().take(8)}"
            moveOnce(from, parked)
            try {
                return moveOnce(parked, to)
            } catch (e: Throwable) {
                // The item must not stay under the hidden name: the next delta would read it as a delete plus a new file.
                withContext(NonCancellable) {
                    try {
                        moveOnce(parked, fromPath)
                    } catch (rollback: Exception) {
                        // The message names the parent folder's path: the clear text goes to DEBUG, only the kind to WARN.
                        log.warn("Dropbox case rename failed and the item could not be put back; it is left at '{}' ({})", LogPath.of(parked), rollback.javaClass.simpleName)
                        log.debug("Dropbox case rename failed and the item could not be put back; it is left at '{}'", parked, rollback)
                    }
                }
                throw e
            }
        }
        return moveOnce(from, to)
    }

    private suspend fun moveOnce(
        from: String,
        to: String,
    ): CloudItem =
        try {
            items.toCloudItem(
                api.rpc("files/move_v2", obj("from_path" to from, "to_path" to to, "autorename" to false))["metadata"]!!.jsonObject,
            )
        } catch (e: DropboxApiException) {
            throw when {
                e.isA("from_lookup/not_found") -> RemoteItemNotFoundException("Item not found: $from", e, e.requestId)
                e.isA("to/conflict") -> RemoteConflictException("'$to' already exists on Dropbox", e, e.requestId)
                else -> e
            }
        }

    override suspend fun delta(
        cursor: String?,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        scanContext: ScanContext?,
    ): DeltaPage {
        ready()
        if (cursor == null || !walkHasMore) {
            pageProgress = 0
            items.beginWalk()
        }
        // A cursor handed out mid-way through a full listing (one begun without a cursor) carries FULL_LISTING_PREFIX, so
        // a page fetched twice or resumed after a restart is still a listing. A deleted entry there is history from
        // before the walk, never a deletion to act on.
        val fullListing = cursor == null || cursor.startsWith(FULL_LISTING_PREFIX)
        val dropboxCursor = cursor?.removePrefix(FULL_LISTING_PREFIX)
        val page =
            try {
                if (cursor == null) {
                    api.rpc("files/list_folder", listArgs("", recursive = true))
                } else {
                    api.rpc("files/list_folder/continue", obj("cursor" to dropboxCursor))
                }
            } catch (e: DropboxApiException) {
                if (e.isA("reset")) {
                    throw DeltaCursorExpiredException("Dropbox reset the change cursor; a full listing is needed", e, e.requestId)
                }
                throw e
            }
        val entries = page["entries"]?.jsonArray?.map { items.toCloudItem(it.jsonObject, inWalk = !fullListing) }.orEmpty()
        val visible = if (fullListing) entries.filterNot { it.deleted } else entries
        val next = page.cursor()
        val hasMore = page["has_more"]?.jsonPrimitive?.booleanOrNull == true
        if (!hasMore) {
            lastCursor = next
            items.endWalk()
        }
        pageProgress += visible.size
        walkHasMore = hasMore
        onPageProgress?.invoke(pageProgress)
        return DeltaPage(visible, if (hasMore && fullListing) FULL_LISTING_PREFIX + next else next, hasMore)
    }

    override suspend fun deltaFromLatest(scanContext: ScanContext?): CapabilityResult<DeltaPage> {
        ready()
        val cursor = api.rpc("files/list_folder/get_latest_cursor", listArgs("", recursive = true)).cursor()
        lastCursor = cursor
        return CapabilityResult.Success(DeltaPage(emptyList(), cursor, hasMore = false))
    }

    // Deletions are always asked for: the cursor keeps the arguments it was made with and would never report one
    // otherwise. Files that cannot be downloaded (Paper docs, cloud-only Google files) are left out.
    private fun listArgs(
        path: String,
        recursive: Boolean,
        includeDeleted: Boolean = true,
    ) = obj(
        "path" to path,
        "recursive" to recursive,
        "include_deleted" to includeDeleted,
        "include_non_downloadable_files" to false,
        "limit" to LIST_LIMIT,
    )

    private fun JsonObject.cursor(): String =
        this["cursor"]?.jsonPrimitive?.contentOrNull ?: throw ProviderException("Dropbox answered a listing without a cursor")

    /**
     * Long-polls the last finished walk's cursor and calls [callback] when something under it changed. The cursor stays
     * the same until the engine walks the delta, so the next poll waits for a new cursor first (or [HINT_REPEAT_MS]).
     */
    override suspend fun onRemoteChangeHint(callback: () -> Unit) {
        hintCallback = callback
        synchronized(this) {
            if (hintJob != null) return
            // MDCContext() carries the caller's MDC so the poll's log lines name the daemon.
            hintJob = hintScope.launch(MDCContext()) { longPollLoop() }
        }
    }

    @Suppress("TooGenericExceptionCaught") // the hint loop outlives any one failed poll; cancellation still ends it
    private suspend fun CoroutineScope.longPollLoop() {
        var failures = 0
        while (isActive) {
            val cursor = lastCursor
            if (cursor == null || !auth.isAuthenticated) {
                delay(IDLE_POLL_MS)
                continue
            }
            try {
                val answer = api.longpoll(cursor, LONGPOLL_TIMEOUT_S)
                failures = 0
                if (answer["changes"]?.jsonPrimitive?.booleanOrNull == true) {
                    hintCallback()
                    awaitNewCursor(cursor)
                }
                answer["backoff"]?.jsonPrimitive?.intOrNull?.let { delay(it * 1000L) }
            } catch (e: CancellationException) {
                throw e
            } catch (e: DropboxApiException) {
                if (e.isA("reset")) awaitNewCursor(cursor) else delay(failureWaitMs(++failures))
            } catch (e: Exception) {
                log.debug("Dropbox long-poll failed ({}); retrying", e.javaClass.simpleName)
                delay(failureWaitMs(++failures))
            }
        }
    }

    private suspend fun awaitNewCursor(seen: String) {
        val until = System.currentTimeMillis() + HINT_REPEAT_MS
        while (lastCursor == seen && System.currentTimeMillis() < until) delay(IDLE_POLL_MS)
    }

    private fun failureWaitMs(failures: Int): Long = (IDLE_POLL_MS shl failures.coerceAtMost(6)).coerceAtMost(MAX_FAILURE_WAIT_MS)

    /**
     * 2 TB, the help center's figure for every upload (https://help.dropbox.com/sync/upload-limitations); older API pages
     * and staff posts say 350 or 375 GB per upload session.
     */
    override fun maxFileSizeBytes(): Long = 2_199_019_061_248L

    override suspend fun quota(): QuotaInfo {
        val usage = api.rpc("users/get_space_usage")
        val used = usage["used"]?.jsonPrimitive?.longOrNull ?: 0
        val total = usage["allocation"]?.jsonObject?.get("allocated")?.jsonPrimitive?.longOrNull ?: 0
        return QuotaInfo(total = total, used = used, remaining = (total - used).coerceAtLeast(0))
    }

    // The account id of the token the provider runs with (a refresh answer carries none), for a profile signed in before ids were kept.
    override suspend fun currentAccountId(): String? = api.rpc("users/get_current_account")["account_id"]?.jsonPrimitive?.contentOrNull

    override suspend fun verifyItemExists(remoteId: String): CapabilityResult<Boolean> {
        ready()
        return try {
            metadata(remoteId)
            CapabilityResult.Success(true)
        } catch (e: DropboxApiException) {
            if (e.isA("path/not_found")) CapabilityResult.Success(false) else throw e
        }
    }

    override suspend fun share(
        path: String,
        expiryHours: Int,
        password: String?,
    ): CapabilityResult<String> {
        ready()
        val target = apiPath(path)
        val settings =
            obj(
                "expires" to if (expiryHours > 0) Instant.now().plus(expiryHours.toLong(), ChronoUnit.HOURS).truncatedTo(ChronoUnit.SECONDS).toString() else null,
                "link_password" to password,
                "requested_visibility" to if (password != null) "password" else null,
            )
        return try {
            val link = api.rpc("sharing/create_shared_link_with_settings", obj("path" to target, "settings" to settings))
            CapabilityResult.Success(link["url"]!!.jsonPrimitive.content)
        } catch (e: DropboxApiException) {
            val existing = e.error?.get("shared_link_already_exists")?.jsonObject?.get("metadata")?.jsonObject?.get("url")
            when {
                e.isA("shared_link_already_exists") && existing != null && settings.isEmpty() ->
                    CapabilityResult.Success(existing.jsonPrimitive.content)
                e.isA("shared_link_already_exists") ->
                    throw ProviderException("'$path' already has a Dropbox link; revoke it first to make one with an expiry or a password", e, e.requestId)
                e.isA("settings_error/not_authorized") ->
                    throw ProviderException("This Dropbox plan cannot give links an expiry or a password; share with --expiry 0 and no password", e, e.requestId)
                else -> throw e
            }
        }
    }

    override suspend fun listShares(path: String): CapabilityResult<List<ShareInfo>> =
        CapabilityResult.Success(sharedLinksOf(obj("path" to apiPath(path), "direct_only" to true)))

    // Dropbox lists every link of the account when the request omits the path.
    override suspend fun listAllShares(): CapabilityResult<List<ShareInfo>> =
        CapabilityResult.Success(sharedLinksOf(obj("direct_only" to true)))

    private suspend fun sharedLinksOf(request: JsonObject): List<ShareInfo> {
        ready()
        val answer = api.rpc("sharing/list_shared_links", request)
        return answer["links"]?.jsonArray.orEmpty().map { it.jsonObject }.map { link ->
            val permissions = link["link_permissions"]?.jsonObject
            val visibility =
                permissions?.get("resolved_visibility")?.jsonObject?.get(".tag")?.jsonPrimitive?.contentOrNull ?: "public"
            ShareInfo(
                id = link["url"]!!.jsonPrimitive.content,
                url = link["url"]!!.jsonPrimitive.content,
                type = "view",
                scope = visibility,
                hasPassword = visibility == "password",
                expiration = link["expires"]?.jsonPrimitive?.contentOrNull,
            )
        }
    }

    override suspend fun revokeShare(
        path: String,
        shareId: String,
    ): CapabilityResult<Unit> {
        ready()
        api.rpc("sharing/revoke_shared_link", obj("url" to shareId))
        return CapabilityResult.Success(Unit)
    }

    companion object {
        private const val LIST_LIMIT = 2000
        private const val FULL_LISTING_PREFIX = "full:"

        // A 10,000-page listing is twenty million entries (2,000 a page): far above any folder this holds a cursor into.
        private const val MAX_PAGES = 10_000
        private const val LONGPOLL_TIMEOUT_S = 480
        private const val IDLE_POLL_MS = 5_000L
        private const val HINT_REPEAT_MS = 60_000L
        private const val MAX_FAILURE_WAIT_MS = 300_000L
        private val CONTENT_HASH = Regex("^[0-9a-fA-F]{64}$")
        private val ROOT = CloudItem("", "", "/", 0, isFolder = true, modified = null, created = null, hash = null, mimeType = null)
    }
}
