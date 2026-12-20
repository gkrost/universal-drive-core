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
 * Dropbox through its HTTP API v2 (no SDK).
 *
 * - **Changes:** `files/list_folder` (recursive, deletions included) and `list_folder/continue` are the delta; a
 *   `reset` answer is [DeltaCursorExpiredException]. `get_latest_cursor` is the fast bootstrap. The long-poll on the
 *   last cursor is the wake-up hint.
 * - **Conditional writes:** the engine's write token is the content hash it last saw. A guarded upload or delete reads
 *   the file's metadata, refuses when the hash moved on ([RemoteConflictException]), and otherwise writes against that
 *   metadata's `rev` (`update` mode, `parent_rev`), so a change landing in between is refused by Dropbox itself. A create
 *   uses `add` mode: a file of another content at the path is a conflict too.
 * - **Ids:** every item's `id:` addresses it directly, so the id-addressed download, move and delete never resolve by
 *   name.
 * - **Team spaces:** when the account's root namespace is not its home namespace, every call carries the root as its
 *   path root, so team folders are visible next to the member folder.
 */
// The class sits far over the function threshold on a detekt baseline; RequestStatusReporting (gkrost/unidrive-cli#1214)
// moved the baseline key (it names the supertypes), so the rule is suppressed like InternxtProvider's instead of re-baselined.
@Suppress("TooManyFunctions")
class DropboxProvider(
    internal val config: DropboxConfig,
    engine: HttpClientEngine? = null,
    uploadWatchdog: UploadWatchdogLimits = UploadWatchdogLimits.DEFAULT,
) : CloudProvider, org.krost.unidrive.RequestStatusReporting {
    override val id = "dropbox"
    override val displayName = "Dropbox"

    // Dropbox paths are case-insensitive and case-preserving: `path_lower` is the key (DropboxItems).
    override val caseSensitivity: CaseSensitivity get() = CaseSensitivity.INSENSITIVE_PRESERVING

    // #268: a folder holds one item per name.
    override val allowsDuplicateNames: Boolean get() = false

    private val log = org.slf4j.LoggerFactory.getLogger(DropboxProvider::class.java)

    // internal so tests can call the API service of a provider they built; nothing else outside this class uses it.
    internal val api: DropboxApi = DropboxApi(config, { force, rejected -> auth.accessToken(force, rejected) }, engine, uploadWatchdog = uploadWatchdog)

    // archive#867: upload sessions in flight, so an interrupted big upload resumes at the committed offset.
    private val sessionStore = DropboxSessionStore(config.tokenPath)
    private val auth: DropboxAuth = DropboxAuth(config, api.httpClient)
    private val items = DropboxItems()

    /** Entries the delta walk map holds right now: only an incremental walk in progress fills it (tests). */
    internal val walkEntries: Int get() = items.walkSize

    private val pathRootLock = Mutex()

    @Volatile
    private var pathRootKnown = false

    // The cursor of the last finished delta walk: what the long-poll waits on.
    @Volatile
    private var lastCursor: String? = null

    // The engine's heartbeat climbs (itemsSoFar): the walk's running total across the delta calls that chain its
    // pages, and whether the last page said hasMore (a no after it means the next call begins a new walk).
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

    // #268: the token pins the item's rev, and the server refuses an upload (update + strict_conflict) or a delete
    // (parent_rev) whose rev is no longer current.
    override val conditionalWrite: ConditionalWrite get() = ConditionalWrite(upload = WriteGuard.ATOMIC, delete = WriteGuard.ATOMIC)

    override fun attachRequestMetrics(sink: org.krost.unidrive.http.RequestMetricsSink?) = api.attachRequestMetrics(sink)

    // gkrost/unidrive-cli#1214: the daemon reads this for daemon.status's `requests` object.
    override fun requestStatus(): org.krost.unidrive.http.RequestStatusSnapshot = api.requestStatus()

    // archive#1240: one users/get_space_usage with the stored grant; never the browser sign-in of signIn().
    override suspend fun checkCredentials(): CredentialProof {
        if (!auth.isAuthenticated) auth.load()
        if (!auth.isAuthenticated) throw NotSignedInException("no Dropbox grant is stored for this profile")
        api.rpc("users/get_space_usage")
        return CredentialProof(AccountName.read(config.tokenPath))
    }

    // #267: the stored grant only; the browser sign-in is signIn's.
    override suspend fun authenticate() {
        auth.load()
        if (!auth.isAuthenticated) throw NotSignedInException("no Dropbox grant is stored for this profile")
    }

    override suspend fun signIn(console: org.krost.unidrive.SignInConsole) {
        auth.load()
        if (!auth.isAuthenticated) auth.signInWithBrowser(console)
    }

    // The grant a sign-in through the daemon stored, read in place; never the browser sign-in of signIn().
    // A daemon reload has nobody to answer a sign-in: with nothing stored the instance stays unauthenticated and
    // every later request fails as such.
    override suspend fun reloadCredentials() {
        auth.load()
    }

    // archive#1052: auth/token/revoke disables the access token the call carries and the refresh token behind it. The
    // provider of a sign-out is built fresh, so the stored grant is read first; without one the call has no token.
    override suspend fun revokeToken(): TokenRevocation {
        auth.load()
        api.rpc("auth/token/revoke")
        return TokenRevocation.REVOKED
    }

    // archive#1186: the daemon's own instance after a sign-out; the token file is already gone.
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

    // The account's root namespace, read once before the first call that names a path.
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
                // #1453: Dropbox answers a file with HTTP 409 `path/not_folder` and a missing path with `path/not_found`;
                // both become the typed signals the engine's RemoteErrors reads, never the raw 409.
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
            // A cursor already asked for would page for ever (#82 F): the listing fails as an incomplete one, which
            // the engine retries, and a page cap keeps even fresh cursors from going on for ever.
            // Counts continuations only: page one is fetched unguarded, so up to MAX_PAGES + 1 requests (Graph counts every fetch).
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
            // Dropbox answers a missing path with HTTP 409 `path/not_found`, which no caller reads as absence. The typed
            // not-found message and a 404 are what the engine's one rule (RemoteErrors.isNotFound) recognises.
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
            // One request: the download's own path/not_found answers "gone", and its Content-Length sizes the body's time cap.
            api.download(target, destination).second
        } catch (e: DropboxApiException) {
            if (e.isA("path/not_found")) {
                throw PermanentDownloadFailureException("Dropbox has no file at '$remotePath' any more", e, e.requestId)
            }
            throw e
        }
    }

    // GHSA-2gr6 item 2: every read of the upload goes through the source (a file's upload is the SPI's PathUploadSource default).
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
        // gkrost/unidrive-cli#57: a create (nothing to replace, no token) adds: a file that appeared at the path after the plan
        // is a conflict for the caller to resolve, never overwritten. A replace without a token overwrites.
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
                // Dropbox keeps whole seconds; the engine's own record of the time comes back from this answer.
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

    // The rev to write against when the caller saw the content [expectedHash]; a different content (or none) is a
    // conflict. A token that is not a content hash is taken as a rev as it is.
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
        // A source without a resume key (X-tra's ciphertext, GHSA-2gr6) never resumes: no record is read or written.
        val resumable = source.resumeKey != null
        // archive#867: the session survives the process. A same-shaped local file resumes at the committed
        // offset; a changed file (or an older session, or none) starts a new one.
        val stored = if (resumable) sessionStore.get(remotePath, size, mtime) else null
        var sessionId = stored?.sessionId
        var offset = stored?.committedOffset ?: 0L
        var offsetCorrected = false
        // Each chunk is streamed from its byte range of the file, never copied. The session's first chunk rides on the
        // start and the last one on the finish, so a session costs no request without a body (gkrost/unidrive-cli#841).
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

    // The finish carries the bytes from [offset] to the end of the file (none when the session already holds them all).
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

    /**
     * One append of [length] bytes of [source] at [offset]; the returned offset is Dropbox's correction to resume at
     * (`incorrect_offset` answered with the offset the session actually holds — trusted once per
     * session, a second mismatch means the session is not ours any more). A session Dropbox no longer
     * has ([isDeadSession]) is dropped; any other failure keeps it — the next attempt resumes where
     * this one stopped — and is the exception thrown.
     */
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

    // The session is gone on Dropbox's side (expired, closed, or not this account's): resuming into it can only fail again,
    // so the next attempt starts a new one. The append answers `not_found` or `closed`, the finish `lookup_failed/...`.
    private fun isDeadSession(e: DropboxApiException): Boolean = e.isA("not_found") || e.isA("closed") || e.isA("lookup_failed/")

    /** The `correct_offset` Dropbox reports inside an `incorrect_offset` answer, or null. */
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

    // archive#1178: rm --permanent. `files/permanently_delete` is plan-gated on Dropbox's side (a Basic account
    // answers an error): that is a runtime failure the CLI reports as a failed delete, not a missing
    // capability here. Already-gone is tolerated, as remove() does.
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

    // [currentRev] for a delete: null when the file is gone already, which is what a delete wants.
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
            // A folder that is there already is the folder asked for (a retry after a lost answer).
            if (e.isA("path/conflict/folder")) return getMetadata(path)
            throw e
        }
    }

    override suspend fun move(
        fromPath: String,
        toPath: String,
    ): CloudItem = relocate(apiPath(fromPath), apiPath(toPath))

    override suspend fun moveById(
        remoteId: String,
        fromPath: String,
        toPath: String,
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
                        // The parking path embeds the parent folder's path and the rollback's message names it again;
                        // the clear text and the Throwable stay on the DEBUG twin, the kind goes to the WARN.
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
            // move_v2 answers 409 with a typed reason: the source is gone, or the target name is taken.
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
        // A cursor handed out in the middle of a full listing (one that began without a cursor) carries FULL_LISTING_PREFIX:
        // the flag lives in the cursor string, so a page fetched twice or resumed after a restart is still classified a
        // listing. Its pages list what exists; a deleted entry there is history from before the walk, never a deletion to act on.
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

    // Deletions are always asked for: the cursor keeps the arguments it was made with, and a cursor without them
    // would never report a deletion. Files that cannot be downloaded (Paper docs, cloud-only Google files) are left out.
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
     * Long-polls the cursor of the last finished delta walk and calls [callback] when something under it changed. After a
     * hint the cursor stays the same until the engine walks the delta, so the next poll waits for a new cursor first
     * (or [HINT_REPEAT_MS], in case the engine did not walk).
     */
    override suspend fun onRemoteChangeHint(callback: () -> Unit) {
        hintCallback = callback
        synchronized(this) {
            if (hintJob != null) return
            // gkrost/unidrive-cli#225: the long-poll runs in the provider's own scope; MDCContext() takes the caller's MDC (a
            // daemon's profile and build) along, so its lines and the RequestId lines of its polls name the daemon.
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
                // A reset cursor: the next delta walk sees it too and starts over; wait for its new cursor.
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
     * gkrost/unidrive-cli#508: the largest file Dropbox takes, 2 TB = 2,199,019,061,248 bytes, as the help center states it
     * for every upload and recommends the API for large files ("What is the Dropbox file size limit?",
     * https://help.dropbox.com/sync/upload-limitations, updated 2026-06-17). Older API pages and staff posts give 350 GB
     * or 375 GB per upload session; the help center's current figure is the one taken here.
     */
    override fun maxFileSizeBytes(): Long = 2_199_019_061_248L

    override suspend fun quota(): QuotaInfo {
        val usage = api.rpc("users/get_space_usage")
        val used = usage["used"]?.jsonPrimitive?.longOrNull ?: 0
        val total = usage["allocation"]?.jsonObject?.get("allocated")?.jsonPrimitive?.longOrNull ?: 0
        return QuotaInfo(total = total, used = used, remaining = (total - used).coerceAtLeast(0))
    }

    // The account id of the token the provider runs with (a refresh answer carries none): one call, for a profile
    // signed in before ids were kept (AccountOwner).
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

    // gkrost/unidrive-cli#1207: `share --list` without a path asks for every link of the account; Dropbox's
    // listing answers exactly that when the request omits the path.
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
