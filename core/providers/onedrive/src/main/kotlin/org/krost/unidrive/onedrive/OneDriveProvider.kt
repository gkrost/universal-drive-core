package org.krost.unidrive.onedrive

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.krost.unidrive.*
import org.krost.unidrive.onedrive.model.DriveItem
import org.krost.unidrive.onedrive.model.FileSystemInfo
import org.krost.unidrive.onedrive.model.Subscription
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.withLocalIoRetry
import org.krost.unidrive.io.withLocalIoRetryBlocking

// A file above this size is uploaded through a session in chunks; at or below it, in one request.
private const val CHUNKED_UPLOAD_THRESHOLD = 4L * 1024 * 1024
private const val MAX_FOLDER_CHAIN = 256

// The folders [OneDriveProvider] keeps between delta pages; past this many it starts over (a bound on memory, not a limit
// on the walk: a folder it no longer holds is asked for again).
private const val MAX_KNOWN_FOLDERS = 100_000

// The class sits far over the function threshold on a detekt baseline; RequestStatusReporting (gkrost/unidrive-cli#1214)
// moved the baseline key (it names the supertypes), so the rule is suppressed like InternxtProvider's instead of re-baselined.
@Suppress("TooManyFunctions")
class OneDriveProvider(
    internal val config: OneDriveConfig = OneDriveConfig(),
    // Tests can inject a transport for both services or a Graph client with a fixed token.
    engine: io.ktor.client.engine.HttpClientEngine? = null,
    graphApi: GraphApiService? = null,
) : CloudProvider, org.krost.unidrive.EntrySkipReporting, org.krost.unidrive.RequestStatusReporting {
    override val id = "onedrive"
    override val displayName = "Microsoft OneDrive"

    // OneDrive names are case-insensitive and case-preserving: `a.txt` and `A.txt` are one item (OneDriveServerNames.sameName).
    override val caseSensitivity: CaseSensitivity get() = CaseSensitivity.INSENSITIVE_PRESERVING

    // #268: a folder holds one item per name.
    override val allowsDuplicateNames: Boolean get() = false

    private val log = LoggerFactory.getLogger(OneDriveProvider::class.java)
    private val oauthService = OAuthService(config, oauthHttpClient(engine))
    internal val tokenManager = TokenManager(config, oauthService, identityOf = { graphUserId(config, it, engine) })

    private val listing = OneDriveListing(log)
    override fun skippedEntries(): SkippedEntries = listing.skippedEntries()

    // The folders delta pages and id lookups showed, by id, kept across the pages of a walk and across walks: a drive
    // that sends no parentReference.path (Business, SharePoint) placed every page's items through one GET per parent
    // folder not in that page, again on every page (#453). A folder is kept as its item (name and parent id), never as a
    // path: a later page that renames or moves it replaces the item, and its descendants' paths follow at once, also those of a folder
    // kept with a parentReference.path (its parent's kept item wins over that path, #835). A folder tombstone removes it.
    private val knownFolders = java.util.concurrent.ConcurrentHashMap<String, DriveItem>()

    private val graphApi =
        graphApi ?: GraphApiService(config, engine = engine) { forceRefresh, rejectedToken ->
            tokenManager.getValidToken(forceRefresh, rejectedToken).accessToken
        }

    // tokenManager is the state: the default logout()'s write to the no-op setter is harmless.
    override var isAuthenticated: Boolean
        get() = tokenManager.isAuthenticated
        set(_) { /* delegated to tokenManager; setter is a no-op */ }
    override val canAuthenticate: Boolean get() = Files.exists(config.tokenPath.resolve("token.json"))

    override fun capabilities(): Set<Capability> =
        setOf(
            Capability.Delta,
            Capability.Share,
            Capability.ListShares,
            Capability.RevokeShare,
            Capability.VerifyItem,
            Capability.QuotaExact,
            Capability.FastBootstrap,
            Capability.PermanentDelete,
            Capability.RemoteTrashRestore,
            Capability.SetModifiedTime,
            Capability.RemoteVersions,
        )

    // #267: the stored token only; the browser sign-in is signIn's.
    override suspend fun authenticate() {
        tokenManager.initialize()
        if (!tokenManager.isAuthenticated) throw NotSignedInException("no OneDrive token is stored for this profile")
    }

    override suspend fun signIn(console: SignInConsole) {
        tokenManager.initialize()
        if (!tokenManager.isAuthenticated) {
            tokenManager.authenticateWithBrowser(console)
        }
    }

    suspend fun authenticateWithDeviceCode(console: SignInConsole) {
        tokenManager.initialize()
        if (!tokenManager.isAuthenticated) {
            tokenManager.authenticateWithDeviceCode(console)
        }
    }

    // archive#1240: one GET of the drive root with the stored token; never the browser sign-in of signIn().
    override suspend fun checkCredentials(): CredentialProof {
        if (!tokenManager.isAuthenticated) tokenManager.reload()
        if (!tokenManager.isAuthenticated) throw NotSignedInException("no OneDrive token is stored for this profile")
        val drive = graphApi.getDrive()
        val account = AccountName.read(config.tokenPath) ?: drive.owner?.user?.displayName?.trim()?.takeIf { it.isNotEmpty() }
        return CredentialProof(account)
    }

    // The token file a sign-in through the daemon wrote, read in place; never the browser sign-in of signIn().
    // A change channel that a sign-out stopped opens again for the new credentials.
    override suspend fun reloadCredentials() {
        tokenManager.reload()
        if (hintCallback != null) openChangeChannel()
    }

    // archive#1186: the daemon's own instance after a sign-out; the token file is already gone.
    override suspend fun forgetCredentials() {
        stopChangeChannel()
        tokenManager.forget()
    }

    override suspend fun logout() {
        stopChangeChannel()
        tokenManager.logout()
    }

    override fun attachRequestMetrics(sink: org.krost.unidrive.http.RequestMetricsSink?) = graphApi.attachRequestMetrics(sink)

    // gkrost/unidrive-cli#1214: the daemon reads this for daemon.status's `requests` object.
    override fun requestStatus(): org.krost.unidrive.http.RequestStatusSnapshot = graphApi.requestStatus()

    override fun close() {
        synchronized(channelLock) { closed = true }
        stopChangeChannel()
        oauthService.close()
        graphApi.close()
    }

    // ── remote-change hints (archive#111): Graph's socket.io endpoint, see OneDriveChangeChannel ──

    private val channelLock = Any()
    private val channelCounters = ChangeChannelCounters()

    @Volatile private var hintCallback: (() -> Unit)? = null

    private var changeChannel: OneDriveChangeChannel? = null
    private var closed = false

    /** Makes the channel; tests replace it with one over a fake socket and a fake clock. */
    internal var changeChannelFactory: (fetch: suspend () -> SocketIoEndpoint, onHint: () -> Unit, counters: ChangeChannelCounters) -> OneDriveChangeChannel =
        { fetch, onHint, counters -> OneDriveChangeChannel(fetch, onHint, counters) }

    /**
     * Opens the change channel lazily (unless the profile set `remote_notifications = false`). The second call replaces
     * the callback and keeps the channel.
     */
    override suspend fun onRemoteChangeHint(callback: () -> Unit) {
        hintCallback = callback
        openChangeChannel()
    }

    override fun remoteChangeChannelStatus(): RemoteChangeChannelStatus =
        synchronized(channelLock) { changeChannel }?.status()
            ?: RemoteChangeChannelStatus(
                state = RemoteChangeChannelStatus.State.OFF,
                lastHintAtMs = channelCounters.lastHintAtMs,
                hints = channelCounters.hints.get(),
                rotations = channelCounters.rotations.get(),
            )

    // gkrost/unidrive-cli#1082: Graph's socket.io channel is the notification the daemon stretches its poll on.
    override fun remoteChangeChannelReplacesPoll(): Boolean = true

    private fun openChangeChannel() {
        if (!config.remoteNotifications) return
        synchronized(channelLock) {
            if (closed || changeChannel != null) return
            changeChannel =
                changeChannelFactory({ graphApi.getSocketIoEndpoint() }, { hintCallback?.invoke() }, channelCounters)
                    .also { it.start() }
        }
        log.debug("OneDrive change notifications: channel opened")
    }

    private fun stopChangeChannel() {
        val stopped = synchronized(channelLock) { changeChannel.also { changeChannel = null } } ?: return
        stopped.stop()
        log.debug("OneDrive change notifications: channel closed")
    }

    // #1453: Graph's refusal to list the children of a file reaches the caller as the typed RemoteNotAFolderException.
    override suspend fun listChildren(path: String): List<CloudItem> =
        try {
            graphApi.listChildren(path)
        } catch (e: GraphApiException) {
            throw e.asNotAFolder(path) ?: e
        }.mapNotNull(listing::visibleItem).map { it.toCloudItem() }

    override suspend fun getMetadata(path: String): CloudItem = itemAt(path).toCloudItem()

    override suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long = downloadReading(remotePath, destination).bytes

    // gkrost/unidrive-cli#233: the receipt names the bytes the download read, as a listing of that item does: a file replaced since it
    // was listed is named as the version that came down, and a row never loses its name to a download that named none.
    override suspend fun downloadWithHash(
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long?,
    ): DownloadReceipt = downloadReading(remotePath, destination).receipt()

    override suspend fun downloadByIdWithHash(
        remoteId: String,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long?,
    ): DownloadReceipt =
        if (SharedItemId.isShared(remoteId)) {
            downloadSharedReading(remoteId, remotePath, destination).receipt()
        } else {
            downloadByOwnIdReading(remoteId, remotePath, destination).receipt()
        }

    private fun GraphApiService.DownloadedFile.receipt(): DownloadReceipt =
        DownloadReceipt(bytesWritten = bytes, contentId = oneDriveContentId(item.file?.hashes, item.size))

    private suspend fun downloadReading(
        remotePath: String,
        destination: Path,
    ): GraphApiService.DownloadedFile =
        // archive#247: a 404 with Graph error code `itemNotFound` that escapes the download
        // flow (the item is gone at the first path resolve, or still gone after the
        // bounded stale-URL re-resolve below) is a permanent failure, not a transient
        // one: the engine quarantines the row via PermanentDownloadFailureException —
        // the same machinery the Internxt provider feeds — instead of retrying the
        // download on every poll. Any other 404 error code and every 5xx/429 keep
        // today's retryable behaviour. The re-resolve arm below runs FIRST, so a
        // stale download URL on a live item still recovers.
        permanentIfGone(remotePath) { downloadResolved(remotePath, destination) }

    private suspend fun <T> permanentIfGone(
        remotePath: String,
        block: suspend () -> T,
    ): T =
        try {
            block()
        } catch (e: GraphApiException) {
            if (e.isItemNotFound()) {
                throw PermanentDownloadFailureException(
                    "OneDrive item at '$remotePath' is gone (404 itemNotFound): the download can never succeed until the row is re-resolved",
                    cause = e,
                )
            }
            throw e
        }

    // A shared-with-me item cannot be found by its path (it is not in the caller's drive), so it is always fetched by
    // its id. An item of the caller's own drive is fetched by its id too (gkrost/unidrive-cli#392), with the path as fallback.
    override suspend fun downloadById(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): Long {
        if (!SharedItemId.isShared(remoteId)) return downloadByOwnIdReading(remoteId, remotePath, destination).bytes
        return downloadSharedReading(remoteId, remotePath, destination).bytes
    }

    // gkrost/unidrive-cli#392: an item of the caller's own drive whose id the engine holds is fetched by that id: one metadata
    // GET (`/items/{id}`, which carries the malware and package refusals, the download URL and the hashes the receipt names)
    // and the content GET. Resolving the path first cost a second serial metadata round trip per file.
    //
    // A 404 from the id (the id drifted: the path now holds a new item) or from its content GET (a stale download URL)
    // re-resolves BY PATH once, as [downloadResolved] does; a 404 itemNotFound that survives that is permanent, as in
    // [downloadReading]. A synthetic `local:` id names nothing in the drive and goes by path from the start.
    private suspend fun downloadByOwnIdReading(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): GraphApiService.DownloadedFile {
        if (remoteId.isBlank()) return downloadReading(remotePath, destination)
        return permanentIfGone(remotePath) {
            try {
                graphApi.downloadFileResumable(remoteId, destination)
            } catch (e: GraphApiException) {
                if (e.statusCode != 404) throw e
                LogPath.info(log, "OneDrive download of '{}' by id got 404 (drifted id or stale download URL); re-resolving the item by path once", LogPath.hashed(remotePath))
                graphApi.downloadFileResumable(itemAt(remotePath).id, destination)
            }
        }
    }

    private suspend fun downloadSharedReading(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): GraphApiService.DownloadedFile =
        try {
            graphApi.downloadFileResumable(remoteId, destination)
        } catch (e: GraphApiException) {
            if (e.isItemNotFound()) {
                throw PermanentDownloadFailureException(
                    "OneDrive shared item at '$remotePath' is gone (404 itemNotFound): the download can never succeed until the row is re-resolved",
                    cause = e,
                )
            }
            throw e
        }

    private suspend fun downloadResolved(
        remotePath: String,
        destination: Path,
    ): GraphApiService.DownloadedFile {
        val item = itemAt(remotePath)
        return try {
            graphApi.downloadFileResumable(item.id, destination)
        } catch (e: GraphApiException) {
            // A 404 on the content GET means the pre-resolved download URL went
            // stale (the CDN URL expired) and/or the cached remoteId drifted off
            // the live item. Re-resolving BY PATH once fixes both: it yields a
            // fresh id AND a fresh download URL. Bounded to a single retry so a
            // genuinely-missing item still surfaces a clean not-found instead of
            // spinning. Any non-404 (403, 410, 5xx) propagates unchanged.
            if (e.statusCode != 404) throw e
            LogPath.info(
                log,
                "OneDrive download of '{}' got 404 (stale download URL or drifted remoteId); " +
                    "re-resolving the item by path and retrying once",
                LogPath.hashed(remotePath),
            )
            val fresh = itemAt(remotePath)
            graphApi.downloadFileResumable(fresh.id, destination)
        }
    }

    // archive#247: the Graph error body is embedded in the message by requireSuccess and the
    // download path ("API error: 404 Not Found - {\"error\":{\"code\":\"itemNotFound\",...}}").
    // statusCode alone cannot distinguish "gone" from any other 404.
    private fun GraphApiException.isItemNotFound(): Boolean =
        message?.contains("\"code\":\"itemNotFound\"") == true

    // A 404 that says the item is GONE. Not every 404 is: [itemAt] answers the name-confusion
    // ("resolved to a different name") as a 404 too, and an unguarded replace there would overwrite
    // the sibling the lookup resolved to — only a missing item may fall through to one (#453).
    private fun GraphApiException.isItemGone(): Boolean =
        statusCode == 404 && message?.contains("resolved to a different name") != true

    // The item at [path], and only that item. The drive resolves a path with the same name comparison it
    // applies to siblings, so a lookup of one name can answer its similar sibling: a delete or a move built on it
    // would act on the wrong file. A resolution to another name is answered as a missing item instead.
    private suspend fun itemAt(path: String): DriveItem {
        val item = graphApi.getItemByPath(path)
        val clean = "/" + path.trim('/')
        val wanted = clean.substringAfterLast('/')
        val got = item.name
        if (wanted.isEmpty() || got == null) return item
        // The parent the drive reports, when it reports one, must be the parent asked for as well.
        val actualParent = item.parentReference?.decodedPath?.removePrefix("/drive/root:")?.trimEnd('/')
        val parentMatches = actualParent == null || OneDriveServerNames.sameName(actualParent, clean.substringBeforeLast('/'))
        if (OneDriveServerNames.sameName(got, wanted) && parentMatches) return item
        throw GraphApiException(
            "API error: 404 Not Found - {\"error\":{\"code\":\"itemNotFound\",\"message\":\"'$path' resolved to a different name\"}}",
            404,
        )
    }

    // The If-Match of a replace: the engine's plan-time eTag when supplied, else an at-upload-time fetch. A failed fetch (#453: a
    // 503 after the client's retries, an I/O error, a name-confused 404) or an answer without an eTag fails the upload, as the PUT
    // would be an unconditional replace, a lost update waiting to happen. Only a GONE item (404) falls through unguarded, because
    // there is nothing left to guard; cancellation is never absorbed here.
    private suspend fun fetchGuardETag(
        ifMatchETag: String?,
        remotePath: String,
    ): String? =
        plannedGuard(ifMatchETag, remotePath)
            ?: try {
                itemAt(remotePath).guardETag ?: throw GraphApiException("OneDrive answered no eTag for '$remotePath': its replace would be unguarded")
            } catch (e: CancellationException) {
                throw e
            } catch (e: GraphApiException) {
                if (e.isItemGone()) null else throw e
            }

    // GHSA-2gr6 item 2: every read of the upload goes through the source (a file's upload is the SPI's PathUploadSource default).
    override suspend fun upload(
        source: org.krost.unidrive.UploadSource,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem {
        // gkrost/universal-drive-core#1588: an item that lives in another drive (a stored `shared:` id) is never written to: refused
        // before any request, as the engine cannot see its remote state since #1527. Whatever the engine, a mirror pass or a mount
        // write-back, offers, the local file stays as it is.
        if (existingRemoteId != null && SharedItemId.isShared(existingRemoteId)) throw SharedItemReadOnlyException()
        rejectUnsupportedName(remotePath)
        val fileSize = source.length
        val fsInfo =
            FileSystemInfo(
                createdDateTime = java.time.Instant.ofEpochMilli(source.createdMillis ?: source.modifiedMillis).toString(),
                lastModifiedDateTime = java.time.Instant.ofEpochMilli(source.modifiedMillis).toString(),
            )

        // One upload, two conflict policies. "replace" is only legitimate for an UPDATE of a
        // file we own (existingRemoteId != null) — a re-upload of a touched file must not 409.
        // A CREATE (existingRemoteId == null) uploads with "fail" so a pre-existing remote at
        // the path is never blind-overwritten (UD-366 data-loss); the create-collision is then
        // resolved by keeping BOTH below.
        suspend fun put(conflictBehavior: String, etag: String? = null, target: String = remotePath) =
            if (fileSize <= CHUNKED_UPLOAD_THRESHOLD) {
                // archive#802: the body opens the file when the engine writes it, after the request waited in the pipeline,
                // so the open — not a probe before it — is what retries a short lock (#1084: then streamed, review of #1115).
                graphApi.uploadSimpleFrom(target, source, fsInfo, conflictBehavior, etag, open = { withLocalIoRetryBlocking { source.open(0) } })
            } else {
                graphApi.uploadLargeFileFrom(source, target, onProgress, fsInfo, conflictBehavior, etag)
            }

        // The drive refused the NAME as equal to a sibling's (a similar name; see [OneDriveServerNames]). Keep-both
        // by `rename` is refused too, so the file lands under a server name that carries an ASCII discriminator
        // derived from the original name (stable across retries and runs). Created with `fail` like any create:
        // an existing item of that name is never overwritten. When that is refused as well, the entry is
        // blocked by name: the exception names the sibling and is not retried.
        suspend fun landUnderServerName(refused: GraphApiException): CloudItem {
            val serverPath = serverPathFor(remotePath)
            val landingMessage = "OneDrive refuses the name of '{}' as a similar name of an existing sibling; landing the local copy as '{}' instead (the local name is kept, the mapping is recorded by the engine)."
            log.warn(landingMessage, LogPath.of(remotePath), LogPath.of(serverPath))
            log.debug(landingMessage, remotePath, serverPath)
            return try {
                put("fail", target = serverPath).toCloudItem().asLanded(serverPath)
            } catch (e: GraphApiException) {
                throw if (e.isNameAlreadyExists()) nameRefused(remotePath, e, refused) else e
            }
        }

        // The keep-both of a true duplicate (the pre-existing item is preserved, the copy gets a server-assigned name).
        // The drive can still refuse it as a similar name, which is landed under a server name like any other.
        suspend fun keepBoth(): CloudItem =
            try {
                put("rename").toCloudItem()
            } catch (renameRefused: GraphApiException) {
                if (renameRefused.isSimilarName()) landUnderServerName(renameRefused) else throw renameRefused
            }

        // archive#291: 412 Precondition Failed means a concurrent remote edit landed after the
        // engine planned this replace. Overwriting it would be the classic lost update.
        // Keep BOTH: the concurrent remote edit stays untouched and the local copy lands
        // under a server-assigned name via "rename" (no If-Match — this is a fresh name,
        // not a guarded replace). Routes distinctly from a 409 nameAlreadyExists.
        suspend fun keepBothBesideConcurrentEdit(): CloudItem {
            val concurrentEditMessage = "#291: OneDrive replace of '{}' hit 412 Precondition Failed — a concurrent remote edit landed since the engine planned this upload. Preserving the remote change untouched and landing the local copy as a keep-both copy (conflictBehavior=rename) rather than overwriting it."
            log.warn(concurrentEditMessage, LogPath.of(remotePath))
            log.debug(concurrentEditMessage, remotePath)
            return keepBoth().copy(keptBoth = true)
        }

        if (existingRemoteId != null) {
            // MODIFIED file we own → replace-in-place, guarded by If-Match so a concurrent edit
            // surfaces as 412 instead of silently overwriting the other editor's change. archive#291
            // extends this guard to the ≤4 MiB simple-PUT path (previously only >4 MiB sessions
            // carried it, archive#113). Prefer the engine's PLAN-TIME eTag when supplied; otherwise
            // fall back to an at-upload-time fetch (closes the narrower fetch→PUT window, not the
            // engine's stale-view window — see archive#291 for the plan-time-persistence limitation).
            val guardETag = fetchGuardETag(ifMatchETag, remotePath)
            return try {
                put("replace", guardETag).toCloudItem()
            } catch (e: GraphApiException) {
                if (e.statusCode == 412) {
                    // The remote already holds exactly these bytes: the change the 412 reports is this upload's own
                    // write (a chunked replace whose final answer was lost, retried under the plan-time eTag), or an
                    // edit that ended at the same content. There is nothing to keep both of.
                    return identicalRemoteAt(remotePath, source, fileSize) ?: keepBothBesideConcurrentEdit()
                }
                if (e.isSimilarName()) {
                    // The name this update targets is a similar name of another sibling: the update cannot move
                    // to a server name without breaking the item's identity, so it is blocked by name, not retried.
                    throw nameRefused(remotePath, e, e)
                }
                if (e.isNameAlreadyExists()) {
                    val duplicateReplaceMessage = "UD-307: OneDrive rejected '{}' with nameAlreadyExists on a replace. Sync continues; rename the source file to work around."
                    log.warn(duplicateReplaceMessage, LogPath.of(remotePath))
                    log.debug(duplicateReplaceMessage, remotePath)
                }
                e.throwIfPermanentNameRefusal(remotePath)
                throw e
            }
        }

        // NEW file → never blind-overwrite an unknown remote (UD-366). Try "fail"; on a
        // collision keep BOTH — the pre-existing remote is preserved untouched and the local
        // copy lands under a server-assigned name via "rename".
        return try {
            put("fail").toCloudItem()
        } catch (e: GraphApiException) {
            e.throwIfPermanentNameRefusal(remotePath)
            if (e.isSimilarName()) {
                landUnderServerName(e)
            } else if (e.isNameAlreadyExists()) {
                graphApi.refuseFoldedName(remotePath, e) ?: identicalRemoteAt(remotePath, source, fileSize)?.let { return it }
                completeIntoEmptyItem(remotePath, fileSize) { behavior, etag -> put(behavior, etag) }?.let { return it }
                val collisionMessage = "UD-366: create-collision on '{}' — a different remote already exists at this path; preserving it untouched and landing the local copy as a keep-both copy (conflictBehavior=rename) rather than overwriting it."
                log.warn(collisionMessage, LogPath.of(remotePath))
                log.debug(collisionMessage, remotePath)
                keepBoth()
            } else if (e.statusCode == 412) { // the empty item of this upload changed before its session: ours still, or someone's now
                completeIntoEmptyItem(remotePath, fileSize) { behavior, etag -> put(behavior, etag) } ?: keepBothBesideConcurrentEdit()
            } else if (e.isInvalidRequest()) {
                throw PermanentUploadFailureException(
                    "OneDrive rejected the upload to '$remotePath' as invalidRequest: ${e.message}",
                    cause = e,
                )
            } else {
                throw e
            }
        }
    }

    // A create collided with an item of that name, or a replace was refused with 412. When it is a file of the same
    // size whose quickXorHash equals the local file's, it already holds these bytes: it is adopted as the upload's
    // result, with no copy and no write.
    // Whatever cannot be compared (a folder, no hash reported, the lookup or the local read fails) keeps both.
    private suspend fun identicalRemoteAt(
        remotePath: String,
        source: org.krost.unidrive.UploadSource,
        fileSize: Long,
    ): CloudItem? {
        val existing =
            try {
                itemAt(remotePath)
            } catch (_: GraphApiException) {
                return null
            } catch (_: java.io.IOException) {
                return null
            } catch (_: kotlinx.serialization.SerializationException) {
                return null
            }
        val remoteHash = existing.file?.hashes?.quickXorHash
        if (existing.isFolder || remoteHash == null || existing.size != fileSize) return null
        val localHash =
            try {
                withContext(Dispatchers.IO) { withLocalIoRetry { source.open(0).use { QuickXorHash.of(it) } } }
            } catch (_: java.io.IOException) {
                return null
            }
        if (localHash != remoteHash) return null
        LogPath.info(
            log,
            "Collision on '{}': the remote item at this path has the same size and quickXorHash; " +
                "adopting it instead of uploading a keep-both copy.",
            LogPath.hashed(remotePath),
        )
        return existing.toCloudItem()
    }

    // A chunked create collided with an empty file at its name. Only the item an earlier upload of this profile made (#69, #1672),
    // known to [UploadReservationStore] and still empty, is completed into, under its eTag (a change since the lookup is a 412
    // and keeps both); someone else's empty file at the name is never overwritten. Null otherwise.
    private suspend fun completeIntoEmptyItem(
        remotePath: String,
        fileSize: Long,
        put: suspend (String, String?) -> DriveItem,
    ): CloudItem? {
        if (fileSize <= CHUNKED_UPLOAD_THRESHOLD) return null
        val existing =
            try {
                itemAt(remotePath)
            } catch (_: GraphApiException) {
                return null
            } catch (_: java.io.IOException) {
                return null
            } catch (_: kotlinx.serialization.SerializationException) {
                return null
            }
        val eTag = existing.guardETag
        if (!existing.isProvenEmptyFile || eTag == null) return null
        if (graphApi.uploadReservations.run { !holds(remotePath, existing.id) && !announced(remotePath, existing) }) return null
        LogPath.info(
            log,
            "Create-collision on '{}': the item at this path is the empty item an earlier upload session of this profile reserved; " +
                "completing the upload into it instead of keeping a second copy.",
            LogPath.hashed(remotePath),
        )
        return try {
            put("replace", eTag).toCloudItem()
        } catch (e: GraphApiException) {
            if (e.statusCode != 412) throw e
            log.warn("The empty item at '{}' changed before the upload could complete into it; keeping both.", LogPath.of(remotePath))
            log.debug("The empty item at '{}' changed before the upload could complete into it; keeping both.", remotePath)
            null
        }
    }

    // #1385: the session of the given-up upload and the empty item it reserved, see GraphApiService.abandonNewUpload. A file whose
    // name the drive refused as similar uploads under its server name ([serverPathFor]), and its session is kept under that one.
    override suspend fun abandonNewUpload(remotePath: String) {
        graphApi.abandonNewUpload(remotePath)
        serverPathFor(remotePath).takeIf { it != remotePath }?.let { graphApi.abandonNewUpload(it) }
    }

    override suspend fun delete(remotePath: String, ifMatchETag: String?) {
        val guard = plannedGuard(ifMatchETag, remotePath)
        val item =
            try {
                itemAt(remotePath)
            } catch (e: GraphApiException) {
                if (e.statusCode == 404) return // Already deleted
                throw e
            }
        // archive#291: when the engine supplies a plan-time eTag, guard the delete with If-Match so a
        // concurrent edit since the plan surfaces as 412 rather than destroying an unseen version.
        // Null (the legacy default and the current engine call sites, which persist no plan-time
        // eTag) preserves the unconditional delete-by-id.
        graphApi.deleteItem(item.id, guard)
    }

    // The id decides, for the caller's own items as for shared ones: between the gather and this call the item can have
    // been renamed away and another item created at [remotePath], which a path lookup would delete instead. A 404 means
    // the item is gone (deleteItem treats it as done), and nothing may be looked up by the path then, for the same reason.
    override suspend fun deleteById(
        remoteId: String,
        remotePath: String,
    ) {
        graphApi.deleteItem(remoteId)
    }

    // archive#1178: rm --permanent. The item id resolves exactly as delete() does (a shared item by its
    // composite id, else by path); permanentDelete then bypasses the recycle bin.
    override suspend fun deletePermanently(remotePath: String): CapabilityResult<Unit> {
        rejectUnsupportedName(remotePath)
        val item =
            try {
                itemAt(remotePath)
            } catch (e: GraphApiException) {
                if (e.statusCode == 404) return CapabilityResult.Success(Unit) // Already deleted
                throw e
            }
        return CapabilityResult.Success(graphApi.permanentDeleteItem(item.id))
    }

    // The id decides (see deleteById): a delete for good must not reach the item that took the path.
    override suspend fun deletePermanentlyById(
        remoteId: String,
        remotePath: String,
    ): CapabilityResult<Unit> = CapabilityResult.Success(graphApi.permanentDeleteItem(remoteId))

    override suspend fun restoreTrash(item: TrashItem): TrashRestoreOutcome = restoreOneDriveTrashItem(graphApi, item.id)

    override suspend fun listVersions(remotePath: String, remoteId: String?) =
        CapabilityResult.Success(listOneDriveVersions(graphApi, versionsItemId(remotePath, remoteId)))

    override suspend fun restoreVersion(remotePath: String, versionId: String, remoteId: String?) =
        CapabilityResult.Success(restoreOneDriveVersion(graphApi, versionsItemId(remotePath, remoteId), versionId, remotePath))

    // A supplied id must still be the file at the path, so the reply never names a path whose file was not the one changed.
    private suspend fun versionsItemId(remotePath: String, remoteId: String?): String {
        val atPath =
            try {
                getMetadata(remotePath).id
            } catch (e: GraphApiException) {
                if (e.statusCode != 404) throw e
                null
            }
        if (atPath == null || (remoteId != null && remoteId != atPath)) {
            throw RemoteItemNotFoundException("no file with that id at the path to list or restore versions of")
        }
        return atPath
    }

    override suspend fun createFolder(path: String): CloudItem {
        rejectUnsupportedName(path)
        val cleanPath = path.removePrefix("/")
        val name = cleanPath.substringAfterLast("/")
        val parent =
            cleanPath.substringBeforeLast("/", "").let {
                if (it.isEmpty()) "/" else "/$it"
            }
        return try {
            graphApi.createFolder(name, parent).toCloudItem()
        } catch (e: GraphApiException) {
            e.throwIfPermanentNameRefusal(path)
            if (!e.isNameAlreadyExists()) throw e
            createRefusedFolder(parent, name, e)
        }
    }

    // A folder create answers 409 nameAlreadyExists / "Name already exists" for a true duplicate and for a
    // similar name alike. Only the parent's listing tells them apart: an exact-name sibling is a true duplicate
    // (the existing path: the caller sees the 409); none means the drive compares the name as equal to another
    // sibling's, and the folder lands under a server name with an ASCII discriminator, adopting one that is
    // already there (a retry after a lost response, or a lost mapping).
    private suspend fun createRefusedFolder(
        parent: String,
        name: String,
        refused: GraphApiException,
    ): CloudItem {
        val siblings = listSiblings(parent)
        if (siblings == null || OneDriveNameFolds.hasExact(name, siblings.mapNotNull { it.name })) throw refused
        val serverName = OneDriveServerNames.disambiguate(name)
        val serverPath = (if (parent == "/") "" else parent) + "/" + serverName
        val message = "OneDrive refuses the folder name '{}/{}' as a similar name of an existing sibling; creating '{}' instead (the local name is kept, the mapping is recorded by the engine)."
        LogPath.warn(log, message, LogPath.hashed(parent), LogPath.hashed(name), LogPath.hashed(serverName))
        return try {
            graphApi.createFolder(serverName, parent).toCloudItem().asLanded(serverPath)
        } catch (e: GraphApiException) {
            serverFolderOrNull(e, parent, serverName, serverPath)
                ?: throw nameRefused((if (parent == "/") "" else parent) + "/" + name, e, refused, siblings)
        }
    }

    // The folder already holding the server name, when the create of it was refused as a duplicate: ours from an
    // earlier attempt. Anything but a name conflict is not this function's to answer.
    private suspend fun serverFolderOrNull(
        refusal: GraphApiException,
        parent: String,
        serverName: String,
        serverPath: String,
    ): CloudItem? {
        if (!refusal.isNameAlreadyExists()) throw refusal
        val taken = listSiblings(parent)?.firstOrNull { it.name != null && OneDriveServerNames.sameName(it.name, serverName) }
        return taken?.takeIf { it.isFolder }?.toCloudItem()?.asLanded(serverPath)
    }

    // The children of [parent], or null when they cannot be listed: a classification that needs them then stays as it was.
    private suspend fun listSiblings(parent: String): List<DriveItem>? =
        try {
            graphApi.listChildren(parent)
        } catch (_: GraphApiException) {
            null
        } catch (_: java.io.IOException) {
            null
        }

    // The name a landed item has on the server, as a CloudItem the engine can tell from a keep-both copy.
    private fun CloudItem.asLanded(serverPath: String): CloudItem =
        copy(path = serverPath, name = serverPath.substringAfterLast('/'), nameOverridden = true)

    private fun serverPathFor(remotePath: String): String {
        val parent = remotePath.substringBeforeLast('/', "")
        return parent + "/" + OneDriveServerNames.disambiguate(remotePath.substringAfterLast('/'))
    }

    // The refusal for [path]: names the sibling the drive treats the name as equal to, when one can be found among
    // the parent's children by the ASCII part of the names (a message and a status detail, never a decision).
    private suspend fun nameRefused(
        path: String,
        cause: GraphApiException,
        first: GraphApiException,
        known: List<DriveItem>? = null,
    ): NameRefusedException {
        val parent = path.substringBeforeLast('/', "").ifEmpty { "/" }
        val name = path.substringAfterLast('/')
        val siblings = known ?: listSiblings(parent).orEmpty()
        val mine = OneDriveServerNames.skeleton(name)
        val sibling =
            siblings.mapNotNull { it.name }
                .filter { !OneDriveServerNames.sameName(it, name) && OneDriveServerNames.skeleton(it) == mine }
                .minOrNull()
        return NameRefusedException(
            "OneDrive treats the name of '$path' as identical to ${sibling?.let { "'$it'" } ?: "another item"} in the same folder " +
                "and refuses it (409 nameAlreadyExists): ${first.message}",
            reason = NameRefusedException.SIMILAR_NAME,
            sibling = sibling,
            cause = cause,
            requestId = cause.requestId,
        )
    }

    override suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem {
        rejectUnsupportedName(toPath)
        val item = itemAt(fromPath)
        return graphApi.refusingNames(toPath) { graphApi.moveItem(item.id, toPath, fromPath, ifMatchETag = item.eTag).toCloudItem() }
    }

    override suspend fun moveById(
        remoteId: String,
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem {
        rejectUnsupportedName(toPath)
        // The id decides (see deleteById). The item is read once for its eTag and for where it is now: if it was moved
        // since the gather, [fromPath] is no longer its place, and whether the write changes its folder is judged from
        // the real one. A 404 here fails the move, as the path based move fails for an item it cannot find.
        val current = graphApi.getItemById(remoteId)
        if (SharedItemId.isShared(remoteId)) {
            return graphApi.refusingNames(toPath, SharedItemId.parse(remoteId), current.parentReference?.id) {
                graphApi.moveItem(remoteId, toPath, fromPath, ifMatchETag = current.eTag).toCloudItem().copy(id = remoteId, path = toPath)
            }
        }
        return graphApi.refusingNames(toPath) { graphApi.moveItem(remoteId, toPath, current.pathInDrive() ?: fromPath, ifMatchETag = current.eTag).toCloudItem() }
    }

    private fun rejectUnsupportedName(path: String) {
        OneDriveNameRules.issue(path)?.let { rule ->
            throw PermanentUploadFailureException("OneDrive cannot use '$path': $rule")
        }
    }

    // 410 Gone on any delta call = cursor aged out / drive re-keyed.  Convert to a
    // typed DeltaCursorExpiredException so callers can self-heal with a full
    // re-enumeration.  Any other status propagates unchanged.
    private suspend fun getDeltaConverting410(
        cursor: String?,
        readOnly: Boolean = false,
    ) =
        try {
            graphApi.getDelta(cursor, readOnly = readOnly)
        } catch (e: GraphApiException) {
            if (e.statusCode == 410) {
                throw DeltaCursorExpiredException(e.message ?: "Delta cursor expired (410 Gone)", e, e.requestId)
            }
            throw e
        }

    override suspend fun delta(
        cursor: String?,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        scanContext: org.krost.unidrive.ScanContext?,
    ): DeltaPage {
        // OneDrive's Graph delta endpoint pages via opaque @odata.nextLink
        // tokens that already encode a resumable cursor; the engine-side
        // staging slice is therefore redundant here; only ScanContext.readOnly is
        // honoured (a preview must not stamp delta_last_seen). See CloudProvider.kt
        // for the contract.
        // A walk from the start sends every folder again: nothing a skipped stretch of the change feed renamed survives.
        if (cursor == null) knownFolders.clear()
        val result = getDeltaConverting410(cursor, readOnly = scanContext?.readOnly == true)
        val visibleItems = visibleDeltaItems(result.items)
        logDeletionStateSummary(visibleItems)
        val items = placed(visibleItems)

        return DeltaPage(
            items = items,
            cursor = result.deltaLink ?: result.nextLink ?: "",
            hasMore = result.nextLink != null,
            // #1247: shared-with-me rows are retired, never listed again; the sweep keeps every stored one.
            heldIdPrefixes = setOf(SharedItemId.PREFIX),
        ).withSkipped(result)
    }

    // The items Graph sent but the page could not decode (see GraphApiService.getDelta): one with an id is held like an
    // unreachable item (the absence sweep keeps its tracked row, the status counts it); one without makes the page incomplete.
    private fun DeltaPage.withSkipped(result: DeltaResult): DeltaPage =
        copy(
            complete = complete && result.skippedWithoutId == 0,
            unreachableIds = unreachableIds + result.skippedIds,
        )

    private fun logDeletionStateSummary(items: List<DriveItem>) {
        // Graph's two deletion signals on a delta page mean different things; surface the
        // distinction at DEBUG so an operator triaging "deleted X items today" can tell
        // hard deletes (recycle bin) from access-revocations (still extant elsewhere).
        var hardDelete = 0 // @microsoft.graph.removed state=deleted, or deleted facet present
        var softRemove = 0 // @microsoft.graph.removed state=removed (permission lost / out of view)
        var unspecified = 0 // either facet present but no state field (pre-2017 schema fallback)
        for (item in items) {
            val removedState = item.removed?.state
            val deletedPresent = item.deleted != null
            when {
                removedState == "removed" -> softRemove++
                removedState == "deleted" || deletedPresent -> hardDelete++
                item.removed != null -> unspecified++
            }
        }
        if (hardDelete + softRemove + unspecified > 0) {
            log.debug(
                "Delta page deletion mix: hardDelete={} softRemove={} unspecified={} (totalItems={})",
                hardDelete,
                softRemove,
                unspecified,
                items.size,
            )
        }
    }

    override suspend fun deltaFromLatest(scanContext: org.krost.unidrive.ScanContext?): CapabilityResult<DeltaPage> {
        // A preview's bootstrap must not stamp delta_last_seen — same readOnly contract as delta().
        // From the latest token on, the changes before it are never seen: a folder kept from earlier may be renamed there.
        knownFolders.clear()
        val result = graphApi.getDelta(fromLatest = true, readOnly = scanContext?.readOnly == true)
        val items = placed(visibleDeltaItems(result.items))
        return CapabilityResult.Success(
            DeltaPage(
                items = items,
                cursor = result.deltaLink ?: result.nextLink ?: "",
                hasMore = result.nextLink != null,
                heldIdPrefixes = setOf(SharedItemId.PREFIX),
            ).withSkipped(result),
        )
    }

    override suspend fun quota(): QuotaInfo = graphApi.getQuota()
    override fun maxFileSizeBytes(): Long = ONEDRIVE_MAX_FILE_SIZE_BYTES // gkrost/unidrive-cli#508

    // The drive owner id (GET /me/drive; /me is 403 for the app's file-only scopes) with the token the provider runs with: one call, for a profile signed in before ids were kept (AccountOwner).
    override suspend fun currentAccountId(): String? = graphApi.getDrive().accountId()

    override suspend fun verifyItemExists(remoteId: String): CapabilityResult<Boolean> =
        try {
            graphApi.getItemById(remoteId)
            CapabilityResult.Success(true)
        } catch (e: GraphApiException) {
            if (e.statusCode == 404) {
                CapabilityResult.Success(false)
            } else {
                throw e
            }
        }

    // gkrost/unidrive-cli#632: a move keeps the item's id, so a 200 on GET /items/{id} says the item is live in the
    // drive (under whatever parent another client moved it to). A 404 cannot tell the recycle bin from a delete for
    // good without a bin walk, and an answer that proves nothing must not decide: NotFound, which the caller reads as
    // "not listed" rather than "in the trash".
    override suspend fun itemStateById(remoteId: String): ItemRemoteState =
        try {
            ItemRemoteState.Live(graphApi.getItemById(remoteId).isFolder)
        } catch (e: GraphApiException) {
            if (e.statusCode != 404) throw e
            ItemRemoteState.NotFound
        }

    // archive#287: a deletion tombstone is never the root item. Graph's documented minimal
    // tombstone shape carries just id + removal marker — parentReference, when present
    // at all, has no path — so the null-path heuristic would swallow it and the remote
    // delete would never propagate. Check the deletion facets first; the engine
    // resolves a pathless tombstone via its remote id.
    private fun DriveItem.isRootItem(): Boolean {
        if (isTombstone()) return false
        if (root != null) return true
        val parentPath = parentReference?.decodedPath
        // A live item with a parent id but no path is not the root: Graph may leave the path off (see [placed]).
        return parentPath == null && parentReference?.id == null || parentPath == "/drive/root"
    }

    private fun DriveItem.isTombstone(): Boolean = removed != null || deleted != null

    // Where the drive has the item now, from its own parentReference.path; null when the answer carries none.
    private fun DriveItem.pathInDrive(): String? {
        val parentPath = parentReference?.decodedPath?.removePrefix("/drive/root:") ?: return null
        val leaf = name ?: return null
        return if (parentPath.isEmpty() || parentPath == "/") "/$leaf" else "$parentPath/$leaf"
    }

    private fun visibleDeltaItems(items: List<DriveItem>): List<DriveItem> =
        items.mapNotNull { if (it.isRootItem()) it else listing.visibleItem(it) }

    private suspend fun placed(items: List<DriveItem>): List<CloudItem> {
        // The delta items as [CloudItem]s, each with the path the engine keys it by. Graph documents that a delta item
        // may come without `parentReference.path`, and OneDrive Business and SharePoint drives leave it off every item:
        // such a live item is placed below its parent folder, found among the page's items or by id, and one whose
        // folder is gone is left out (a deletion below it comes as its own tombstone). A tombstone without a path gets
        // the unknown-path marker "/" the engine resolves by remote id; it never gets `/<name>`, which would name a file
        // at the root. A failing lookup fails the page: guessing a path would delete or overwrite the wrong item.
        if (knownFolders.size > MAX_KNOWN_FOLDERS) knownFolders.clear()
        for (item in items) {
            when {
                item.isTombstone() -> knownFolders.remove(item.id)
                item.isFolder || item.root != null -> knownFolders[item.id] = item
            }
        }
        val folders = knownFolders
        val resolved = HashMap<String, String?>()
        val placedItems = ArrayList<CloudItem>(items.size)
        for (item in items) {
            if (item.isRootItem()) continue
            val parentId = item.parentReference?.id
            if (item.parentReference?.decodedPath != null || item.isTombstone() || parentId == null) {
                placedItems += item.toCloudItem()
                continue
            }
            val parentPath = folderPath(parentId, folders, resolved, 0)
            if (parentPath == null) {
                log.warn("Delta item '{}' ({}) is below a folder that is gone; it is left out", item.name?.let { LogPath.of(it) } ?: "(unnamed)", item.id)
                log.debug("Delta item '{}' ({}) is below a folder that is gone; it is left out", item.name ?: "(unnamed)", item.id)
                continue
            }
            placedItems += item.toCloudItem(parentPath)
        }
        return placedItems
    }

    // The path of the folder [id], or null when it is gone (404). [resolved] remembers every answer for the page; a folder
    // asked for by id joins [folders] for later pages.
    private suspend fun folderPath(
        id: String,
        folders: MutableMap<String, DriveItem>,
        resolved: MutableMap<String, String?>,
        depth: Int,
    ): String? {
        if (resolved.containsKey(id)) return resolved[id]
        if (depth > MAX_FOLDER_CHAIN) throw ProviderException("The OneDrive folder chain above '$id' is longer than $MAX_FOLDER_CHAIN levels or loops")
        val folder =
            folders[id] ?: try {
                graphApi.getItemById(id).also { if (it.isFolder || it.root != null) folders[id] = it }
            } catch (e: GraphApiException) {
                if (e.statusCode == 404) {
                    folders.remove(id)
                    resolved[id] = null
                    return null
                }
                throw e
            }
        val path = pathOfFolder(folder, folders, resolved, depth)
        resolved[id] = path
        return path
    }

    private suspend fun pathOfFolder(
        folder: DriveItem,
        folders: MutableMap<String, DriveItem>,
        resolved: MutableMap<String, String?>,
        depth: Int,
    ): String? {
        if (folder.root != null) return "/"
        val reference = folder.parentReference
        val parentPath =
            when {
                reference?.id != null && (reference.id in folders || reference.decodedPath == null) -> folderPath(reference.id, folders, resolved, depth + 1) ?: return null
                reference?.decodedPath != null -> reference.decodedPath!!.removePrefix("/drive/root:").ifEmpty { "/" }
                else -> return "/" // no parent at all: the root, as isRootItem reads it
            }
        val leaf = folder.name ?: throw ProviderException("The OneDrive folder '${folder.id}' has no name")
        return if (parentPath == "/") "/$leaf" else "$parentPath/$leaf"
    }

    // #968: the time set after an upload, one PATCH of fileSystemInfo (OneDriveSetTimes.kt); the caller's path and id stand.
    override suspend fun setModifiedTime(
        remoteId: String,
        remotePath: String,
        modified: Instant,
        ifMatch: String?,
    ): CapabilityResult<CloudItem> = CapabilityResult.Success(graphApi.patchModifiedTime(remoteId, modified, ifMatch).toCloudItem().copy(id = remoteId, path = remotePath))

    // [resolvedParentPath]: the parent folder's path, for an item that came without parentReference.path (see [placed]).
    private fun DriveItem.toCloudItem(resolvedParentPath: String? = null): CloudItem {
        val parentPath =
            resolvedParentPath
                ?: parentReference
                    ?.decodedPath
                    ?.removePrefix("/drive/root:")
                    ?.ifEmpty { "/" }
        val fullPath =
            when {
                // A tombstone that does not say where it was: not "/<name>", which the engine would take for the file of
                // that name at the root. The engine resolves a "/" tombstone by its remote id.
                parentPath == null && isTombstone() -> "/"
                parentPath == null || parentPath == "/" -> "/${name ?: ""}"
                else -> "$parentPath/${name ?: ""}"
            }

        // Graph's top-level lastModifiedDateTime/createdDateTime are server-stamped on
        // commit; fileSystemInfo carries the client-supplied local mtime/ctime that
        // round-trips through the API. Prefer it when present so a fresh download
        // gives the local file the same mtime it had at upload time.
        // A fileSystemInfo time that is missing, unparsable or at an epoch (a client that never set it) says nothing:
        // the server-stamped time stands in for it.
        val modified = usableTime(fileSystemInfo?.lastModifiedDateTime, lastModifiedDateTime)
        val created = usableTime(fileSystemInfo?.createdDateTime, createdDateTime)

        return CloudItem(
            id = id,
            name = name ?: "",
            path = fullPath,
            size = size,
            isFolder = folder != null,
            modified = modified,
            created = created,
            // archive#112 / PR archive#193: remoteHash is the quickXorHash, consistent with hashAlgorithm()=QuickXor.
            // Never the sha256Hash: the engine compares this value with the QuickXor of the local file, so a SHA-256
            // there would read every download as corrupt and every file as changed. A file without a quickXorHash
            // (a folder, a draft item, a SharePoint/business tenant that omits it) has no hash, and the engine
            // judges it by version, size and time (archive#112's isTouchOnly guard needs remoteHash != null). The
            // SHA-256 is still named, with its algorithm, in contentId. A stored SHA-256 remoteHash from an earlier
            // version is replaced by null on the next enumeration: a single re-compare, not data loss.
            hash = file?.hashes?.quickXorHash,
            // gkrost/unidrive-cli#233: the bytes' own name, which a rename leaves alone (the eTag and the modified time below
            // both move with it); see oneDriveContentId.
            contentId = oneDriveContentId(file?.hashes, size),
            mimeType = file?.mimeType,
            deleted = isHardDeleted(),
            // archive#183: a `@microsoft.graph.removed` facet with state="removed" means the
            // item's access was revoked (shared link revoked / moved out of scope). The
            // path resolver (SyncEngine.resolveItemPath) uses this flag to retire the
            // DB row via TRASHED without touching the local file.
            accessRevoked = removed?.state == "removed",
            // The Graph eTag: the only token Graph's If-Match accepts (the content hash above never matches it).
            version = guardETag,
        )
    }

    // Graph's delta page carries two distinct removal signals, and only one of them
    // means the local copy should go. A `@microsoft.graph.removed` facet with
    // `state == "removed"` is a SOFT removal — the item still exists, the user merely
    // lost access (a shared-with-me link was revoked, or the item moved out of scope).
    // Reaping the local copy on that signal destroys still-valid data. A hard delete is
    // either `removed.state == "deleted"` or the standalone `deleted` facet. A removed
    // facet with no state at all is the pre-2017 schema fallback; we cannot prove it is
    // soft, so we keep the historical reading and treat it as a hard delete.
    private fun DriveItem.isHardDeleted(): Boolean {
        val removedFacet = removed
        if (removedFacet != null) {
            return removedFacet.state != "removed"
        }
        return deleted != null
    }

    override suspend fun share(
        path: String,
        expiryHours: Int,
        password: String?,
    ): CapabilityResult<String> {
        val url =
            graphApi.createSharingLink(path, expiryHours = expiryHours, password = password)
                ?: return CapabilityResult.Unsupported(Capability.Share, "OneDrive could not create a sharing link for $path")
        return CapabilityResult.Success(url)
    }

    override suspend fun listShares(path: String): CapabilityResult<List<ShareInfo>> =
        CapabilityResult.Success(graphApi.listPermissions(path))

    override suspend fun revokeShare(
        path: String,
        shareId: String,
    ): CapabilityResult<Unit> =
        if (graphApi.deletePermission(path, shareId)) {
            CapabilityResult.Success(Unit)
        } else {
            CapabilityResult.Unsupported(Capability.RevokeShare, "OneDrive failed to revoke share $shareId at $path")
        }

    suspend fun createSubscription(
        notificationUrl: String,
        expirationDateTime: String,
        profileName: String? = null,
    ): Subscription? =
        graphApi.createSubscription(notificationUrl, expirationDateTime).also {
            if (it == null) warnIfWebhookScopeMissing(config, tokenManager.token?.scope, profileName, log)
        }

    suspend fun renewSubscription(
        subscriptionId: String,
        expirationDateTime: String,
    ): Boolean = graphApi.renewSubscription(subscriptionId, expirationDateTime)

    suspend fun deleteSubscription(subscriptionId: String): Boolean = graphApi.deleteSubscription(subscriptionId)

    override fun hashAlgorithm(): HashAlgorithm = HashAlgorithm.QuickXor

    // CloudItem.version carries the Graph eTag, and If-Match takes nothing else: the quickXor hash in CloudItem.hash
    // never matches it.
    override val reportsItemVersions: Boolean get() = true

    // #268: Graph checks If-Match as part of the content PUT, the upload session and the DELETE.
    override val conditionalWrite: ConditionalWrite get() = ConditionalWrite(upload = WriteGuard.ATOMIC, delete = WriteGuard.ATOMIC)

    // #47 item 2, #9: a broken download keeps its bytes and the retry sends Range: bytes=N- to the downloadUrl (OneDriveResume).
    override val resumesDownloads: Boolean get() = true

    // gkrost/unidrive-cli#233: every file a listing converts names its bytes by its content hash (CloudItem.contentId, oneDriveContentId),
    // so the once-per-profile backfill fills the rows from before the column.
    override val reportsContentIds: Boolean get() = true
}

/**
 * The first of [candidates] that is a usable time: parsable, and after the epoch. Graph's `fileSystemInfo` holds
 * 1970-01-01 or 0001-01-01 for a client that never set the time; those, and text that is no date, are skipped.
 */
private fun usableTime(vararg candidates: String?): Instant? =
    candidates.firstNotNullOfOrNull { text ->
        text?.let { runCatching { Instant.parse(it) }.getOrNull() }?.takeIf { it.isAfter(Instant.EPOCH) }
    }
