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

// The folders [OneDriveProvider] keeps between delta pages: a bound on memory, not on the walk (a dropped folder is asked for again).
private const val MAX_KNOWN_FOLDERS = 100_000

@Suppress("TooManyFunctions")
class OneDriveProvider(
    internal val config: OneDriveConfig = OneDriveConfig(),
    // Tests can inject a transport for both services or a Graph client with a fixed token.
    engine: io.ktor.client.engine.HttpClientEngine? = null,
    graphApi: GraphApiService? = null,
) : CloudProvider, org.krost.unidrive.EntrySkipReporting, org.krost.unidrive.RequestStatusReporting {
    override val id = "onedrive"
    override val displayName = "Microsoft OneDrive"

    // `a.txt` and `A.txt` are one item (OneDriveServerNames.sameName).
    override val caseSensitivity: CaseSensitivity get() = CaseSensitivity.INSENSITIVE_PRESERVING

    override val allowsDuplicateNames: Boolean get() = false

    private val log = LoggerFactory.getLogger(OneDriveProvider::class.java)
    private val oauthService = OAuthService(config, oauthHttpClient(engine))
    internal val tokenManager = TokenManager(config, oauthService, identityOf = { graphUserId(config, it, engine) })

    private val listing = OneDriveListing(log)
    override fun skippedEntries(): SkippedEntries = listing.skippedEntries()

    // Folders seen on delta pages and id lookups, by id, across pages and walks: a drive that sends no parentReference.path
    // (Business, SharePoint) would otherwise cost one GET per parent folder on every page. Kept as items (name and parent id),
    // never as paths, so a rename or move carries the descendants' paths with it; a kept parent wins over a parentReference.path.
    private val knownFolders = java.util.concurrent.ConcurrentHashMap<String, DriveItem>()

    // Path -> folder item id for folders whose id the provider already observed (delta, listings, creates, lookups).
    // Used to address calls into a folder by `/items/{id}/...` so folders OneDrive refuses by path stay usable (#1852).
    private val knownFolderIds = java.util.concurrent.ConcurrentHashMap<String, String>()

    private fun normalizeFolderKey(path: String): String = "/" + path.trim('/')

    private fun knownFolderId(path: String): String? {
        val key = normalizeFolderKey(path)
        if (key == "/") return null
        return knownFolderIds[key]
    }

    private fun rememberFolderId(path: String, item: DriveItem) {
        if (!item.isFolder || item.id.isBlank() || SharedItemId.isShared(item.id)) return
        val key = normalizeFolderKey(path)
        if (key == "/") return
        if (knownFolderIds.size > MAX_KNOWN_FOLDERS) knownFolderIds.clear()
        val stalePaths = knownFolderIds.entries.filter { it.value == item.id && it.key != key }.map { it.key }
        for (stale in stalePaths) {
            forgetFolderPath(stale)
        }
        knownFolderIds[key] = item.id
    }

    private fun forgetFolderPath(path: String) {
        val key = normalizeFolderKey(path)
        if (key == "/") {
            knownFolderIds.clear()
            return
        }
        knownFolderIds.remove(key)
        val prefix = "$key/"
        knownFolderIds.keys.removeIf { it.startsWith(prefix) }
    }

    private fun forgetFolderId(id: String) {
        if (id.isBlank()) return
        val paths = knownFolderIds.entries.filter { it.value == id }.map { it.key }
        for (path in paths) {
            forgetFolderPath(path)
        }
    }

    private suspend fun listChildrenItems(path: String): List<DriveItem> {
        val folderId = knownFolderId(path)
        val items =
            if (folderId != null) {
                try {
                    graphApi.listChildrenById(folderId)
                } catch (e: GraphApiException) {
                    if (e.statusCode != 404 || e.isPathIncompatibleWithSimilarName()) throw e
                    forgetFolderPath(path)
                    graphApi.listChildren(path)
                }
            } else {
                graphApi.listChildren(path)
            }
        val parentKey = normalizeFolderKey(path)
        for (item in items) {
            val childName = item.name ?: continue
            if (item.isFolder) {
                val childPath = if (parentKey == "/") "/$childName" else "$parentKey/$childName"
                rememberFolderId(childPath, item)
            }
        }
        return items
    }

    private val graphApi =
        graphApi ?: GraphApiService(config, engine = engine) { forceRefresh, rejectedToken ->
            tokenManager.getValidToken(forceRefresh, rejectedToken).accessToken
        }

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

    // The stored token only; the browser sign-in is signIn's.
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

    // One GET of the drive with the stored token; never a browser sign-in.
    override suspend fun checkCredentials(): CredentialProof {
        if (!tokenManager.isAuthenticated) tokenManager.reload()
        if (!tokenManager.isAuthenticated) throw NotSignedInException("no OneDrive token is stored for this profile")
        val drive = graphApi.getDrive()
        val account = AccountName.read(config.tokenPath) ?: drive.owner?.user?.displayName?.trim()?.takeIf { it.isNotEmpty() }
        return CredentialProof(account)
    }

    // Re-reads the token file a daemon sign-in wrote. A change channel that a sign-out stopped opens again.
    override suspend fun reloadCredentials() {
        tokenManager.reload()
        if (hintCallback != null) openChangeChannel()
    }

    // After a sign-out; the token file is already gone.
    override suspend fun forgetCredentials() {
        stopChangeChannel()
        tokenManager.forget()
    }

    override suspend fun logout() {
        stopChangeChannel()
        tokenManager.logout()
    }

    override fun attachRequestMetrics(sink: org.krost.unidrive.http.RequestMetricsSink?) = graphApi.attachRequestMetrics(sink)

    override fun requestStatus(): org.krost.unidrive.http.RequestStatusSnapshot = graphApi.requestStatus()

    override fun close() {
        synchronized(channelLock) { closed = true }
        stopChangeChannel()
        oauthService.close()
        graphApi.close()
    }

    // ── remote-change hints: see OneDriveChangeChannel ──

    private val channelLock = Any()
    private val channelCounters = ChangeChannelCounters()

    @Volatile private var hintCallback: (() -> Unit)? = null

    private var changeChannel: OneDriveChangeChannel? = null
    private var closed = false

    // Tests replace it with a channel over a fake socket and clock.
    internal var changeChannelFactory: (fetch: suspend () -> SocketIoEndpoint, onHint: () -> Unit, counters: ChangeChannelCounters) -> OneDriveChangeChannel =
        { fetch, onHint, counters -> OneDriveChangeChannel(fetch, onHint, counters) }

    /** Opens the change channel unless the profile set `remote_notifications = false`. A second call only replaces the callback. */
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

    // The socket.io channel is the notification the daemon stretches its poll on.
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

    override suspend fun listChildren(path: String): List<CloudItem> =
        try {
            listChildrenItems(path)
        } catch (e: GraphApiException) {
            throw e.asNotAFolder(path) ?: e
        }.mapNotNull(listing::visibleItem).map { it.toCloudItem() }

    override suspend fun getMetadata(path: String): CloudItem = itemAt(path).toCloudItem()

    override suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long = downloadReading(remotePath, destination).bytes

    // The receipt names the bytes that came down, as a listing of them would, so a file replaced since its listing is named right.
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
        // A 404 `itemNotFound` that survives the by-path re-resolve is permanent: the engine quarantines the row instead of
        // retrying on every poll. Other 404s, 5xx and 429 stay retryable.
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

    // A shared item is not in the caller's drive, so only its id reaches it. Own items are fetched by id too, path as fallback.
    override suspend fun downloadById(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): Long {
        if (!SharedItemId.isShared(remoteId)) return downloadByOwnIdReading(remoteId, remotePath, destination).bytes
        return downloadSharedReading(remoteId, remotePath, destination).bytes
    }

    // By id: one metadata GET (refusals, download URL, hashes) and the content GET, no path resolve first. A 404 (the path holds
    // a new item, or a stale download URL) re-resolves BY PATH once. A synthetic `local:` id names nothing and goes by path.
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
            // The download URL went stale and/or the id drifted: re-resolving BY PATH yields a fresh id and URL. Only once, so a
            // missing item still ends as not found.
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

    // statusCode alone cannot tell "gone" from another 404: the Graph error body is in the message.
    private fun GraphApiException.isItemNotFound(): Boolean =
        message?.contains("\"code\":\"itemNotFound\"") == true

    // Only a missing item may fall through to an unguarded replace: [itemAt] answers "resolved to a different name" as a 404
    // too, and that would overwrite the similar sibling.
    private fun GraphApiException.isItemGone(): Boolean =
        statusCode == 404 && message?.contains("resolved to a different name") != true

    // The drive resolves a path with its sibling name comparison, so a lookup can answer a similar sibling and a delete or move
    // would hit the wrong file: a resolution to another name is a missing item.
    private suspend fun itemAt(path: String): DriveItem {
        val clean = "/" + path.trim('/')
        val parent = clean.substringBeforeLast('/', "").ifEmpty { "/" }
        val wanted = clean.substringAfterLast('/')
        val parentId = if (wanted.isNotEmpty()) knownFolderId(parent) else null
        val item =
            if (parentId != null) {
                graphApi.getItemByParentAndName(parentId, wanted)
            } else {
                graphApi.getItemByPath(path)
            }
        val got = item.name
        if (wanted.isEmpty() || got == null) return item
        // The reported parent, when there is one, must match too.
        val actualParent = item.parentReference?.decodedPath?.removePrefix("/drive/root:")?.trimEnd('/')
        val parentMatches = actualParent == null || OneDriveServerNames.sameName(actualParent, clean.substringBeforeLast('/'))
        if (OneDriveServerNames.sameName(got, wanted) && parentMatches) {
            rememberFolderId(clean, item)
            return item
        }
        throw GraphApiException(
            "API error: 404 Not Found - {\"error\":{\"code\":\"itemNotFound\",\"message\":\"'$path' resolved to a different name\"}}",
            404,
        )
    }

    // The If-Match of a replace: the plan-time eTag, else one fetched now. A failed fetch or an answer without an eTag fails the
    // upload, as the PUT would be an unconditional replace. Only a GONE item falls through unguarded.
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

    override suspend fun upload(
        source: org.krost.unidrive.UploadSource,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem {
        // An item in another drive (a stored `shared:` id) is never written to: the engine cannot see its remote state.
        if (existingRemoteId != null && SharedItemId.isShared(existingRemoteId)) throw SharedItemReadOnlyException()
        rejectUnsupportedName(remotePath)
        val fileSize = source.length
        val fsInfo =
            FileSystemInfo(
                createdDateTime = java.time.Instant.ofEpochMilli(source.createdMillis ?: source.modifiedMillis).toString(),
                lastModifiedDateTime = java.time.Instant.ofEpochMilli(source.modifiedMillis).toString(),
            )

        // "replace" is only for an update of a file we own (existingRemoteId != null); a create uses "fail", so an unknown
        // remote is never overwritten.
        val parentPath = remotePath.substringBeforeLast('/', "").ifEmpty { "/" }
        val knownParent = knownFolderId(parentPath)
        suspend fun put(conflictBehavior: String, etag: String? = null, target: String = remotePath, parentId: String? = knownParent) =
            if (fileSize <= CHUNKED_UPLOAD_THRESHOLD) {
                // The body opens the file when the engine writes it, so the open itself retries a short lock.
                graphApi.uploadSimpleFrom(target, source, fsInfo, conflictBehavior, etag, parentId = parentId, open = { withLocalIoRetryBlocking { source.open(0) } })
            } else {
                graphApi.uploadLargeFileFrom(source, target, onProgress, fsInfo, conflictBehavior, etag, parentId = parentId)
            }

        // The drive refused the name as equal to a sibling's. A keep-both `rename` is refused too, so the file lands under a
        // server name with a discriminator, created with `fail`; refused again, the entry is blocked by name and not retried.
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

        // Keep-both of a true duplicate, under a server-assigned name; a "similar name" refusal of it lands as above.
        suspend fun keepBoth(): CloudItem =
            try {
                put("rename").toCloudItem()
            } catch (renameRefused: GraphApiException) {
                if (renameRefused.isSimilarName()) landUnderServerName(renameRefused) else throw renameRefused
            }

        // 412: a concurrent remote edit landed after the plan. It stays untouched and the local copy lands beside it.
        suspend fun keepBothBesideConcurrentEdit(): CloudItem {
            val concurrentEditMessage = "#291: OneDrive replace of '{}' hit 412 Precondition Failed — a concurrent remote edit landed since the engine planned this upload. Preserving the remote change untouched and landing the local copy as a keep-both copy (conflictBehavior=rename) rather than overwriting it."
            log.warn(concurrentEditMessage, LogPath.of(remotePath))
            log.debug(concurrentEditMessage, remotePath)
            return keepBoth().copy(keptBoth = true)
        }

        if (existingRemoteId != null) {
            // Without the engine's plan-time eTag the one fetched now only closes the fetch→PUT window, not the engine's stale view.
            val guardETag = fetchGuardETag(ifMatchETag, remotePath)
            return try {
                put("replace", guardETag).toCloudItem()
            } catch (e: GraphApiException) {
                if (e.statusCode == 412) {
                    // The remote already holds these bytes (this upload's own write after a lost final answer, or an equal edit).
                    return identicalRemoteAt(remotePath, source, fileSize) ?: keepBothBesideConcurrentEdit()
                }
                if (e.isSimilarName()) {
                    // Moving to a server name would break the item's identity: blocked by name.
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

        // NEW file: never blind-overwrite an unknown remote.
        return try {
            put("fail").toCloudItem()
        } catch (e: GraphApiException) {
            e.throwIfPermanentNameRefusal(remotePath)
            if (e.isSimilarName()) {
                landUnderServerName(e)
            } else if (e.isNameAlreadyExists()) {
                identicalRemoteAt(remotePath, source, fileSize)?.let { return it }
                completeIntoEmptyItem(remotePath, fileSize) { behavior, etag -> put(behavior, etag) }?.let { return it }
                val similarNameListingRefused =
                    try {
                        graphApi.refuseFoldedName(remotePath, e, list = { listChildrenItems(parentPath) })
                        false
                    } catch (refusal: ProviderException) {
                        if ((refusal.cause as? GraphApiException)?.isPathIncompatibleWithSimilarName() == true) {
                            true
                        } else {
                            throw refusal
                        }
                    }
                if (similarNameListingRefused) {
                    return landUnderServerName(e)
                }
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

    // A file at the path with the local file's size and quickXorHash already holds these bytes and is adopted, with no write.
    // Whatever cannot be compared keeps both.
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

    // Completes a chunked create only into the empty item an earlier upload of this profile made ([UploadReservationStore]),
    // under its eTag. Someone else's empty file at the name is never overwritten. Null otherwise.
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

    // A file whose name was refused as similar uploads under its server name, and its session is kept under that one.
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
        // Without [ifMatchETag] the delete is unconditional.
        graphApi.deleteItem(item.id, guard)
        if (item.isFolder) {
            forgetFolderId(item.id)
            forgetFolderPath(remotePath)
        }
    }

    // The id decides: since the gather the item can have been renamed away and another created at [remotePath], so nothing is
    // looked up by path, not even after a 404.
    override suspend fun deleteById(
        remoteId: String,
        remotePath: String,
    ) {
        graphApi.deleteItem(remoteId)
        forgetFolderId(remoteId)
    }

    // Resolved by path, as delete() does; permanentDelete bypasses the recycle bin.
    override suspend fun deletePermanently(remotePath: String): CapabilityResult<Unit> {
        rejectUnsupportedName(remotePath)
        val item =
            try {
                itemAt(remotePath)
            } catch (e: GraphApiException) {
                if (e.statusCode == 404) return CapabilityResult.Success(Unit) // Already deleted
                throw e
            }
        graphApi.permanentDeleteItem(item.id)
        if (item.isFolder) {
            forgetFolderId(item.id)
            forgetFolderPath(remotePath)
        }
        return CapabilityResult.Success(Unit)
    }

    // The id decides (see deleteById): a delete for good must not reach the item that took the path.
    override suspend fun deletePermanentlyById(
        remoteId: String,
        remotePath: String,
    ): CapabilityResult<Unit> {
        graphApi.permanentDeleteItem(remoteId)
        forgetFolderId(remoteId)
        return CapabilityResult.Success(Unit)
    }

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
            val created = graphApi.createFolder(name, parent, parentId = knownFolderId(parent))
            rememberFolderId(path, created)
            created.toCloudItem()
        } catch (e: GraphApiException) {
            e.throwIfPermanentNameRefusal(path)
            if (!e.isNameAlreadyExists()) throw e
            createRefusedFolder(parent, name, e)
        }
    }

    // A folder create answers 409 "Name already exists" for a duplicate and a similar name alike; only the parent's listing
    // tells them apart. Without an exact-name sibling the folder lands under a server name, adopting one already there.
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
            val created = graphApi.createFolder(serverName, parent, parentId = knownFolderId(parent))
            rememberFolderId(serverPath, created)
            created.toCloudItem().asLanded(serverPath)
        } catch (e: GraphApiException) {
            serverFolderOrNull(e, parent, serverName, serverPath)
                ?: throw nameRefused((if (parent == "/") "" else parent) + "/" + name, e, refused, siblings)
        }
    }

    // The folder already under the server name is ours from an earlier attempt (a lost response or mapping).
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
            listChildrenItems(parent)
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

    // The sibling is found by the ASCII part of the names, for the message only, never a decision.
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
        val newParent = toPath.removePrefix("/").substringBeforeLast("/", "").let { if (it.isEmpty()) "/" else "/$it" }
        val moved =
            graphApi.refusingNames(toPath) {
                graphApi.moveItem(item.id, toPath, fromPath, ifMatchETag = item.eTag, newParentId = knownFolderId(newParent))
            }
        if (item.isFolder) {
            forgetFolderId(item.id)
            forgetFolderPath(fromPath)
            rememberFolderId(toPath, moved)
        }
        return moved.toCloudItem()
    }

    override suspend fun moveById(
        remoteId: String,
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem {
        rejectUnsupportedName(toPath)
        // The item is read once for its eTag and current place: if it moved since the gather, [fromPath] no longer says
        // whether this write changes its folder.
        val current = graphApi.getItemById(remoteId)
        val newParent = toPath.removePrefix("/").substringBeforeLast("/", "").let { if (it.isEmpty()) "/" else "/$it" }
        if (SharedItemId.isShared(remoteId)) {
            return graphApi.refusingNames(toPath, SharedItemId.parse(remoteId), current.parentReference?.id) {
                graphApi.moveItem(remoteId, toPath, fromPath, ifMatchETag = current.eTag, newParentId = knownFolderId(newParent)).toCloudItem().copy(id = remoteId, path = toPath)
            }
        }
        val moved =
            graphApi.refusingNames(toPath) {
                graphApi.moveItem(remoteId, toPath, current.pathInDrive() ?: fromPath, ifMatchETag = current.eTag, newParentId = knownFolderId(newParent))
            }
        if (current.isFolder) {
            forgetFolderId(remoteId)
            current.pathInDrive()?.let(::forgetFolderPath) ?: forgetFolderPath(fromPath)
            rememberFolderId(toPath, moved)
        }
        return moved.toCloudItem()
    }

    private fun rejectUnsupportedName(path: String) {
        OneDriveNameRules.issue(path)?.let { rule ->
            throw PermanentUploadFailureException("OneDrive cannot use '$path': $rule")
        }
    }

    // 410 Gone on a delta call: the cursor aged out or the drive was re-keyed.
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
        // nextLink tokens already encode a resumable cursor, so of [scanContext] only readOnly counts (a preview must not stamp
        // delta_last_seen). A walk from the start sends every folder again, so kept ones are dropped.
        if (cursor == null) {
            knownFolders.clear()
            knownFolderIds.clear()
        }
        val result = getDeltaConverting410(cursor, readOnly = scanContext?.readOnly == true)
        val visibleItems = visibleDeltaItems(result.items)
        logDeletionStateSummary(visibleItems)
        val items = placed(visibleItems)

        return DeltaPage(
            items = items,
            cursor = result.deltaLink ?: result.nextLink ?: "",
            hasMore = result.nextLink != null,
            // Shared-with-me rows are never listed; the sweep keeps every stored one.
            heldIdPrefixes = setOf(SharedItemId.PREFIX),
        ).withSkipped(result)
    }

    // Items Graph sent but the page could not decode: one with an id is held like an unreachable item, one without makes the
    // page incomplete.
    private fun DeltaPage.withSkipped(result: DeltaResult): DeltaPage =
        copy(
            complete = complete && result.skippedWithoutId == 0,
            unreachableIds = unreachableIds + result.skippedIds,
        )

    private fun logDeletionStateSummary(items: List<DriveItem>) {
        // hardDelete went to the recycle bin; softRemove lost access and still exists elsewhere.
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
        // A preview must not stamp delta_last_seen. Changes before the latest token are never seen, so kept folders are dropped.
        knownFolders.clear()
        knownFolderIds.clear()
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
    override fun maxFileSizeBytes(): Long = ONEDRIVE_MAX_FILE_SIZE_BYTES

    // GET /me/drive, since /me is 403 for the app's file-only scopes.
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

    // A move keeps the id, so a 200 says the item is live, wherever it is now. A 404 cannot tell the recycle bin from a delete
    // for good, so it answers NotFound ("not listed"), not "in the trash".
    override suspend fun itemStateById(remoteId: String): ItemRemoteState =
        try {
            ItemRemoteState.Live(graphApi.getItemById(remoteId).isFolder)
        } catch (e: GraphApiException) {
            if (e.statusCode != 404) throw e
            ItemRemoteState.NotFound
        }

    // A tombstone is never the root: Graph's minimal shape has no path, and the null-path rule would swallow the remote delete.
    private fun DriveItem.isRootItem(): Boolean {
        if (isTombstone()) return false
        if (root != null) return true
        val parentPath = parentReference?.decodedPath
        // A live item with a parent id but no path is not the root: Graph may leave the path off (see [placed]).
        return parentPath == null && parentReference?.id == null || parentPath == "/drive/root"
    }

    private fun DriveItem.isTombstone(): Boolean = removed != null || deleted != null

    // Null when the answer carries no parentReference.path.
    private fun DriveItem.pathInDrive(): String? {
        val parentPath = parentReference?.decodedPath?.removePrefix("/drive/root:") ?: return null
        val leaf = name ?: return null
        return if (parentPath.isEmpty() || parentPath == "/") "/$leaf" else "$parentPath/$leaf"
    }

    private fun visibleDeltaItems(items: List<DriveItem>): List<DriveItem> =
        items.mapNotNull { if (it.isRootItem()) it else listing.visibleItem(it) }

    private suspend fun placed(items: List<DriveItem>): List<CloudItem> {
        // Business and SharePoint drives leave parentReference.path off every delta item. A live item is placed below its parent
        // folder (from the page or by id), left out when that folder is gone; a tombstone gets "/" and is resolved by id, never
        // `/<name>`, which would name a file at the root. A failing lookup fails the page: a guess could delete the wrong item.
        if (knownFolders.size > MAX_KNOWN_FOLDERS) knownFolders.clear()
        for (item in items) {
            when {
                item.isTombstone() -> {
                    knownFolders.remove(item.id)
                    forgetFolderId(item.id)
                }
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
                val cloud = item.toCloudItem()
                if (!item.isTombstone() && item.isFolder) rememberFolderId(cloud.path, item)
                placedItems += cloud
                continue
            }
            val parentPath = folderPath(parentId, folders, resolved, 0)
            if (parentPath == null) {
                log.warn("Delta item '{}' ({}) is below a folder that is gone; it is left out", item.name?.let { LogPath.of(it) } ?: "(unnamed)", item.id)
                log.debug("Delta item '{}' ({}) is below a folder that is gone; it is left out", item.name ?: "(unnamed)", item.id)
                continue
            }
            val cloud = item.toCloudItem(parentPath)
            if (item.isFolder) rememberFolderId(cloud.path, item)
            placedItems += cloud
        }
        return placedItems
    }

    // Null when the folder is gone (404). [resolved] remembers every answer for the page.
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

    override suspend fun setModifiedTime(
        remoteId: String,
        remotePath: String,
        modified: Instant,
        ifMatch: String?,
    ): CapabilityResult<CloudItem> = CapabilityResult.Success(graphApi.patchModifiedTime(remoteId, modified, ifMatch).toCloudItem().copy(id = remoteId, path = remotePath))

    // [resolvedParentPath]: for an item that came without parentReference.path (see [placed]).
    private fun DriveItem.toCloudItem(resolvedParentPath: String? = null): CloudItem {
        val parentPath =
            resolvedParentPath
                ?: parentReference
                    ?.decodedPath
                    ?.removePrefix("/drive/root:")
                    ?.ifEmpty { "/" }
        val fullPath =
            when {
                // Not "/<name>", which the engine would take for that file at the root.
                parentPath == null && isTombstone() -> "/"
                parentPath == null || parentPath == "/" -> "/${name ?: ""}"
                else -> "$parentPath/${name ?: ""}"
            }

        // Top-level lastModifiedDateTime/createdDateTime are server-stamped; fileSystemInfo carries the client's times, so a
        // download gets the uploaded mtime. A missing, unparsable or epoch value there falls back to the server's.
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
            // The quickXorHash only, matching hashAlgorithm(): a SHA-256 here would read every download as corrupt. Without one
            // (folders, drafts, some business tenants) there is no hash; a SHA-256 is still named in contentId.
            hash = file?.hashes?.quickXorHash,
            // Unlike the eTag and the modified time, unchanged by a rename.
            contentId = oneDriveContentId(file?.hashes, size),
            mimeType = file?.mimeType,
            deleted = isHardDeleted(),
            // Access lost (share revoked, moved out of scope): the engine retires the row without touching the local file.
            accessRevoked = removed?.state == "removed",
            // The only token Graph's If-Match accepts.
            version = guardETag,
        )
    }

    // `removed.state == "removed"` means access was lost and the item still exists: reaping the local copy would destroy valid
    // data. `"deleted"`, a `deleted` facet, or a `removed` facet without a state is a hard delete.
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

    // If-Match takes only the eTag (CloudItem.version), never the quickXorHash.
    override val reportsItemVersions: Boolean get() = true

    // Graph checks If-Match as part of the content PUT, the upload session and the DELETE.
    override val conditionalWrite: ConditionalWrite get() = ConditionalWrite(upload = WriteGuard.ATOMIC, delete = WriteGuard.ATOMIC)

    // A broken download keeps its bytes and the retry sends a Range (OneDriveResume).
    override val resumesDownloads: Boolean get() = true

    // Every listed file names its bytes, so the once-per-profile backfill fills older rows.
    override val reportsContentIds: Boolean get() = true
}

/** The first parsable candidate after the epoch: `fileSystemInfo` holds 1970-01-01 or 0001-01-01 for a time never set. */

private fun usableTime(vararg candidates: String?): Instant? =
    candidates.firstNotNullOfOrNull { text ->
        text?.let { runCatching { Instant.parse(it) }.getOrNull() }?.takeIf { it.isAfter(Instant.EPOCH) }
    }
