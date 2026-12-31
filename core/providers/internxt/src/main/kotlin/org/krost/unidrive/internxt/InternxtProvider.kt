package org.krost.unidrive.internxt

import org.krost.unidrive.engine.FileEvents

import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import org.krost.unidrive.*
import org.krost.unidrive.http.ResumableStaging
import org.krost.unidrive.http.ResumeIdentity
import org.krost.unidrive.internxt.model.FolderContentResponse
import org.krost.unidrive.internxt.model.InternxtCredentials
import org.krost.unidrive.internxt.model.InternxtFile
import org.krost.unidrive.internxt.model.InternxtFolder
import org.krost.unidrive.internxt.model.InternxtTrashRow
import org.krost.unidrive.internxt.model.MultipartPart
import org.krost.unidrive.internxt.model.SharedByMe
import org.krost.unidrive.internxt.model.tryParseInternxtInstant
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.fileSha256Hex
import org.krost.unidrive.io.withLocalIoRetry
import org.krost.unidrive.nameAndStatus
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.HexFormat
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

@Suppress("LargeClass", "TooManyFunctions") // existing provider-wide detekt baseline; the typed SPI changes its baseline key
class InternxtProvider(
    private val config: InternxtConfig = InternxtConfig(),
    // Tests hand in a client on a MockEngine; production builds the default one.
    httpClient: io.ktor.client.HttpClient? = null,
    // Tests hand in signed-in credentials; production loads or obtains them in authenticate().
    credentials: InternxtCredentials? = null,
    // Tests hand in a crypto that counts its seed derivations; production uses the default one.
    private val crypto: InternxtCrypto = InternxtCrypto(),
    // The small-file path's size limit (InternxtSmallUpload.kt); 0 sends every file down the staged path (a test seam).
    private val smallUploadMaxBytes: Long = SMALL_UPLOAD_MAX_BYTES,
) : CloudProvider, TypedDeleteProvider,
    org.krost.unidrive.RequestStatusReporting {
    override val id = "internxt"
    override val displayName = "Internxt Drive"

        // Internxt keeps exact duplicates: two files of one name in one folder.
    override val allowsDuplicateNames: Boolean get() = true

    // Internxt tells names apart by case: the drive server keys a folder's names by a unique index on the plain name
    // (default, deterministic collation), so `a.txt` and `A.txt` are two files.
    override val caseSensitivity: CaseSensitivity get() = CaseSensitivity.SENSITIVE

        // Every file a listing converts names its stored object (CloudItem.contentId, internxtContentId).
    override val reportsContentIds: Boolean get() = true
        // A replace compares the write token with fresh metadata, then writes; a delete has no conditional primitive (it trashes).
    override val conditionalWrite: ConditionalWrite get() = ConditionalWrite(upload = WriteGuard.EMULATED, delete = WriteGuard.NONE)
        // A broken shard transfer keeps its plaintext; the retry asks with Range and continues the CTR cipher.
    override val resumesDownloads: Boolean get() = true

        // The --upload-concurrency flag's override of the profile's upload_concurrency key; null leaves the key in force.
    private var concurrencyOverride: Int? = null
    val effectiveUploadConcurrency: Int get() = concurrencyOverride ?: config.uploadConcurrency

    private val log = org.slf4j.LoggerFactory.getLogger(InternxtProvider::class.java)
        // internal so a test can store the credentials of a re-auth.
    internal val authService = AuthService(config, initialCredentials = credentials)

        // mnemonicToSeed is PBKDF2 (2048 iterations), too costly per transfer, so the seed of the current mnemonic is held for
        // the life of this provider; a changed mnemonic zeroes the replaced bytes. Memory only: never persisted or logged.
    private val seedLock = Any()

        // Readable in the module so a test can check the held bytes are zeroed; only [seedFor] and [clearCachedSeed] write it.
    internal var cachedSeed: CachedSeed? = null
        private set

        // internal for tests.
    internal val api =
        if (httpClient == null) {
            InternxtApiService(config, credentialsProvider = { forceRefresh, rejectedJwt -> authService.getValidCredentials(forceRefresh, rejectedJwt) })
        } else {
            InternxtApiService(config, credentialsProvider = { forceRefresh, rejectedJwt -> authService.getValidCredentials(forceRefresh, rejectedJwt) }, httpClient = httpClient)
        }
    override val remoteObjectAuditor: RemoteObjectAuditor =
        InternxtRemoteObjectAuditor(
            getFileMeta = api::getFileMeta,
            getBridgeFileInfo = api::getBridgeFileInfo,
            getBridgeMirrors = api::getBridgeMirrors,
        )

        // The proof that a local file is the stored file, by the ciphertext hash the network recorded, without a download.
    private val localContentProof =
        InternxtLocalContentProof(
            getFileMeta = api::getFileMeta,
            getBridgeFileInfo = api::getBridgeFileInfo,
            fileKeyFor = { bucket, index ->
                val creds = authService.getValidCredentials()
                crypto.deriveFileKey(crypto.deriveBucketKey(seedFor(creds.mnemonic), bucket), index)
            },
            crypto = crypto,
        )
    private val secureRandom = java.security.SecureRandom()

    override suspend fun contentMatchesLocal(
        remoteId: String,
        remotePath: String,
        local: Path,
    ): ContentProof? = localContentProof.prove(remoteId, local)

        // Crash-recovery sidecars for in-flight uploads (see UploadTombstoneStore). Beside the profile's token dir, so a
        // stale tombstone of another profile cannot be read. var only for tests.
    internal var tombstoneStore = UploadTombstoneStore(config.tokenPath.resolve("upload-tombstones"))
    private val smallUpload = InternxtSmallUpload(api, crypto, secureRandom, { tombstoneStore }) { onMissing, op -> retryShardCommit(onMissing, op) }

        // Path hashes of the uploads running now: the inline tombstone GC of one upload must not judge the sidecar of
        // another, which may be rewriting it at that moment.
    private val inFlightUploadHashes: MutableSet<String> = java.util.concurrent.ConcurrentHashMap.newKeySet()

        // Only a process that consumes remote-change hints opens the notifications socket: a one-shot `status` / `ls` /
        // `sync` must not reach the endpoint. Started by whichever comes second, authenticate() (we need a JWT) or
        // onRemoteChangeHint(); disposed in close() / logout().
    @Volatile
    internal var notificationsClient: NotificationsClient? = null
        private set

        // Logged once: authenticate(), hint registration and resume reach it from different coroutines at once.
    private val notificationsOffLogged = java.util.concurrent.atomic.AtomicBoolean(false)

    @Volatile
    private var remoteChangeCallback: () -> Unit = {}

    @Volatile
    private var remoteHintsWanted = false

    private val notificationsStartLock = Mutex()

        // A seam so a test can stall or fake the build.
    internal var notificationsClientFactory: (tokenSupplier: suspend (Boolean) -> String, onRemoteChange: () -> Unit) -> NotificationsClient =
        { tokenSupplier, onRemoteChange ->
            NotificationsClient(
                notificationsUrl = config.notificationsUrl,
                tokenSupplier = tokenSupplier,
                onRemoteChange = onRemoteChange,
            )
        }

        // For daemon.status's notifications member.
    override fun remoteChangeChannelStatus(): org.krost.unidrive.RemoteChangeChannelStatus = notificationsClient?.channelStatus() ?: org.krost.unidrive.RemoteChangeChannelStatus(org.krost.unidrive.RemoteChangeChannelStatus.State.OFF)

        // Guards publish-and-connect of a started client against close()'s detach. Never held across a suspension point.
    private val notificationsGuard = Any()

        // Set by close(), never cleared: a start still in flight then must not connect.
    private var notificationsClosed = false

        // (parentUuid, sanitizedName) -> folder uuid. A new folder does not show in its parent's listing for about 1-3 s,
        // so the uuid of a create must be kept for a mkdir cascade to work; listings fill it too. Entries are invalidated
        // when a folder is seen gone or changed (see [FolderUuidCache]). internal for tests.
    internal val folderCache = FolderUuidCache()

        // A folder with no parent that is not the drive root tops a tree of its own (the desktop app's backups keep one per
        // device). Nothing below one is part of the drive: the listing leaves it out and a write addressed to it by id is
        // refused ([refuseOutsideDrive]). The folders known outside, and known below the drive root, so each chain is climbed
        // once; the inside set is also seeded by path resolutions and listings, so a delete on a synced path climbs nothing.
    private val outsideDriveFolders: MutableSet<String> = ConcurrentHashMap.newKeySet()
    private val insideDriveFolders: MutableSet<String> = ConcurrentHashMap.newKeySet()

        // Folder uuid -> the `updatedAt` a poll's trash check confirmed live in its parent; the echo filter keeps only those
        // out of the check.
    private val verifiedEchoRevisions = ConcurrentHashMap<String, String>()
    private val listedParents = InternxtListedParents() // every listing's parent+kind answers, for the delete fast path

        // The backup devices the last full gather confirmed (see [BackupTrees]). A write addressed to one, or to an item
        // directly below one, is refused from this set alone, and a poll asks for no device list. [backupFolders]: the
        // folders a climb found below a device.
    @Volatile
    private var backupDevices: Set<String> = emptySet()
    private val backupFolders: MutableSet<String> = ConcurrentHashMap.newKeySet()

        // Of [backupDevices], those the account shows: their items are listed when the engine asks. [listsBackups]: whether
        // the running delta call asks (ScanContext.backups); a gather's assembly takes it at its start, so all chunks agree.
    @Volatile
    private var shownBackupDevices: Set<String> = emptySet()

    @Volatile
    private var listsBackups: Boolean = false

        // Process-lifetime cache of /files/limits.maxUploadFileSize. A null answer ("no cap") is cached too; a failure is
        // not, so the next call retries.
    private val limitsLock = Any()

    @Volatile
    private var fileLimitsCached: Long? = null

    @Volatile
    private var fileLimitsResolved: Boolean = false

        // authService is the state, so the setter is a no-op.
    override var isAuthenticated: Boolean
        get() = authService.isAuthenticated
        set(_) { /* delegated to authService; setter is a no-op */ }
    override val canAuthenticate: Boolean get() = Files.exists(config.tokenPath.resolve("credentials.json"))

    override fun capabilities(): Set<Capability> =
        setOf(
            Capability.Delta,
            Capability.QuotaExact,
            Capability.FastBootstrap,
            Capability.PermanentDelete,
            Capability.BatchDelete,
            Capability.RemoteTrash,
            Capability.RemoteTrashRestore,
            Capability.RemoteVersions,
            Capability.RemoteVersionsPrune,
            Capability.Backups,
            Capability.View(ViewKind.RECENTS),
            Capability.View(ViewKind.FAVORITES),
            Capability.View(ViewKind.SHARED_BY_ME),
        )

        // So that a cut of the shared view that lasts is logged once, not at every refresh.
    private val sharedViewCutLogged = java.util.concurrent.atomic.AtomicBoolean(false)

        /**
     * The favorites, the recent files and what the account shares by itself. A reference is the uuid of the real file or
     * folder and whether it is a folder, nothing else: the answers carry names, keys and links, which are not declared in
     * the models. Shared folders come first; the engine shows a folder as a read-only alias. A gateway without the route
     * answers [CapabilityResult.Unsupported], any other failure throws. A list cut at [limit] or at the module's cap is
     * logged (counts only) and answered as truncated.
     */
    override suspend fun listView(
        kind: ViewKind,
        limit: Int,
    ): CapabilityResult<List<ViewRef>> {
        if (kind == ViewKind.RECENTS) return listRecents(limit)
        if (kind == ViewKind.FAVORITES) return listFavorites(limit)
        if (kind != ViewKind.SHARED_BY_ME) return super.listView(kind, limit)
        val listed =
            when (val shared = api.listSharedByMe()) {
                SharedByMe.Unsupported -> return CapabilityResult.Unsupported(Capability.View(kind), "The gateway has no sharings routes")
                is SharedByMe.Listed -> shared
            }
        val cap = limit.coerceAtLeast(1)
        val cut = listed.truncated || listed.foldersCut || listed.refs.size > cap
        if (!cut) {
            sharedViewCutLogged.set(false)
        } else if (!sharedViewCutLogged.getAndSet(true)) {
            log.warn(
                "The list of the items the account shares is cut: showing the first {} items (the server served {} references{})",
                minOf(listed.refs.size, cap),
                listed.refs.size,
                if (listed.truncated || listed.foldersCut) ", and there are more than the cap of ${InternxtApiService.MAX_SHARED_REFS}" else "",
            )
        }
        return CapabilityResult.Success(ViewList(listed.refs.take(cap).map { ViewRef(it.uuid, it.isFolder) }, truncated = cut))
    }

        // The favorites, folders first, a folder as a read-only alias. The list is flat: a favorite inside a favorite folder
        // is a reference of its own. A gateway without the route answers unsupported; any other failure throws.
    private suspend fun listFavorites(limit: Int): CapabilityResult<List<ViewRef>> {
        val listed =
            api.listFavorites(includeFolders = true)
                ?: return CapabilityResult.Unsupported(Capability.View(ViewKind.FAVORITES), "The gateway has no favorites route")
        val cap = limit.coerceAtLeast(1)
        val cut = listed.truncated || listed.refs.size > cap
        if (!cut) {
            favoritesViewCutLogged.set(false)
        } else if (!favoritesViewCutLogged.getAndSet(true)) {
            log.warn("The list of favorites is cut: showing the first {} of {} folders and files", minOf(listed.refs.size, cap), listed.refs.size)
        }
        return CapabilityResult.Success(ViewList(listed.refs.take(cap), truncated = cut))
    }

    private val favoritesViewCutLogged = java.util.concurrent.atomic.AtomicBoolean(false)

        // Newest first, as the server orders them.
    private suspend fun listRecents(limit: Int): CapabilityResult<List<ViewRef>> {
        val uuids =
            api.listRecentFiles(limit)
                ?: return CapabilityResult.Unsupported(Capability.View(ViewKind.RECENTS), "The gateway has no recents route")
        return CapabilityResult.Success(uuids.take(limit.coerceAtLeast(1)).map { ViewRef(it, isFolder = false) })
    }

        /**
     * The per-plan upload cap from `GET /files/limits`. A failed fetch returns null and is not cached. The SPI is not
     * suspending, hence `runBlocking`; it runs once per provider lifetime.
     */
    override fun maxFileSizeBytes(): Long? {
        if (fileLimitsResolved) return fileLimitsCached
        return synchronized(limitsLock) {
            if (fileLimitsResolved) return@synchronized fileLimitsCached
            try {
                val limits = runBlocking { api.getFileLimits() }
                fileLimitsCached = limits.maxUploadFileSize
                fileLimitsResolved = true
                fileLimitsCached
            } catch (e: Exception) {
                log.warn("GET /files/limits failed; maxFileSizeBytes()=null, will retry next call", e)
                null
            }
        }
    }

    override suspend fun authenticate() = authenticateWith(console = null)

    override suspend fun signIn(console: SignInConsole) = authenticateWith(console)

    private suspend fun authenticateWith(console: SignInConsole?) {
        authService.signedIn(console)
                // A WS that will not connect must not fail authenticate: the periodic poll is the safety net.
        if (remoteHintsWanted) ensureNotificationsClient()
    }

        // One GET with the stored session; never the console prompt of signIn().
    override suspend fun checkCredentials(): CredentialProof {
        if (!authService.isAuthenticated) authService.initialize()
        if (!authService.isAuthenticated) throw NotSignedInException("no Internxt credentials are stored for this profile")
        api.checkSession()
        val account = AccountName.read(config.tokenPath) ?: authService.currentCredentials?.email?.trim()?.takeIf { it.isNotEmpty() }
        return CredentialProof(account)
    }

        /**
     * Reads the credentials a sign-in through the daemon stored; never the console prompt of [signIn]. The notifications
     * socket is reopened with them, or stays closed when nothing is stored.
     */
    override suspend fun reloadCredentials() {
        authService.initialize()
        notificationsStartLock.withLock { detachNotificationsClient()?.disconnect() }
        if (authService.isAuthenticated && remoteHintsWanted) ensureNotificationsClient()
    }

        // The daemon's own instance after a sign-out; stored credentials and staged uploads are already gone.
    override suspend fun forgetCredentials() {
        authService.forget()
        clearCachedSeed()
        notificationsStartLock.withLock { detachNotificationsClient()?.disconnect() }
    }

        // Detaches under [notificationsGuard] as close() does (which takes no start lock), so both never get the same client.
    private fun detachNotificationsClient(): NotificationsClient? =
        synchronized(notificationsGuard) { notificationsClient.also { notificationsClient = null } }

    override suspend fun logout() {
                // Under the start lock: the disconnect must not race a start.
        notificationsStartLock.withLock { detachNotificationsClient()?.disconnect() }
        clearCachedSeed()
                // Staged ciphertext of the account's files and its resume state must not outlive the sign-in.
        withContext(Dispatchers.IO) { tombstoneStore.discardAll() }
        authService.logout()
    }

    override fun attachRequestMetrics(sink: org.krost.unidrive.http.RequestMetricsSink?) = api.attachRequestMetrics(sink)

        // For daemon.status's `requests` object.
    override fun requestStatus(): org.krost.unidrive.http.RequestStatusSnapshot = api.requestStatus()

    override fun close() {
                // close() cannot suspend, so it skips [notificationsStartLock]: under [notificationsGuard] it either finds the
                // published client and disconnects it, or shuts the gate first and the start drops its client unconnected.
        val detached =
            synchronized(notificationsGuard) {
                notificationsClosed = true
                notificationsClient.also { notificationsClient = null }
            }
        detached?.disconnect()
        clearCachedSeed()
        authService.close()
        api.close()
    }

    internal class CachedSeed(
        val mnemonic: String,
        val seed: ByteArray,
    )

        /**
     * The BIP39 seed, derived once per mnemonic. Every caller gets a copy and every access is under [seedLock], so a
     * transfer can neither read zeroed key material nor corrupt the cache after a credentials change or close.
     */
    private fun seedFor(mnemonic: String): ByteArray =
        synchronized(seedLock) {
            val current = cachedSeed
            if (current != null && current.mnemonic == mnemonic) {
                current.seed.copyOf()
            } else {
                val fresh = crypto.mnemonicToSeed(mnemonic)
                current?.seed?.fill(0)
                cachedSeed = CachedSeed(mnemonic, fresh)
                fresh.copyOf()
            }
        }

    private fun clearCachedSeed() {
        synchronized(seedLock) {
            cachedSeed?.seed?.fill(0)
            cachedSeed = null
        }
    }

    @Volatile private var remoteChannelPaused = false // no socket while the daemon is paused

    override suspend fun onRemoteChangePaused(paused: Boolean) {
        remoteChannelPaused = paused
        when {
            paused -> notificationsStartLock.withLock { detachNotificationsClient()?.disconnect() }
            remoteHintsWanted && authService.isAuthenticated -> ensureNotificationsClient()
        }
    }

    override suspend fun onRemoteChangeHint(callback: () -> Unit) {
        remoteChangeCallback = callback
        remoteHintsWanted = true
                // Registered after authenticate(): start now (before it, authenticate() does). The start can run a JWT refresh
                // over HTTP, so it suspends and does not block the daemon's event loop.
        if (authService.isAuthenticated) {
            ensureNotificationsClient()
        }
    }

    private suspend fun ensureNotificationsClient() {
        if (!config.notificationsEnabled) {
            if (notificationsOffLogged.compareAndSet(false, true)) {
                log.info("Internxt notifications are off (opt in with INTERNXT_NOTIFICATIONS=on); sync polls only")
            }
            return
        }
        notificationsStartLock.withLock { startNotificationsClientLocked() }
    }

    private suspend fun startNotificationsClientLocked() {
        if (notificationsClient != null || remoteChannelPaused) return
        val creds =
            try {
                authService.getValidCredentials()
            } catch (e: Exception) {
                log.debug("ensureNotificationsClient: no credentials yet ({}), deferring", e.message)
                return
            }
        val client =
            notificationsClientFactory(
                { forceRefresh -> authService.getValidCredentials(forceRefresh).jwt },
                { remoteChangeCallback() },
            )
                // Publish and connect under the guard: close() either ran first (this client never connects) or finds it and
                // disconnects it. The credential lookup and construction stay outside.
        val connected =
            synchronized(notificationsGuard) {
                if (notificationsClosed) {
                    false
                } else {
                    notificationsClient = client
                    client.connect(creds.jwt)
                    true
                }
            }
        if (!connected) {
            client.disconnect()
            log.debug("notifications start dropped: the provider was closed while it was starting")
        }
    }

    override suspend fun listChildren(path: String): List<CloudItem> {
        val folderUuid = resolveFolder(path)
        val content = api.getFolderContents(folderUuid)
        val liveContent = filterLiveContent(content)
                // The listing answers for every subfolder it returns: they hang below the drive root.
        liveContent.children.forEach { insideDriveFolders.add(it.uuid) }
        return liveContent.children.map { it.toCloudItem(path) } + liveContent.files.map { it.toCloudItem(path) }
    }

    override suspend fun getMetadata(path: String): CloudItem {
        val segments = pathSegments(path)
        if (segments.isEmpty()) {
            val creds = authService.getValidCredentials()
            return CloudItem(creds.rootFolderId, "", "/", 0, true, null, null, null, null)
        }
        val parentPath = "/" + segments.dropLast(1).joinToString("/")
        val name = segments.last()
        val parentUuid = resolveFolder(parentPath)
        val content = api.getFolderContents(parentUuid)

                // Sanitised, so entries with a stray `\n` still match. Fail closed on ambiguity: with two live same-named
                // matches a delete or move resolved here could hit the wrong twin.
        val folders = content.children.filter { it.isLive() && sanitizeName(it.plainName ?: it.name ?: "") == name }
        if (folders.size > 1) throwAmbiguous(folders.size, name, parentPath)
        val folder = folders.firstOrNull()
        if (folder != null) return folder.toCloudItem(parentPath)

                // A file is found by its full name (base + type) only. A fallback without the extension resolved `Makefile` to
                // `Makefile.am` and `README` to `README.md`, and delete, move and the mount's ghost probe hit the wrong file.
        val namedFiles = liveFilesForName(content.files, name)
        if (namedFiles.size > 1) throwAmbiguous(namedFiles.size, name, parentPath)
        val namedFile = namedFiles.firstOrNull()
        if (namedFile != null) return namedFile.toCloudItem(parentPath)

        throw RemoteItemNotFoundException("Item not found: $path")
    }

        // What a conflict-copy create repeats from the refused create (see [uploadConflictCopy]).
    private class ConflictCopyCreate(
        val bucket: String,
        val folderUuid: String,
        val plainName: String,
        val ext: String?,
        val size: Long,
        val bucketEntryId: String,
        val modificationTime: java.time.Instant?,
    )

        // Keep-both: lands the local content under a conflict-suffixed name, reusing the committed bucket entry. The holder of
        // the original name stays untouched. Tries further suffixes on 409.
    private suspend fun uploadConflictCopy(create: ConflictCopyCreate): org.krost.unidrive.internxt.model.InternxtFile {
        val today =
            java.time.format.DateTimeFormatter
                .ofPattern("yyyy-MM-dd")
                .withZone(java.time.ZoneOffset.UTC)
                .format(java.time.Instant.now())
        var conflictResult: org.krost.unidrive.internxt.model.InternxtFile? = null
        for (counter in 1..MAX_KEEP_OVERWRITTEN_RETRIES) {
            val conflictPlainName = conflictName(create.plainName, today, counter, create.ext, strict = config.strictNames)
            try {
                conflictResult =
                    api.createFile(
                        bucket = create.bucket,
                        folderUuid = create.folderUuid,
                        plainName = conflictPlainName,
                        size = create.size,
                        type = create.ext,
                        fileId = create.bucketEntryId,
                        modificationTime = create.modificationTime,
                    )
                break
            } catch (ce: InternxtApiException) {
                if (ce.statusCode == 409 && counter < MAX_KEEP_OVERWRITTEN_RETRIES) {
                    log.warn("UD-366: conflict name '{}' also taken; trying counter {}", LogPath.of(conflictPlainName), counter + 1)
                    log.debug("UD-366: conflict name '{}' also taken; trying counter {}", conflictPlainName, counter + 1)
                    continue
                }
                throw ce
            }
        }
        return conflictResult
            ?: throw InternxtApiException(
                message = "UD-366: exhausted $MAX_KEEP_OVERWRITTEN_RETRIES conflict-name attempts for ${create.plainName}",
                statusCode = 409,
            )
    }

    private fun throwAmbiguous(
        count: Int,
        name: String,
        parentPath: String,
    ): Nothing = throw ProviderException(
        "ambiguous: $count items named '$name' in $parentPath resolve by path; " +
            "refusing to pick one (delete/move by remote id instead — see the wrong-twin issue #402)",
    )

        // A never-uploaded file was deleted: its staged encrypted copy and sidecar must not outlive it.
    override suspend fun discardStagedUpload(localPath: String) {
        withContext(Dispatchers.IO) {
            tombstoneStore.discard(UploadTombstoneStore.pathHash(localPath))
        }
    }

    override suspend fun downloadById(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): Long = downloadWithFileUuid(remoteId, remotePath, destination).bytesWritten

    override suspend fun downloadByIdWithHash(
        remoteId: String,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long?,
    ): DownloadReceipt = downloadWithFileUuid(remoteId, remotePath, destination, targetMtimeMillis)

    override suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long {
        val metadata = getMetadata(remotePath)
        if (metadata.isFolder) throw ProviderException("Cannot download a folder: $remotePath")
        return downloadWithFileUuid(metadata.id, remotePath, destination).bytesWritten
    }

    override suspend fun downloadWithHash(
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long?,
    ): DownloadReceipt {
        val metadata = getMetadata(remotePath)
        if (metadata.isFolder) throw ProviderException("Cannot download a folder: $remotePath")
        return downloadWithFileUuid(metadata.id, remotePath, destination, targetMtimeMillis)
    }

        // The engine hands over what state.db kept about the stored object right before a download, so a restart costs no
        // meta call per file. [FileContentHints.seed] keeps an answer of this run.
    override fun seedStoredObject(
        remoteId: String,
        storedObject: StoredObject?,
    ) {
        val hint = storedObject ?: return
        api.fileHints.seed(remoteId, hint)
    }

        // A file a Drive answer of this run described is read by that description, without a meta call. A hint can only be
        // older than the server's row, never older than what the engine was told, so it reads the listed version or a newer
        // one and the receipt names which. If the hinted object is gone or of another size, the meta call decides.
    private suspend fun downloadWithFileUuid(
        fileUuid: String,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long? = null,
    ): DownloadReceipt =
                // The partial of a broken transfer is deleted when a retry cannot use it, and kept otherwise.
        ResumableStaging.cleanupOnFailure(destination) { downloadWithFileUuidKeepingPartial(fileUuid, remotePath, destination, targetMtimeMillis) }

    private suspend fun downloadWithFileUuidKeepingPartial(
        fileUuid: String,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long?,
    ): DownloadReceipt {
        val hinted = api.fileHints.get(fileUuid)
            ?: return downloadStoredObject(currentFileMeta(fileUuid, remotePath), remotePath, destination, targetMtimeMillis)
        try {
            return downloadStoredObject(hinted, remotePath, destination, targetMtimeMillis)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
                        // If the hinted object was replaced, read the current one; otherwise the original failure stands.
            if (hintMayBeStale(e)) {
                val current = currentFileMeta(fileUuid, remotePath)
                if (!sameStoredObject(current, hinted)) {
                    log.debug("download of {}: the listed object {} was replaced by {}; reading the current one", remotePath, hinted.fileId, current.fileId)
                    return downloadStoredObject(current, remotePath, destination, targetMtimeMillis)
                }
                                // The hinted object is current and it failed: the next attempt asks the meta call first instead of
                                // reading the same dead object again.
                api.fileHints.forget(fileUuid)
            }
            throw e
        }
    }

        // The hinted bridge object is gone (replace or hard delete), or its size is not the declared one.
    private fun hintMayBeStale(e: Exception): Boolean =
        e is RemoteObjectMissingDownloadException ||
            e is RemoteIncompleteDownloadException ||
            (e is InternxtApiException && e.statusCode == 404)

    private fun sameStoredObject(
        a: InternxtFile,
        b: InternxtFile,
    ): Boolean = a.fileId == b.fileId && a.bucket == b.bucket && a.size == b.size && a.encryptVersion == b.encryptVersion

    private suspend fun currentFileMeta(
        fileUuid: String,
        remotePath: String,
    ): InternxtFile =
        try {
            api.getFileMeta(fileUuid)
        } catch (e: InternxtApiException) {
                        // A hard-deleted file answers the bucket-entry-not-found shape here too: classified like the bridge's 404, so
                        // the engine quarantines the row instead of retrying forever.
            if (isBucketEntryNotFound(e)) throw permanentDownloadFailure(remotePath, e)
            throw e
        }

        // An empty file has no bucket entry; its download is an empty file.
    private suspend fun writeEmptyDownload(
        destination: Path,
        targetMtimeMillis: Long?,
    ): DownloadReceipt {
        withContext(Dispatchers.IO) {
            destination.parent?.let { Files.createDirectories(it) }
            Files.newOutputStream(
                destination,
                java.nio.file.StandardOpenOption.CREATE,
                java.nio.file.StandardOpenOption.TRUNCATE_EXISTING,
                java.nio.file.StandardOpenOption.WRITE,
            ).close()
            targetMtimeMillis?.let {
                Files.setLastModifiedTime(destination, java.nio.file.attribute.FileTime.fromMillis(it))
            }
        }
        val sha256 = HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest())
        return DownloadReceipt(
            bytesWritten = 0L,
            plaintextSha256 = sha256,
            stagedSize = Files.size(destination),
            stagedMtimeMillis = Files.getLastModifiedTime(destination).toMillis(),
            mtimeAppliedBeforePlacement = false,
        )
    }

    @Suppress("ThrowsCount") // The baseline entry predates the streamed receipt parameters and return type.
    private suspend fun downloadStoredObject(
        fileMeta: InternxtFile,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long?,
    ): DownloadReceipt {
                // An empty file is size 0 without a fileId: nothing to fetch. Size 0 WITH a fileId is the older "size unknown"
                // shape and goes to the bridge. A null size is unknown, not empty, and fails below without a fileId.
        if (fileMeta.fileId == null && fileMeta.size?.toLongOrNull() == 0L) return writeEmptyDownload(destination, targetMtimeMillis).naming(fileMeta)
        val bucket = fileMeta.bucket ?: throw ProviderException("File has no bucket: $remotePath")
        val fileId = fileMeta.fileId ?: throw ProviderException("File has no fileId: $remotePath")

                // The server stores encryptVersion as a free string; the SDK, desktop and web clients all use AES-256-CTR and
                // define only `03-aes`. Null (very old records) means `03-aes`. Anything else must throw rather than decrypt to
                // garbage.
        val version = fileMeta.encryptVersion ?: "03-aes"
        if (version != "03-aes") {
            throw ProviderException(
                "Unsupported encryptVersion '$version' for $remotePath. " +
                    "This Universal Drive build only decrypts files written with the standard '03-aes' format. " +
                    "If you have legacy files that need to be read, file an issue with this version string.",
            )
        }

                // The retry re-resolves the URL and rebuilds the cipher per attempt: OVH presigned URLs expire (about 15 min) and
                // a Cipher is single-use. iv and fileKey derive from the stored index, so each attempt has the same cipher state,
                // and the destination is truncated, dropping a partial attempt. The declared size goes along so a short stored
                // object is refused before a byte is read; null or 0 is unknown.
        val expected = fileMeta.size?.toLongOrNull()
        val downloaded =
            try {
                retryShardCommit {
                    val bridgeInfo =
                        try {
                            api.getBridgeFileInfo(bucket, fileId)
                        } catch (e: InternxtApiException) {
                                                        // Drive metadata resolved, so a bridge 404 means a listed item without a stored object: its
                                                        // own quarantine, told apart from a missing drive item.
                            if (isBucketEntryNotFound(e)) throw remoteObjectMissingFailure(e)
                            throw e
                        }
                                        // A non-hex index can never decrypt: quarantine instead of retrying on every poll.
                    val indexBytes =
                        try {
                            InternxtCrypto.hexToBytes(bridgeInfo.index)
                        } catch (e: IllegalArgumentException) {
                            throw UnsupportedRemoteObjectDownloadException(
                                "Internxt bridge info for $remotePath carries a malformed encryption index: ${e.message}",
                                reason = "its encryption index is malformed",
                                cause = e,
                            )
                        }
                                        // 32 bytes are needed (16 of them the iv); any other length is quarantined like a malformed one.
                    if (indexBytes.size != 32) {
                        throw UnsupportedRemoteObjectDownloadException(
                            "Internxt bridge info for $remotePath carries a ${indexBytes.size}-byte encryption index, not 32 bytes",
                            reason = "its encryption index is malformed",
                        )
                    }
                    val iv = indexBytes.copyOfRange(0, 16)

                    val creds = authService.getValidCredentials()
                    val seed = seedFor(creds.mnemonic)
                    val bucketKey = crypto.deriveBucketKey(seed, bucket)
                    val fileKey = crypto.deriveFileKey(bucketKey, indexBytes)

                                        // Reading only the first of several shards decrypts a truncated file, whose length mismatch is
                                        // retriable and repeats for ever: fail permanently before any download.
                    val usableShards = bridgeInfo.shards.filter { it.url.isNotBlank() }
                    if (usableShards.size > 1) {
                        throw UnsupportedRemoteObjectDownloadException(
                            "multi-shard Internxt files are not supported (${usableShards.size} shards): $remotePath",
                            reason = "it is stored in several parts, which this client cannot read",
                        )
                    }
                    val downloadUrl =
                        usableShards.firstOrNull()?.url
                            ?: throw ProviderException("No download URL in bridge info for $remotePath")

                                        // A hash shape this client cannot check is read without the ciphertext check only if allowed.
                    val checkable = shardHashCheck(fileId, remotePath, usableShards.first().hash)
                    val cipher = crypto.createContentDecryptCipher(fileKey, iv)
                    val traceProgress = FileEvents.progress(FileEvents.Phase.DOWNLOAD_PROGRESS, remotePath, expected)
                    refusalLogged(fileId, remotePath, checkable) {
                        api.downloadFileStreaming(
                            downloadUrl,
                            cipher,
                            destination,
                            expectedSize = expected,
                            expectedShardHash = checkable,
                            targetMtimeMillis = targetMtimeMillis,
                            onProgress = traceProgress,
                            resume = expected?.takeIf { it > 0L }?.let { ResumeIdentity(fileMeta.uuid, "object=$fileId|index=${bridgeInfo.index}|hash=${usableShards.first().hash}", it) },
                        )
                    }
                }
            } catch (e: RemoteIncompleteDownloadException) {
                                // Quarantines the row. DEBUG only: the caller owns the WARN, once per object, as this provider does not
                                // know whether it is the first refusal.
                log.debug("download of {} refused: {}", remotePath, e.message)
                throw e
            }
                // Backstop: downloadFileStreaming already refuses a wrong length while staging. This catches a decrypt whose
                // plaintext length differs: remove the partial copy and fail permanently, so hydration never trusts it.
                // Skipped when the declared size is unknown.
        if (expected != null && expected > 0L && downloaded.bytesWritten != expected) {
            withContext(Dispatchers.IO) {
                Files.deleteIfExists(destination)
            }
            log.debug(
                "download of {} is incomplete: got {} of {} bytes; removed the partial copy",
                remotePath,
                downloaded.bytesWritten,
                expected,
            )
            throw RemoteIncompleteDownloadException(
                "Incomplete download of $remotePath: got ${downloaded.bytesWritten} of $expected bytes",
                storedBytes = downloaded.bytesWritten,
                declaredBytes = expected,
            )
        }
        return DownloadReceipt(
            bytesWritten = downloaded.bytesWritten,
            plaintextSha256 = downloaded.plaintextSha256,
            stagedSize = downloaded.stagedSize,
            stagedMtimeMillis = downloaded.stagedMtimeMillis,
            mtimeAppliedBeforePlacement = downloaded.mtimeAppliedBeforePlacement,
        ).naming(fileMeta)
    }

        // The receipt names the version [fileMeta] had when the read began, whatever the file was listed as: its stored
        // object, and the write token and time a listing of the same metadata builds.
    private fun DownloadReceipt.naming(fileMeta: InternxtFile): DownloadReceipt =
        copy(contentId = internxtContentId(fileMeta), itemHash = internxtVersionToken(fileMeta), itemModified = fileMeta.modificationInstant)

        // WARN once per object and run (a pin retries, later reports go to DEBUG). Bounded so the set cannot grow without
        // limit; reaching the bound is logged once. Size check and add run under one lock.
    private val shardHashReported = HashSet<String>()
    private var shardHashCapReported = false

    @Volatile internal var shardHashReportCap: Int = MAX_SHARD_HASH_REPORTS

    @Volatile internal var collisionCompareMaxBytes: Long = COLLISION_COMPARE_MAX_BYTES

    private fun firstShardHashReport(key: String): Boolean {
        var capReachedNow = false
        val first =
            synchronized(shardHashReported) {
                when {
                    key in shardHashReported -> false
                    shardHashReported.size < shardHashReportCap -> shardHashReported.add(key)
                    else -> {
                        capReachedNow = !shardHashCapReported
                        shardHashCapReported = true
                        false
                    }
                }
            }
        if (capReachedNow) {
            log.warn(
                "Internxt shard hash reports reached {} objects in this run; reports of further objects are logged at DEBUG only",
                shardHashReportCap,
            )
        }
        return first
    }

        // A shape this client cannot check is refused: the content is AES-CTR with no MAC, so the recorded hash is the only
        // integrity, and whoever controls the shard host or the path to it could flip chosen plaintext bits unseen. Only
        // `allow_unverified_shard_hash = true` reads such an object, reported once (null returned).
    private fun shardHashCheck(
        fileId: String,
        remotePath: String,
        recorded: String,
    ): ShardHashExpectation.Checkable? =
        when (val parsed = ShardHashExpectation.parse(recorded)) {
            is ShardHashExpectation.Checkable -> parsed
            is ShardHashExpectation.Unrecognised -> {
                if (!config.allowUnverifiedShardHash) {
                    warnShardHashRefused(fileId, remotePath, parsed)
                    throw RemoteContentRefusedDownloadException(
                        "Internxt shard hash of $remotePath has a shape this client cannot check (${parsed.description}); " +
                            "refusing to read the content without the integrity check",
                        reason = "its shard hash cannot be checked",
                    )
                }
                warnShardHashUnverified(fileId, remotePath, parsed)
                null
            }
        }

    private fun warnShardHashRefused(
        fileId: String,
        remotePath: String,
        recorded: ShardHashExpectation.Unrecognised,
    ) {
        val message =
            "download of {} refused: its recorded shard hash has a shape this client cannot check ({}); " +
                "known shapes: 40 hex = RIPEMD-160(SHA-256), 64 hex = SHA-256. " +
                "Set allow_unverified_shard_hash = true in the profile to read such objects without the integrity check"
        if (firstShardHashReport("refused-shape:$fileId")) {
            log.warn(message, LogPath.of(remotePath), recorded.description)
        } else {
            log.debug(message, remotePath, recorded.description)
        }
    }

    private fun warnShardHashUnverified(
        fileId: String,
        remotePath: String,
        recorded: ShardHashExpectation.Unrecognised,
    ) {
        val message =
            "Internxt shard hash of {} has a shape this client cannot check ({}); " +
                "its ciphertext is read WITHOUT the integrity check (allow_unverified_shard_hash is set; " +
                "known shapes: 40 hex = RIPEMD-160(SHA-256), 64 hex = SHA-256)"
        if (firstShardHashReport("unverified:$fileId")) {
            log.warn(message, LogPath.of(remotePath), recorded.description)
        } else {
            log.debug(message, remotePath, recorded.description)
        }
    }

        // The mount logs nothing for a content refusal, so log it here. A refusal that compared nothing (the https guard) is
        // logged with its own reason, never as a hash mismatch.
    private suspend fun <T> refusalLogged(
        fileId: String,
        remotePath: String,
        checked: ShardHashExpectation.Checkable?,
        download: suspend () -> T,
    ): T =
        try {
            download()
        } catch (e: RemoteContentRefusedDownloadException) {
            if (checked != null && e.reason.endsWith(" mismatch")) logShardHashRefusal(fileId, remotePath, checked) else logRefusalReason(fileId, remotePath, e)
            throw e
        }

        // The WARN names the path through LogPath; the clear path stays at DEBUG.
    private fun logRefusalReason(fileId: String, remotePath: String, e: RemoteContentRefusedDownloadException) {
        val message = "download of {} refused: {}"
        if (firstShardHashReport("refused:$fileId:${e.reason}")) log.warn(message, LogPath.of(remotePath), e.reason) else log.debug(message, remotePath, e.reason)
    }

    private fun logShardHashRefusal(
        fileId: String,
        remotePath: String,
        recorded: ShardHashExpectation.Checkable,
    ) {
        val message = "download of {} refused: recorded shard hash ({}) did not match the downloaded ciphertext ({}); content discarded"
        if (firstShardHashReport("refused:$fileId")) {
            log.warn(message, LogPath.of(remotePath), recorded.description, recorded.algorithm)
        } else {
            log.debug(message, remotePath, recorded.description, recorded.algorithm)
        }
    }

        // Retries the upload stages startUpload, PUT shard and finishUpload without re-encrypting. At provider scope so
        // indexBytes, iv, fileKey, hash and ciphertext stay the same across attempts (IV pinning). Retries IOException, 429
        // and 500/502/503/504, at most 3 attempts; other statuses are final, except that a reconciled MissingUploadsError
        // may restart one Bridge session.
    @Suppress("ThrowsCount") // Separate terminal exits preserve each retryable transport failure's original type.
    private suspend fun <T> retryShardCommit(
        onMissingUploadSession: suspend () -> Unit = {},
        op: suspend () -> T,
    ): T {
        val maxAttempts = 3
        var attempt = 0
        var restartedMissingSession = false
        while (true) {
            try {
                return op()
            } catch (e: MissingUploadSessionException) {
                if (restartedMissingSession) throw e
                restartedMissingSession = true
                onMissingUploadSession()
            } catch (e: InternxtApiException) {
                attempt++
                val transient = e.statusCode in setOf(429, 500, 502, 503, 504)
                if (!transient || attempt >= maxAttempts) throw e
                                // The host's Retry-After, else exponential, within the floor and cap of the API service's ladders.
                val backoffMs =
                    org.krost.unidrive.http.throttleWaitMs(
                        e.retryAfterMs,
                        1_000L shl (attempt - 1),
                        InternxtApiService.MIN_THROTTLE_WAIT_MS,
                        InternxtApiService.MAX_THROTTLE_WAIT_MS,
                    )
                log.warn(
                    "shard-commit attempt {}/{} hit status {}, sleeping {}ms before retry",
                    attempt,
                    maxAttempts,
                    e.statusCode,
                    backoffMs,
                )
                kotlinx.coroutines.delay(backoffMs)
            } catch (e: InternxtDownloadBudgetExhaustedException) {
                                // A download that used up its whole time budget would use it up again from byte 0.
                LogPath.warn(
                    log,
                    "shard-commit attempt {}/{} not repeated: {}: {}",
                    attempt + 1,
                    maxAttempts,
                    e.nameAndStatus(),
                    LogPath.atDebug(e.message),
                )
                throw e
            } catch (e: java.io.IOException) {
                attempt++
                if (attempt >= maxAttempts) throw e
                val backoffMs = (1_000L shl (attempt - 1)).coerceAtMost(60_000L)
                LogPath.warn(
                    log,
                    "shard-commit attempt {}/{} hit IOException ({}: {}), sleeping {}ms before retry",
                    attempt,
                    maxAttempts,
                    e.nameAndStatus(),
                    LogPath.atDebug(e.message),
                    backoffMs,
                )
                kotlinx.coroutines.delay(backoffMs)
            }
        }
    }

        // The bridge answers 404 `{"error":"Bucket entry … not found"}` for a hard-deleted record; no retry recovers it.
        // The literal text is matched too, so another 404 does not quarantine a transient miss.
    private fun isBucketEntryNotFound(e: InternxtApiException): Boolean {
        if (e.statusCode != 404) return false
        val msg = e.message ?: return false
        return msg.contains("Bucket entry") && msg.contains("not found")
    }

        // The permanent failure the engine catches; the cause keeps the bridge or metadata diagnostic.
    private fun permanentDownloadFailure(
        remotePath: String,
        cause: InternxtApiException,
    ): PermanentDownloadFailureException =
        PermanentDownloadFailureException(
            "Internxt bucket entry for $remotePath is permanently gone (404). " +
                "Quarantining the row; a fresh delta event clears it. Cause: ${cause.message}",
            cause = cause,
            requestId = cause.requestId,
        )

    private fun remoteObjectMissingFailure(cause: InternxtApiException): RemoteObjectMissingDownloadException =
        RemoteObjectMissingDownloadException(
            "remote_object_missing: Internxt still lists this file, but its encrypted bridge object is absent; " +
                "the local file is preserved and this download is quarantined until the remote item changes.",
            cause = cause,
            requestId = cause.requestId,
        )

        // Keep-overwritten: renames the file to `<name>.unidrive-prev-<utcStamp>` so the following createFile does not drop
        // the prior bytes, trying counter suffixes on 409 (two replaces within a second). False on any failure, and the
        // caller then falls through to the destructive `replaceFile` rather than stranding the local edit.
    private suspend fun tryKeepOverwrittenRename(
        existingRemoteId: String,
        plainName: String,
    ): Boolean {
        val now = java.time.Instant.now()
        val meta =
            try {
                api.getFileMeta(existingRemoteId)
            } catch (e: Exception) {
                LogPath.warn(
                    log,
                    "keep_overwritten: getFileMeta({}) failed ({}: {}); falling through to destructive replace",
                    existingRemoteId,
                    e.nameAndStatus(),
                    LogPath.atDebug(e.message),
                )
                return false
            }
        val srcPlainName = meta.plainName ?: plainName
        val type = meta.type
        for (counter in 1..MAX_KEEP_OVERWRITTEN_RETRIES) {
            val archiveName = keepOverwrittenArchiveName(srcPlainName, now, counter, type, strict = config.strictNames)
            try {
                api.renameFile(existingRemoteId, plainName = archiveName, type = type)
                return true
            } catch (e: InternxtApiException) {
                if (e.statusCode == 409 && counter < MAX_KEEP_OVERWRITTEN_RETRIES) {
                                        // Another replace of the same file landed in the same second.
                    continue
                }
                log.warn("keep_overwritten: rename of {} to '{}' failed ({}); falling through to destructive replace", existingRemoteId, LogPath.of(archiveName), e.javaClass.simpleName)
                log.debug("keep_overwritten: rename of {} to '{}' failed ({}); falling through to destructive replace", existingRemoteId, archiveName, "${e.statusCode} ${e.message ?: ""}")
                return false
            } catch (e: Exception) {
                log.warn("keep_overwritten: rename of {} to '{}' failed ({}); falling through to destructive replace", existingRemoteId, LogPath.of(archiveName), e.javaClass.simpleName)
                log.debug("keep_overwritten: rename of {} to '{}' failed ({}); falling through to destructive replace", existingRemoteId, archiveName, e.message ?: e.javaClass.simpleName)
                return false
            }
        }
        log.warn(
            "keep_overwritten: rename of {} hit {} consecutive 409 collisions; falling through to destructive replace",
            existingRemoteId,
            MAX_KEEP_OVERWRITTEN_RETRIES,
        )
        return false
    }

        // No token (a new file, or a caller without one) means no check.
    private suspend fun checkWriteToken(
        existingRemoteId: String?,
        ifMatchETag: String?,
        remotePath: String,
    ) {
        if (existingRemoteId == null || ifMatchETag == null) return
        compareWriteToken(api.getFileMeta(existingRemoteId), ifMatchETag, remotePath)
    }

    private fun compareWriteToken(
        current: InternxtFile,
        ifMatchETag: String?,
        remotePath: String,
    ) {
        if (ifMatchETag != null && !sameWriteToken(internxtVersionToken(current), ifMatchETag)) {
            throw RemoteConflictException("Internxt item changed before replace: $remotePath")
        }
    }

        // The early check of a replace. A replace keys on the uuid alone, so a file of a tree of its own (see
        // [outsideDriveFolders]) would be overwritten wherever the upload path resolves: refused before anything is
        // encrypted or sent. One meta read serves both checks; a file the server no longer has is left to the replace,
        // unless a token asked for the read.
    private suspend fun checkReplaceTarget(
        existingRemoteId: String?,
        ifMatchETag: String?,
        remotePath: String,
    ) {
        if (existingRemoteId == null) return
        val current =
            try {
                api.getFileMeta(existingRemoteId)
            } catch (e: InternxtApiException) {
                if (ifMatchETag == null && e.statusCode in PERMANENT_ABSENCE_STATUSES) return
                throw e
            }
        compareWriteToken(current, ifMatchETag, remotePath)
        val refusal = replaceRefusal(current.folderUuid, remotePath) ?: return
        throw org.krost.unidrive.PermanentUploadFailureException(refusal)
    }

        // Why a replace in [folderUuid] is refused, null if it is not.
    private suspend fun replaceRefusal(
        folderUuid: String?,
        remotePath: String,
    ): String? =
        when {
            folderUuid != null && folderUuid in backupDevices -> backupRefusal(remotePath)
            !isOutsideDrive(folderUuid) -> null
            inBackupFolder(folderUuid) -> backupRefusal(remotePath)
            else -> outsideDriveRefusal(remotePath)
        }

    private fun outsideDriveRefusal(remotePath: String) = "Not part of the drive (a tree of its own, such as a device backup); not written to: $remotePath"

    private fun inBackupFolder(folderUuid: String?) = folderUuid != null && folderUuid in backupFolders

    private fun inBackupTree(folderUuid: String?) = folderUuid != null && (folderUuid in backupDevices || folderUuid in backupFolders)

    private fun backupRefusal(remotePath: String) = "Part of a backup device's tree, which only the desktop app's backups write; not written to: $remotePath"

        // The effective parallelism for status; the daemon flag's override is re-bounded here too.
    override fun multipartUploadConcurrency(): Int? = effectiveUploadConcurrency

    override fun overrideUploadConcurrency(
        concurrency: Int,
    ): Boolean {
        require(concurrency in 1..InternxtConfig.MAX_UPLOAD_CONCURRENCY) {
            "upload concurrency $concurrency is out of range 1..${InternxtConfig.MAX_UPLOAD_CONCURRENCY}"
        }
        concurrencyOverride = concurrency
        return true
    }

        // A request the server refuses as such (400, 413, 415, 422) is refused again with the same bytes: it becomes a
        // PermanentUploadFailureException, so the hydration queue does not retry it. A 402 is the plan's refusal (the free
        // plan refuses empty files) and becomes PlanLimitException. Everything else (5xx, 408, 409, 429, auth, network)
        // stays retryable; MissingUploadsError without a landed entry is refused at commit time below.
    override suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem = upload(tombstoneStore.sourceOrDiscard(localPath), remotePath, existingRemoteId, ifMatchETag, onProgress)

        // A source without a resume key gets a one-off tombstone key, which the GC drops once it outlives the upload.
    override suspend fun upload(
        source: org.krost.unidrive.UploadSource,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem {
        refuseIncompatibleName(remotePath)
        val tombKey = source.resumeKey ?: org.krost.unidrive.FrozenNames.INTERNXT_STREAM_KEY_PREFIX + java.util.UUID.randomUUID()
                // The encrypt pass is the one read of the source; its plaintext SHA-256 goes to the engine on the result, which
                // would otherwise read the file again.
        val sourceSha256 = java.util.concurrent.atomic.AtomicReference<String?>(null)
                // Registered before tombstone GC, dropped when the attempt ends, so GC never judges this upload's sidecar.
        val pathHash = UploadTombstoneStore.pathHash(tombKey)
        inFlightUploadHashes.add(pathHash)
        try {
            return try {
                val item = restartingColdOnce { uploadUnclassified(source, tombKey, remotePath, existingRemoteId, ifMatchETag, onProgress, sourceSha256) }
                sourceSha256.get()?.let { item.copy(sentSha256 = it) } ?: item
            } catch (e: InternxtApiException) {
                if (isParentFolderNotFound(e)) refuseOrRetryAfterParentNotFound(e, remotePath, folderCache, authService.getValidCredentials().rootFolderId, ::resolveFolderAfresh)
                if (isMaxSpaceUsed(e)) {
                    throw maxSpaceRefusal(
                        source.length,
                        remotePath,
                        e,
                    ) { api.getQuota() }
                }
                if (e.statusCode == PLAN_LIMIT_STATUS) {
                    throw org.krost.unidrive.PlanLimitException(
                        "Internxt refused the upload of $remotePath (${e.statusCode}): ${e.message}",
                        detail = serverSentence(e.message),
                        cause = e,
                        requestId = e.requestId,
                    )
                }
                if (e.statusCode !in PERMANENT_UPLOAD_STATUS) throw e
                throw org.krost.unidrive.PermanentUploadFailureException(
                    "Internxt refused the upload of $remotePath (${e.statusCode}): ${e.message}",
                    cause = e,
                    requestId = e.requestId,
                )
            }
        } finally {
            if (source.resumeKey == null) withContext(NonCancellable + Dispatchers.IO) { runCatching { tombstoneStore.discard(pathHash) } }
            inFlightUploadHashes.remove(pathHash)
        }
    }

        // With `internxt_strict_names`, a name the official clients would not accept is refused before any request.
    override fun newNameIssue(path: String): String? =
        if (config.strictNames) InternxtNameRules.pathIssue(path)?.let(InternxtNameRules::refusalReason) else null

        // The whole path is checked, so the children of a folder the clients would skip are hidden with it.
    override fun existingNameIssue(path: String): String? = newNameIssue(path)

    override val strictNameMode: Boolean? get() = config.strictNames

    private fun refuseIncompatibleName(path: String) {
        val reason = newNameIssue(path) ?: return
        throw org.krost.unidrive.NameRefusedException(
            "Refused before any request: $path is not a name the official Internxt clients accept ($reason)",
            reason = reason,
        )
    }

    private suspend fun uploadUnclassified(
        upSource: org.krost.unidrive.UploadSource,
        tombKey: String,
        remotePath: String,
        existingRemoteId: String?,
                // Internxt has no If-Match-style conditional PUT: replace-in-place keys on the file uuid. The token
                // ([internxtVersionToken]) is compared with fresh metadata before anything is sent and again before the replace.
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
                // Set to the plaintext SHA-256 when this call's encrypt pass read the whole source (not on a resume that reuses
                // the ciphertext).
        sourceSha256: java.util.concurrent.atomic.AtomicReference<String?>,
    ): CloudItem {
        val segments = pathSegments(remotePath)
        if (segments.isEmpty()) throw ProviderException("Cannot upload to root")
                // A stale token is refused before encrypting and sending; the late check below only narrows the window.
        checkReplaceTarget(existingRemoteId, ifMatchETag.takeUnless { tombstoneStore.archivedPriorBefore(tombKey, existingRemoteId) }, remotePath)

        val fileName = segments.last()
        val (plainName, ext) = splitLeaf(fileName)
        val parentPath = "/" + segments.dropLast(1).joinToString("/")

                // Sweeps stale tombstones once per interval; the in-flight hashes keep it off the uploads running now.
        withContext(Dispatchers.IO) { tombstoneStore.gcIfDue(InternxtConfig.RESUME_TTL_MS, inFlightUploadHashes) }

        val pathHashStr = UploadTombstoneStore.pathHash(tombKey)
        val tempFile = tombstoneStore.ciphertextPath(pathHashStr)

                // 1. Size and mtime; a vanished source takes any prior record for the path with it. The whole-file content
                // fingerprint, read below only where a record is resumed or pinned, keeps a same-mtime-same-size rewrite from
                // riding a resume.
        val (fileSize, localMtime) = tombstoneStore.readOrDiscard(pathHashStr) { upSource.length to java.time.Instant.ofEpochMilli(upSource.modifiedMillis) }
        onProgress?.invoke(0L, fileSize)

                // An empty file has no bucket entry: the drive API refuses a fileId for size 0 (and requires one above), on create
                // and replace alike (drive-server's ValidateFileIdWithSize), so the bridge flow must not run.
        if (fileSize == 0L) {
            if (!tombstoneStore.archivedPriorBefore(tombKey, existingRemoteId)) withContext(Dispatchers.IO) { tombstoneStore.discard(pathHashStr) } // an archive's marker is all an empty file resumes
            val empty = uploadEmpty(segments, parentPath, existingRemoteId, ifMatchETag, remotePath, localMtime, tombKey)
            onProgress?.invoke(0L, 0L)
            return empty
        }

                // Resume hook. A tomb that still matches the call shape lets us reuse indexBytes, ciphertext, hash, shardUuid and
                // putUrl as far as safe. A mismatch (mtime, size, existingRemoteId, fingerprint, RESUME_TTL_MS) discards the
                // sidecar and the .enc and restarts cold with fresh indexBytes.
                //
                // The sidecar is keyed by the local path alone and its ciphertext is encrypted under the key of the account that
                // wrote it, so the bucket must match: otherwise the file would finish into another account's bucket as ciphertext
                // it cannot read. Folder and name are not compared: the commit takes the call's own, so a rename loses nothing.
        val creds = authService.getValidCredentials()
        val bucket =
            creds.bucket.ifEmpty {
                throw ProviderException("No bucket in credentials — re-authenticate with 'unidrive auth --provider internxt'")
            }
        val existingTomb =
            withContext(Dispatchers.IO) { tombstoneStore.read(pathHashStr) }
                // The small-file path (InternxtSmallUpload.kt): a cold start of a file the single PUT takes.
        val smallSize = fileSize <= minOf(smallUploadMaxBytes, config.uploadCutoffMb.toLong() * 1_024L * 1_024L)
        val localMtimeMillis = localMtime.toEpochMilli()
        val nowMillis = System.currentTimeMillis()
                // Cheap fields first: a record that fails them, or pins no fingerprint (a cold pass stopped before it ended), is
                // discarded below without reading the file.
        val resumeEligible =
            existingTomb != null &&
                existingTomb.localPath == tombKey &&
                existingTomb.localMtimeMillis == localMtimeMillis &&
                existingTomb.localSize == fileSize &&
                existingTomb.existingRemoteId == existingRemoteId &&
                existingTomb.bucket == bucket &&
                existingTomb.contentFingerprintHex != null &&
                (nowMillis - existingTomb.startedAtMillis) <= InternxtConfig.RESUME_TTL_MS
                // A cold start reads nothing here: the encrypt pass hashes every byte anyway and the record takes that value. Only
                // a resumable record needs the fingerprint before the pass, to tell that the bytes under the pinned keystream are
                // the same.
        val contentFingerprint = if (resumeEligible) tombstoneStore.contentFingerprintOrDiscard(upSource, pathHashStr) else null
                // mtime and size do not prove content identity (writers can restore mtime), so a fingerprint mismatch forces fresh
                // indexBytes: the pinned CTR keystream is never applied to different plaintext.
        val contentDrifted = resumeEligible && existingTomb.contentFingerprintHex != contentFingerprint
        val resumeOk = resumeEligible && !contentDrifted
        var tomb: UploadTombstone?
        if (existingTomb != null && !resumeOk) {
            LogPath.info(log,
                "discarding stale upload tombstone for {} ({})",
                LogPath.hashed(tombKey),
                if (contentDrifted) {
                    "content-fingerprint drift"
                } else {
                    "mtime/size/existingRemoteId/bucket drift, no pinned fingerprint or TTL exceeded"
                },
            )
            withContext(Dispatchers.IO) { tombstoneStore.discard(pathHashStr) }
            tomb = null
        } else {
            tomb = existingTomb
        }

                // Beyond ENCRYPTING the prior ciphertext may already be on the storage backend. If the pinned .enc cannot be
                // byte-validated (missing, or other bytes than the record's), falling through would re-encrypt the current bytes
                // under the pinned keystream, a second use of the same (key, IV) if content changed. Discard and restart with
                // fresh indexBytes. At ENCRYPTING no shard was ever started, so a re-encrypt is first use. A small upload's
                // finished record sends nothing again. At PUT_DONE only the size is checked here; the hash is checked where a
                // lost session PUTs the shard again.
        val resumedAtPutDone = tomb?.takeIf { it.stage == UploadTombstone.Stage.PUT_DONE && it.multipart == null }
        if (tomb != null && tomb.stage != UploadTombstone.Stage.ENCRYPTING && !tomb.finishedWithoutCiphertext()) {
            val record = tomb
            if (!withContext(Dispatchers.IO) { record.vouchesFor(tempFile, hash = resumedAtPutDone == null) }) {
                LogPath.info(log,
                    "discarding upload tombstone for {} (re-encrypt required at stage {} with unverifiable .enc — " +
                        "backend may hold prior ciphertext; rotating indexBytes)",
                    LogPath.hashed(tombKey),
                    tomb.stage,
                )
                withContext(Dispatchers.IO) { tombstoneStore.discard(pathHashStr) }
                tomb = null
            }
        }

                // An index that is not 32 bytes of hex would fail the upload on every retry: discard and restart cold.
        if (tomb != null && runCatching { InternxtCrypto.hexToBytes(tomb.indexBytesHex) }.getOrNull()?.size != 32) {
            log.warn("discarding upload tombstone for {} (malformed or short index bytes; rotating indexBytes)", LogPath.of(tombKey))
            log.debug("discarding upload tombstone for {} (malformed or short index bytes; rotating indexBytes)", tombKey)
            withContext(Dispatchers.IO) { tombstoneStore.discard(pathHashStr) }
            tomb = null
        }
                // The record that owes its hash where its staged file is read again: the one resumed at PUT_DONE, if still in use.
        val hashWhereRead = resumedAtPutDone?.takeIf { tomb === it }
        val smallFast = tomb == null && smallSize

                // 2. indexBytes: resumed from the tombstone when present (the server-stored hex MUST match the bytes the
                //    ciphertext was encrypted under, or downloads decrypt to garbage), else fresh random.
        val indexBytes =
            tomb?.let { InternxtCrypto.hexToBytes(it.indexBytesHex) }
                ?: ByteArray(32).also { secureRandom.nextBytes(it) }
        val iv = indexBytes.copyOfRange(0, 16)
        val indexHex = HexFormat.of().formatHex(indexBytes)

        val parentUuid = resolveUploadParent(parentPath, remotePath)

        val seed = seedFor(creds.mnemonic)
        val bucketKey = crypto.deriveBucketKey(seed, bucket)
        val fileKey = crypto.deriveFileKey(bucketKey, indexBytes)

                // A resume keeps the ORIGINAL start instant for commitWithRetry, so the 409-reconcile window floors below the
                // original finishUpload; pinned to "now" it could miss the prior commit.
        val uploadStartedAtMillis = tomb?.startedAtMillis ?: nowMillis
        val uploadStartedAt = Instant.ofEpochMilli(uploadStartedAtMillis)

                // Persisted BEFORE the ciphertext is touched. A cold record pins no fingerprint until its encrypt pass ends, so a
                // kill mid-encrypt leaves one the next attempt discards and restarts with fresh indexBytes. A record that had its
                // fingerprint resumes with the same indexBytes and re-encrypts to the same temp path.
        var currentTomb =
            tomb ?: UploadTombstone(
                localPath = tombKey,
                localMtimeMillis = localMtimeMillis,
                localSize = fileSize,
                bucket = bucket,
                folderUuid = parentUuid,
                plainName = plainName,
                ext = ext,
                indexBytesHex = indexHex,
                existingRemoteId = existingRemoteId,
                contentFingerprintHex = contentFingerprint,
                stage = UploadTombstone.Stage.ENCRYPTING,
                startedAtMillis = uploadStartedAtMillis,
                tombstoneWrittenAtMillis = nowMillis,
            )
        if (tomb == null && !smallFast) {
            withContext(Dispatchers.IO) { tombstoneStore.write(pathHashStr, currentTomb) }
        }

                // Encrypts to the deterministic .enc file. Skipped on a resume from PUT_PENDING or later: ciphertext, hash and size
                // are pinned (a mismatching .enc was discarded above).
        val needsEncrypt =
            !smallFast && !currentTomb.finishedWithoutCiphertext() && (currentTomb.stage == UploadTombstone.Stage.ENCRYPTING ||
                currentTomb.encryptedSize == null ||
                currentTomb.hashHex == null ||
                !withContext(Dispatchers.IO) { Files.exists(tempFile) } ||
                withContext(Dispatchers.IO) { Files.size(tempFile) } != currentTomb.encryptedSize)
        val encryptedSize: Long
        val hashHex: String
        var encryptedPlainSha256: String? = null // the plaintext hash of the pass that ran, null when the ciphertext was resumed
        if (needsEncrypt) {
            ensureStagingSpace(tempFile, fileSize, remotePath, usableSpaceOf, log)
            val encryptStarted = System.nanoTime()
                        // A fresh Cipher per pass; fileKey and iv are those the tombstone pinned (IV pinning).
            val encCipher = crypto.createContentEncryptCipher(fileKey, iv)
            val digest = java.security.MessageDigest.getInstance("SHA-256")
            val plainDigest = java.security.MessageDigest.getInstance("SHA-256")
            try {
                withContext(Dispatchers.IO) {
                    Files.createDirectories(tempFile.parent)
                    java.security.DigestInputStream(withLocalIoRetry { upSource.open(0) }, plainDigest).use { source ->
                        Files.newOutputStream(tempFile).use { out -> encryptToStaging(source, encCipher, out, digest) }
                    }
                }
                encryptedSize = withContext(Dispatchers.IO) { Files.size(tempFile) }
                hashHex = HexFormat.of().formatHex(digest.digest())
                val plainSha256 = HexFormat.of().formatHex(plainDigest.digest())
                                // A stream cipher: the ciphertext is as long as the bytes read. A source that changed length since it was
                                // sized would be stored with a length other than the declared one and every download refused as incomplete,
                                // so nothing is sent; the next attempt reads it afresh.
                if (encryptedSize != fileSize) {
                    withContext(Dispatchers.IO) {
                        runCatching { Files.deleteIfExists(tempFile) }
                        tombstoneStore.discard(pathHashStr)
                    }
                    throw ProviderException(
                        "$remotePath changed while it was being read for upload ($fileSize bytes when sized, $encryptedSize read); will be retried",
                    )
                }
                sourceSha256.set(plainSha256)
                encryptedPlainSha256 = plainSha256
                val elapsed = (System.nanoTime() - encryptStarted) / 1_000_000
                FileEvents.event(FileEvents.Phase.SOURCE_READ, remotePath, bytes = encryptedSize, ms = elapsed,
                    extra = listOf("via" to "encrypt"))
                FileEvents.event(FileEvents.Phase.ENCRYPT_DONE, remotePath, bytes = encryptedSize, ms = elapsed)
            } catch (e: java.nio.file.NoSuchFileException) {
                FileEvents.event(FileEvents.Phase.ENCRYPT_FAILED, remotePath, ms = (System.nanoTime() - encryptStarted) / 1_000_000,
                    extra = listOf("error" to e.javaClass.simpleName))
                                // The local file vanished after it was sized.
                withContext(Dispatchers.IO) { tombstoneStore.discard(pathHashStr) }
                throw e
            } catch (e: Exception) {
                FileEvents.event(FileEvents.Phase.ENCRYPT_FAILED, remotePath, ms = (System.nanoTime() - encryptStarted) / 1_000_000,
                    extra = listOf("error" to e.javaClass.simpleName))
                                // The tombstone stays for a resume; a partial .enc is re-encrypted by the size mismatch.
                throw e
            }
                        // The record pins the hash of the bytes this pass read, whether or not it had a value before.
            currentTomb = currentTomb.copy(
                stage = UploadTombstone.Stage.PUT_PENDING,
                encryptedSize = encryptedSize,
                hashHex = hashHex,
                contentFingerprintHex = encryptedPlainSha256 ?: currentTomb.contentFingerprintHex,
                tombstoneWrittenAtMillis = System.currentTimeMillis(),
            )
            withContext(Dispatchers.IO) { tombstoneStore.write(pathHashStr, currentTomb) }
        } else {
            encryptedSize = currentTomb.encryptedSize ?: fileSize // null on the small path only: it learns size and hash with its PUT
            hashHex = currentTomb.hashHex ?: ""
        }

                // A file above the upload cutoff goes out in parts, each with its own presigned URL from one multipart session.
                // A single-part session already in flight (shardUuid on the tombstone) finishes as it started: the cutoff only
                // gates NEW sessions. Both branches read and persist [currentTomb], so the resume rules stay in one place.
        suspend fun singlePartUploadEntry(): org.krost.unidrive.internxt.model.BucketEntry =
            retryShardCommit(
                onMissingUploadSession = {
                                        // A 409 plus a Drive listing without a matching entry proves this Bridge session cannot be finished: keep
                                        // ciphertext and index, forget the shard session, so the one bounded recovery PUTs a fresh shard. That PUT
                                        // reads the staged file again, so a record resumed at PUT_DONE is hashed here.
                    if (currentTomb === hashWhereRead && !withContext(Dispatchers.IO) { currentTomb.vouchesFor(tempFile) }) {
                        LogPath.info(log, "discarding upload tombstone for {} (re-encrypt required: the staged .enc is not the record's where the lost session PUTs the shard again — rotating indexBytes)", LogPath.hashed(tombKey))
                        withContext(Dispatchers.IO) { tombstoneStore.discard(pathHashStr) }
                        throw StagedCiphertextUnusable()
                    }
                    currentTomb =
                        currentTomb.copy(
                            stage = UploadTombstone.Stage.PUT_PENDING,
                            shardUuid = null,
                            bridgePutUrl = null,
                            tombstoneWrittenAtMillis = System.currentTimeMillis(),
                        )
                    withContext(Dispatchers.IO) { tombstoneStore.write(pathHashStr, currentTomb) }
                },
            ) {
                                // A fresh PUT URL when there is none or it is older than URL_TTL_MS. Ciphertext, indexBytes and hash stay
                                // pinned; only the shardUuid changes, and commitWithRetry reconciles by plainName, size and window.
                val urlAgeMs = System.currentTimeMillis() - currentTomb.tombstoneWrittenAtMillis
                val urlExpired = urlAgeMs > InternxtConfig.URL_TTL_MS
                val shardUuid: String
                val putUrl: String
                if (currentTomb.stage == UploadTombstone.Stage.PUT_DONE ||
                    currentTomb.stage == UploadTombstone.Stage.FINISH_DONE
                ) {
                                        // The PUT landed on a prior attempt; finishUpload still needs its shardUuid.
                    shardUuid = currentTomb.shardUuid!!
                    putUrl = currentTomb.bridgePutUrl ?: ""
                } else if (currentTomb.shardUuid == null || currentTomb.bridgePutUrl == null || urlExpired) {
                    val startResp = api.startUpload(bucket, encryptedSize)
                    val descriptor =
                        startResp.uploads.firstOrNull()
                            ?: throw ProviderException("No upload URL returned for $remotePath")
                    putUrl =
                        descriptor.url
                            ?: throw ProviderException("Upload descriptor has no URL for $remotePath")
                    shardUuid = descriptor.uuid
                    currentTomb = currentTomb.copy(
                        shardUuid = shardUuid,
                        bridgePutUrl = putUrl,
                        stage = UploadTombstone.Stage.PUT_PENDING,
                        tombstoneWrittenAtMillis = System.currentTimeMillis(),
                    )
                    withContext(Dispatchers.IO) { tombstoneStore.write(pathHashStr, currentTomb) }
                } else {
                    shardUuid = currentTomb.shardUuid!!
                    putUrl = currentTomb.bridgePutUrl!!
                }

                                // Skipped on a PUT_DONE resume.
                if (currentTomb.stage == UploadTombstone.Stage.ENCRYPTING ||
                    currentTomb.stage == UploadTombstone.Stage.PUT_PENDING
                ) {
                                        // Progress in plaintext bytes, held below the size until the PUT has returned.
                    api.putEncryptedShardFromFile(putUrl, tempFile, encryptedSize, onBytesSent = { sent ->
                        val scaled = if (encryptedSize > 0) (sent.toDouble() / encryptedSize * fileSize).toLong() else 0L
                        onProgress?.invoke(scaled.coerceIn(0L, fileSize - 1), fileSize)
                    })
                    onProgress?.invoke(fileSize, fileSize)
                    currentTomb = currentTomb.copy(
                        stage = UploadTombstone.Stage.PUT_DONE,
                        tombstoneWrittenAtMillis = System.currentTimeMillis(),
                    )
                    withContext(Dispatchers.IO) { tombstoneStore.write(pathHashStr, currentTomb) }
                }

                                // Finish, with 409 reconcile, gives the bridge fileId; skipped where the tombstone already carries it.
                val entry =
                    if (currentTomb.stage == UploadTombstone.Stage.FINISH_DONE && currentTomb.bridgeFileId != null) {
                                                // finishUpload already answered. Finishing the exhausted session again answers 409, with no Drive entry
                                                // yet to reconcile against.
                        org.krost.unidrive.internxt.model.BucketEntry(
                            id = currentTomb.bridgeFileId!!,
                            index = indexHex,
                            bucket = bucket,
                        )
                    } else if (currentTomb.stage == UploadTombstone.Stage.FINISH_DONE) {
                                                // A crash between finishUpload and createFile/replaceFile left a sidecar without a file id: finish
                                                // again; it succeeds or answers a 409 that commitWithRetry resolves by the listing.
                        commitWithRetry(
                            api = api,
                            bucket = bucket,
                            folderUuid = parentUuid,
                            plainName = plainName,
                            ext = ext,
                            fileSize = fileSize,
                            encryptedSize = encryptedSize,
                            indexHex = indexHex,
                            hashHex = hashHex,
                            shardUuid = shardUuid,
                            startedAt = uploadStartedAt,
                        )
                    } else {
                        val e =
                            commitWithRetry(
                                api = api,
                                bucket = bucket,
                                folderUuid = parentUuid,
                                plainName = plainName,
                                ext = ext,
                                fileSize = fileSize,
                                encryptedSize = encryptedSize,
                                indexHex = indexHex,
                                hashHex = hashHex,
                                shardUuid = shardUuid,
                                startedAt = uploadStartedAt,
                            )
                        currentTomb = currentTomb.copy(
                            stage = UploadTombstone.Stage.FINISH_DONE,
                            bridgeFileId = e.id,
                            tombstoneWrittenAtMillis = System.currentTimeMillis(),
                        )
                                                // The commit is done; the sidecar only serves a crash resume. A failed write (Windows: access denied
                                                // on the rename) must not throw: retryShardCommit would rerun the whole Bridge session, and the
                                                // second finish ends the file as refused.
                        try {
                            withContext(Dispatchers.IO) { tombstoneStore.write(pathHashStr, currentTomb) }
                        } catch (ioe: java.io.IOException) {
                            log.warn("could not record the finished commit of {} ({}); continuing, the upload does not depend on it", LogPath.of(remotePath), ioe.javaClass.simpleName)
                            log.debug("could not record the finished commit of {} ({}); continuing, the upload does not depend on it", remotePath, ioe.message ?: ioe.javaClass.simpleName)
                        }
                        e
                    }
                entry
            }

                // The configured chunk size grows where it would exceed the bridge's 10,000-part ceiling.
        fun ceilDivLong(
            a: Long,
            b: Long,
        ): Long = (a + b - 1) / b

        fun multipartChunkBytes(
            encryptedSize: Long,
            configuredChunkBytes: Long,
        ): Long {
            val floorForPartCap = ceilDivLong(encryptedSize, InternxtConfig.MAX_MULTIPART_PARTS.toLong())
            return maxOf(configuredChunkBytes, floorForPartCap)
        }

        fun partSize(
            session: MultipartResume,
            index: Int,
            encryptedSize: Long,
        ): Long = minOf(session.chunkSize, encryptedSize - index.toLong() * session.chunkSize)

        suspend fun multipartUploadEntry(
            remotePath: String,
            bucket: String,
            parentUuid: String,
            plainName: String,
            ext: String?,
            fileSize: Long,
            encryptedSize: Long,
            indexHex: String,
            hashHex: String,
            startedAt: Instant,
        ): org.krost.unidrive.internxt.model.BucketEntry {
            val partProgress = MultipartProgress(fileSize, encryptedSize, onProgress)

                        // Starts and persists a fresh session: at entry, after the URL TTL and after a dead-URL 403.
            suspend fun startFreshSession(): MultipartResume {
                val chunkBytes = multipartChunkBytes(encryptedSize, config.uploadChunkMb.toLong() * 1_024L * 1_024L)
                val numParts = ceilDivLong(encryptedSize, chunkBytes).toInt()
                val descriptor = api.startMultipartUpload(bucket, encryptedSize, numParts)
                val fresh =
                    MultipartResume(
                        chunkSize = chunkBytes,
                        numParts = numParts,
                        uploadId = descriptor.uploadId!!,
                        sessionUuid = descriptor.uuid,
                        urls = descriptor.urls,
                        issuedAtMillis = System.currentTimeMillis(),
                    )
                LogPath.info(log,
                    "multipart upload of {}: {} part(s) of {} bytes, {} at a time",
                    LogPath.hashed(remotePath),
                    numParts,
                    chunkBytes,
                    effectiveUploadConcurrency,
                )
                currentTomb =
                    currentTomb.copy(
                        multipart = fresh,
                        stage = UploadTombstone.Stage.PUT_PENDING,
                        tombstoneWrittenAtMillis = System.currentTimeMillis(),
                    )
                withContext(Dispatchers.IO) { tombstoneStore.write(pathHashStr, currentTomb) }
                return fresh
            }

                        // A fresh start mints a new upload id, so completed-part records cannot carry over: every part is re-PUT from the
                        // staged ciphertext (never a re-encrypt). The age runs from the session's issue time, not the last sidecar write,
                        // which every landed part refreshes. A sidecar whose plan does not describe the ciphertext is discarded too.
            fun sessionUsable(mp: MultipartResume): Boolean =
                mp.chunkSize > 0 &&
                    mp.numParts in 1..InternxtConfig.MAX_MULTIPART_PARTS &&
                    mp.urls.size == mp.numParts &&
                    ceilDivLong(encryptedSize, mp.chunkSize).toInt() == mp.numParts &&
                    mp.parts.all { it.index in 0 until mp.numParts }
            val persisted = currentTomb.multipart
                        // A finished session resumes without finishing again. Checked before the plan and URL-age checks: a fresh session
                        // would re-put every part and finish a second bucket entry, leaving the first unreferenced.
            val finishedEntryId = persisted?.bucketEntryId
            if (currentTomb.stage == UploadTombstone.Stage.FINISH_DONE && finishedEntryId != null) {
                return org.krost.unidrive.internxt.model.BucketEntry(id = finishedEntryId, index = indexHex, bucket = bucket)
            }
            var session =
                when {
                    persisted == null -> null
                    !sessionUsable(persisted) -> {
                        log.warn("discarding unusable multipart session for {} (the sidecar's plan does not match the ciphertext); starting a fresh one", LogPath.of(remotePath))
                        log.debug("discarding unusable multipart session for {} (the sidecar's plan does not match the ciphertext); starting a fresh one", remotePath)
                        null
                    }
                    System.currentTimeMillis() - persisted.issuedAtMillis > InternxtConfig.URL_TTL_MS -> {
                        LogPath.info(log,
                            "discarding expired multipart session for {} ({} of {} part(s) were done; re-putting from the staged ciphertext)",
                            LogPath.hashed(remotePath),
                            persisted.parts.size,
                            persisted.numParts,
                        )
                        null
                    }
                    else -> persisted
                } ?: startFreshSession()

                        // Parts upload in parallel up to the concurrency cap (the semaphore), each with its own retry ladder and
                        // watchdog window; completed parts are persisted as they land. They have a budget of their own, so their
                        // throttle memory is not shared with the other bridge calls and starts fresh with each pass.
                        // TooGenericExceptionCaught: a part's failure is recorded and rethrown after the drain (a cancellation at
                        // once). ThrowsCount: the failures of the ladder are throws.
            @Suppress("TooGenericExceptionCaught", "ThrowsCount")
            suspend fun putParts(current: MultipartResume): Map<Int, String> {
                val partBudget =
                    org.krost.unidrive.http.HttpRetryBudget(
                        maxConcurrency = effectiveUploadConcurrency,
                        minSpacingMs = 0,
                        stormSpacingMs = 0,
                    )
                val completed = java.util.concurrent.ConcurrentHashMap<Int, String>()
                for (part in current.parts) completed[part.index] = part.etag
                partProgress.startSession(current.parts.associate { it.index to partSize(current, it.index, encryptedSize) })
                val tombMutex = kotlinx.coroutines.sync.Mutex()
                val partsSem = kotlinx.coroutines.sync.Semaphore(effectiveUploadConcurrency)
                                // supervisorScope: a part that used up its ladder does not cancel the parts in flight, so what the server
                                // already has lands in the tombstone. No new part starts after a failure.
                val firstFailure = java.util.concurrent.atomic.AtomicReference<Throwable?>(null)
                kotlinx.coroutines.supervisorScope {
                    for (index in 0 until current.numParts) {
                        if (completed.containsKey(index) || firstFailure.get() != null) continue
                        val offset = index.toLong() * current.chunkSize
                        val size = partSize(current, index, encryptedSize)
                        launch {
                            partsSem.withPermit {
                                if (firstFailure.get() != null) return@withPermit
                                try {
                                    val etag =
                                        try {
                                            retryShardCommit {
                                                val put =
                                                    api.putEncryptedPartFromFile(
                                                        current.urls[index],
                                                        tempFile,
                                                        offset,
                                                        size,
                                                        partBudget,
                                                                                                                // All parts report live, see MultipartProgress.
                                                        onBytesSent = { sent -> partProgress.partSent(index, sent) },
                                                    )
                                                if (put.isNullOrBlank()) {
                                                    throw InternxtApiException("Part ${index + 1} of $remotePath answered no ETag")
                                                }
                                                put
                                            }
                                        } catch (e: InternxtApiException) {
                                                                                        // A part PUT carries no bridge auth, so a 403 refuses the presigned URL itself:
                                                                                        // only a fresh session helps.
                                            throw if (e.statusCode == 403) {
                                                PresignedUrlsDeadException("part ${index + 1} of $remotePath: ${e.message}", e)
                                            } else {
                                                e
                                            }
                                        }
                                                                        // NonCancellable: a part whose PUT landed must reach the tombstone even when the daemon
                                                                        // is stopping the upload, or it is PUT again.
                                    withContext(NonCancellable) {
                                        tombMutex.withLock {
                                            completed[index] = etag
                                            val parts =
                                                completed.entries
                                                    .map { MultipartPartRecord(it.key, it.value) }
                                                    .sortedBy { it.index }
                                            currentTomb =
                                                currentTomb.copy(
                                                    multipart = current.copy(parts = parts),
                                                    tombstoneWrittenAtMillis = System.currentTimeMillis(),
                                                )
                                            withContext(Dispatchers.IO) { tombstoneStore.write(pathHashStr, currentTomb) }
                                        }
                                    }
                                    partProgress.partDone(index, size)
                                } catch (e: CancellationException) {
                                    throw e   // the daemon took the upload down; nothing to drain
                                } catch (e: Throwable) {
                                    firstFailure.compareAndSet(null, e)
                                }
                            }
                        }
                    }
                }
                firstFailure.get()?.let { throw it }
                return completed
            }

                        // A dead-URL 403 restarts the session once: the ladder treats 403 as final, so URLs expiring mid-upload would
                        // fail the whole cycle. A second 403 propagates.
            var restartedForDeadUrls = false
            var completed: Map<Int, String>
            while (true) {
                try {
                    completed = putParts(session)
                    break
                } catch (e: PresignedUrlsDeadException) {
                    if (restartedForDeadUrls) throw e
                    restartedForDeadUrls = true
                    log.warn("a part of {} met a 403 on this session's presigned URLs ({}); starting a fresh session and re-putting every part", LogPath.of(remotePath), e.javaClass.simpleName)
                    log.debug("a part of {} met a 403 on this session's presigned URLs ({}); starting a fresh session and re-putting every part", remotePath, e.message)
                    session = startFreshSession()
                }
            }

                        // Never finish with an incomplete part list.
            val finalParts =
                completed.entries.map { MultipartPart(it.key + 1, it.value) }.sortedBy { it.partNumber }
            if (finalParts.size != session.numParts) {
                throw ProviderException(
                    "refusing to finish the multipart upload of $remotePath: ${finalParts.size} of ${session.numParts} parts landed",
                )
            }
            onProgress?.invoke(fileSize, fileSize)
            val entry =
                commitWithRetry(
                    api = api,
                    bucket = bucket,
                    folderUuid = parentUuid,
                    plainName = plainName,
                    ext = ext,
                    fileSize = fileSize,
                    encryptedSize = encryptedSize,
                    indexHex = indexHex,
                    hashHex = hashHex,
                    shardUuid = session.sessionUuid,
                    startedAt = startedAt,
                ) {
                    api.finishMultipartUpload(
                        bucket = bucket,
                        indexHex = indexHex,
                                                // As for the single shard: RIPEMD-160(SHA-256(ciphertext)), derived from the pinned SHA-256.
                        hash = ShardHashWire.forFinish(hashHex),
                        uploadId = session.uploadId,
                        sessionUuid = session.sessionUuid,
                        parts = finalParts,
                    )
                }
            currentTomb =
                currentTomb.copy(
                    stage = UploadTombstone.Stage.FINISH_DONE,
                    multipart = session.copy(bucketEntryId = entry.id),
                    tombstoneWrittenAtMillis = System.currentTimeMillis(),
                )
            withContext(Dispatchers.IO) { tombstoneStore.write(pathHashStr, currentTomb) }
            LogPath.info(log,
                "multipart upload of {} finished: {} part(s), {} bytes encrypted",
                LogPath.hashed(remotePath),
                session.numParts,
                encryptedSize,
            )
            return entry
        }

        val cutoffBytes = config.uploadCutoffMb.toLong() * 1_024L * 1_024L
        val useMultipart = currentTomb.multipart != null ||
            (currentTomb.shardUuid == null && fileSize > cutoffBytes)
        val bucketEntry =
            if (smallFast) {
                val (entry, record) = smallUpload.entry(SmallUploadJob(currentTomb, upSource, remotePath, indexBytes, bucketKey, uploadStartedAt, pathHashStr, onProgress, sourceSha256))
                entry.also { currentTomb = record }
            } else if (useMultipart) {
                retryShardCommit(
                    onMissingUploadSession = {
                                                // A multipart finish-409 with no landed entry: the session's UploadId and part ETags are unusable.
                                                // Drop the session (.enc, hash and index stay pinned) so the one bounded recovery re-PUTs every part.
                        currentTomb =
                            currentTomb.copy(
                                stage = UploadTombstone.Stage.PUT_PENDING,
                                multipart = null,
                                tombstoneWrittenAtMillis = System.currentTimeMillis(),
                            )
                        withContext(Dispatchers.IO) { tombstoneStore.write(pathHashStr, currentTomb) }
                    },
                ) {
                    multipartUploadEntry(
                        remotePath = remotePath,
                        bucket = bucket,
                        parentUuid = parentUuid,
                        plainName = plainName,
                        ext = ext,
                        fileSize = fileSize,
                        encryptedSize = encryptedSize,
                        indexHex = indexHex,
                        hashHex = hashHex,
                        startedAt = uploadStartedAt,
                    )
                }
            } else {
                singlePartUploadEntry()
            }

                // MODIFIED uploads replace in place (PUT /files/{uuid}), NEW ones create (POST /files).
        val finalItem: CloudItem
                // keepOverwritten renames the prior file and creates the new content afresh; a failed rename falls through to the
                // destructive replace. The archive is recorded in the tombstone, see [recordArchive].
        val archivedPrior =
            if (existingRemoteId != null) {
                if (currentTomb.archivedPriorId == existingRemoteId) {
                    true
                } else {
                    checkWriteToken(existingRemoteId, ifMatchETag, remotePath) // the narrow window between the early check and the replace
                    (config.keepOverwritten && tryKeepOverwrittenRename(existingRemoteId, plainName)).also { archived ->
                        if (archived) currentTomb = tombstoneStore.recordArchive(pathHashStr, currentTomb, existingRemoteId)
                    }
                }
            } else {
                false
            }
        if (existingRemoteId != null && !archivedPrior) {
                        // Only a resumed (FINISH_DONE) object can be stale.
            val landedBefore =
                if (tomb?.stage == UploadTombstone.Stage.FINISH_DONE) {
                    resumedReplaceLanded(existingRemoteId, bucket, bucketEntry.id, fileSize, remotePath, pathHashStr)
                } else {
                    null
                }
            var replaced =
                landedBefore ?: try {
                    api
                        .replaceFile(
                            uuid = existingRemoteId,
                            size = fileSize,
                            fileId = bucketEntry.id,
                            modificationTime = localMtime,
                        ).afterReplace(localMtime)
                } catch (e: InternxtApiException) {
                                        // A repeat of a committed replace (a 5xx retry, or a resume at FINISH_DONE) is refused 400 "New file ID is
                                        // the same as the old file ID". The meta decides: the uploaded fileId and size mean it landed.
                    if (!isSameFileIdRefusal(e)) throw e
                    val current = api.getFileMeta(existingRemoteId)
                    if (current.fileId != bucketEntry.id || current.size?.toLongOrNull() != fileSize) throw e
                    LogPath.info(log, "replace of {} had already landed (fileId={}); adopting", LogPath.hashed(remotePath), bucketEntry.id)
                    current
                }
                        // The server answers 200 to a replace even with an older fileId: only a file that names the uploaded object
                        // counts. Otherwise the tombstone stays for the next attempt.
            if (replaced.fileId != bucketEntry.id) {
                val current = api.getFileMeta(existingRemoteId)
                if (current.fileId != bucketEntry.id) {
                    throw ProviderException(
                        "the replace of $remotePath did not take: the server reports object ${current.fileId}, not the uploaded ${bucketEntry.id}",
                    )
                }
                replaced = current
            }
            finalItem = replaced.toCloudItem(parentPath)
        } else {
                        // Also the create that follows the archive rename: it needs the same 409 and lost-response handling, or a
                        // create that had landed would fail with the prior content already archived and the retry would archive the
                        // archive.
            val created =
                try {
                    api.createFile(
                        bucket = bucket,
                        folderUuid = parentUuid,
                        plainName = plainName,
                        size = fileSize,
                        type = ext,
                        fileId = bucketEntry.id,
                        modificationTime = localMtime,
                    )
                } catch (e: InternxtApiException) {
                    if (e.statusCode in INDETERMINATE_CREATE_STATUSES) {
                                                // A 500/502/504 does not say whether the create committed: reconcile by listing, never by a blind
                                                // second create (the listing may lag behind a commit).
                        log.warn("POST /files for {} answered {} (requestId={}); listing the parent to check for a server-side commit", LogPath.of(remotePath), e.statusCode, e.requestId)
                        log.debug("POST /files for {} answered {} (requestId={}); listing the parent to check for a server-side commit", remotePath, e.statusCode, e.requestId)
                        landedOrThrow(e, parentUuid, segments.last(), bucketEntry.id, fileSize, remotePath)
                    } else {
                                                // A 409: the path already exists remotely. Overwriting needs PROVEN content identity; anything else
                                                // keeps both copies.
                        if (e.statusCode != 409) throw e
                        log.warn("UD-366: 409 on POST /files for {} (prior file {}) — reconciler/DB drift or a create that had landed; inspecting remote for content-identity check", LogPath.of(remotePath), if (archivedPrior) "archived" else "none")
                        log.debug("UD-366: 409 on POST /files for {} (prior file {}) — reconciler/DB drift or a create that had landed; inspecting remote for content-identity check", remotePath, if (archivedPrior) "archived" else "none")
                                                // The raw InternxtFile, to keep fileId. The candidate is the live file getMetadata would return: a
                                                // first hit on fullName or baseName adopted `Makefile.am` or a non-live row listed before the exact
                                                // name.
                        val folderContent = api.getFolderContents(parentUuid)
                        val wantedName = segments.last()
                        var remoteFile: org.krost.unidrive.internxt.model.InternxtFile? = null
                        when (val pick = pickCreateCollisionCandidate(folderContent.files, folderContent.children, wantedName, remotePath, log)) {
                            is CreateCollisionPick.Refuse -> throw e
                            is CreateCollisionPick.Candidate -> remoteFile = pick.file
                            // KeepBoth leaves remoteFile null: the ladder below lands a conflict copy.
                            CreateCollisionPick.KeepBoth -> {}
                        }
                                                // fileId is Internxt's content address: equal fileId AND size is provably the same content. Anything
                                                // else is not, and more than one live match is not one file either: keep both.
                        val remoteFileId = remoteFile?.fileId
                        val remoteSize = remoteFile?.size?.toLongOrNull() ?: -1L
                                                // bucketEntry.id is never null, so an equal fileId is a present one.
                        if (remoteFile != null && remoteFile.fileId == bucketEntry.id && remoteSize == fileSize) {
                            LogPath.info(log,
                                "remote {} already has the uploaded content (fileId={}, size={}); adopting its file row",
                                LogPath.hashed(remotePath), bucketEntry.id, fileSize,
                            )
                                                        // The API refuses a replace with the same fileId.
                            remoteFile
                        } else if (
                            remoteFile != null &&
                                remoteSize == fileSize &&
                                sameContentAsRemote(remoteFile, remotePath, upSource, fileSize, tempFile, currentTomb.contentFingerprintHex)
                        ) {
                                                        // A fresh upload always gets a new bucket entry, so the bytes decide. Equal: adopt the remote as
                                                        // it is; the entry just sent stays unreferenced.
                            LogPath.info(log,
                                "409 on POST /files for {}: the remote file (uuid={}, size={}) has the same content as the local one; " +
                                    "adopted as the same file, no conflict copy",
                                LogPath.hashed(remotePath), remoteFile.uuid, fileSize,
                            )
                            remoteFile
                        } else {
                                                        // KEEP BOTH: the remote stays untouched.
                            log.warn("UD-366: collision on {} — remote fileId={} size={} differs from local fileId={} size={}; preserving remote untouched, uploading local as conflict copy", LogPath.of(remotePath), remoteFileId, remoteSize, bucketEntry.id, fileSize)
                            log.debug("UD-366: collision on {} — remote fileId={} size={} differs from local fileId={} size={}; preserving remote untouched, uploading local as conflict copy", remotePath, remoteFileId, remoteSize, bucketEntry.id, fileSize)
                            uploadConflictCopy(
                                ConflictCopyCreate(
                                    bucket = bucket,
                                    folderUuid = parentUuid,
                                    plainName = plainName,
                                    ext = ext,
                                    size = fileSize,
                                    bucketEntryId = bucketEntry.id,
                                    modificationTime = localMtime,
                                ),
                            )
                        }
                }
                } catch (e: java.io.IOException) {
                                        // The response was lost AFTER the server may have committed the entry. Leaving a `local:` row would lose
                                        // the next rename or delete and risks a duplicate: adopt the file if it landed with this bucket fileId
                                        // and size, else surface the failure.
                    log.warn("createFile response lost for {} ({}); re-resolving parent to check server-side commit", LogPath.of(remotePath), e.javaClass.simpleName)
                    log.debug("createFile response lost for {} ({}); re-resolving parent to check server-side commit", remotePath, e.message)
                    landedOrThrow(e, parentUuid, segments.last(), bucketEntry.id, fileSize, remotePath)
                }
            finalItem = created.toCloudItem(parentPath)
        }

                // Tombstone and .enc go only AFTER the drive metadata write landed, so a crash before it can resume. A crash after
                // it meets the create's 409 handling above and needs no tombstone.
        withContext(Dispatchers.IO) { tombstoneStore.discard(pathHashStr) }
        return finalItem
    }

        /**
     * The parent resolution of an upload. A folder trashed in the cloud while rows below it still exist (trash lag) is
     * proven absent: the listing succeeded without the segment, so a retry would fail for ever. Surfaced as the
     * permanent [ParentGoneException] (`parent_gone` on the hydration events): no retry ladder, and the bytes stay in
     * the cache until the next edit or the tombstone cleans the subtree. A listing that FAILED (5xx, timeout) is not
     * absence and stays retryable.
     */
    private suspend fun resolveUploadParent(parentPath: String, remotePath: String): String =
        try {
            try {
                resolveFolder(parentPath)
            } catch (e: FolderNotFoundException) {
                                // The first walk may have trusted a cached ancestor or a lagging listing: absence stands only after a second,
                                // uncached look at complete listings.
                LogPath.info(log, "upload of {}: the walk did not find {}; looking again through the complete listings", LogPath.hashed(remotePath), LogPath.hashed(e.missingFolder))
                resolveFolderAfresh(parentPath)
            }
        } catch (e: FolderNotFoundException) {
            throw org.krost.unidrive.ParentGoneException(
                "parent folder of $remotePath is gone in the cloud (trashed?): ${e.message}",
                parent = e.missingFolder,
                cause = e,
            )
        }

        /**
     * [resolveFolder] for that second look: nothing from [folderCache] (the first walk may have followed a stale
     * ancestor), child folders from the paged listing, which ends only on its last page, after [parentRelistDelayMs].
     * Only a folder missing from such a listing is absent; a failed listing keeps its retryable type.
     */
    private suspend fun resolveFolderAfresh(path: String): String {
        kotlinx.coroutines.delay(parentRelistDelayMs)
        val segments = pathSegments(path)
        var currentUuid = authService.getValidCredentials().rootFolderId
        for ((index, segment) in segments.withIndex()) {
            val children =
                api.getChildFoldersPaged(currentUuid).filter { it.isLive() && !api.trashedFolders.contains(it.uuid) && sanitizeName(it.plainName ?: it.name ?: "") == segment }
            val child =
                when (children.size) {
                    0 -> {
                        folderCache.invalidate(currentUuid, segment)
                        throw FolderNotFoundException(segment, path, "/" + segments.take(index + 1).joinToString("/"))
                    }
                    1 -> children[0]
                    else -> throwAmbiguous(children.size, segment, path)
                }
            folderCache.put(currentUuid, segment, child.uuid)
                        // Walked from the drive root by name: the folder hangs below it.
            insideDriveFolders.add(child.uuid)
            currentUuid = child.uuid
        }
        return currentUuid
    }

        // A listing that does not show a folder just created or restored is seen to lag 1-3 s. A test seam, like [clock].
    internal var parentRelistDelayMs: Long = PARENT_RELIST_DELAY_MS

        // Free bytes of the volume of [dir]; a test seam for the staging preflight.
    internal var usableSpaceOf: (Path) -> Long = { dir -> Files.getFileStore(dir).usableSpace }

    // An empty file is a drive entry without a fileId; nothing goes to the bridge. Same decisions as the non-empty path: a
    // replace keeps the prior content under keepOverwritten, a colliding create adopts an equal (empty) remote, else keeps both.
    private suspend fun uploadEmpty(
        segments: List<String>,
        parentPath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        remotePath: String,
        localMtime: Instant,
        tombKey: String,
    ): CloudItem {
        val (plainName, ext) = splitLeaf(segments.last())
        val creds = authService.getValidCredentials()
        val parentUuid = resolveUploadParent(parentPath, remotePath)
        val bucket =
            creds.bucket.ifEmpty {
                throw ProviderException("No bucket in credentials — re-authenticate with 'unidrive auth --provider internxt'")
            }

        suspend fun create(name: String) =
            api.createFile(
                bucket = bucket,
                folderUuid = parentUuid,
                plainName = name,
                size = 0L,
                type = ext,
                fileId = null,
                modificationTime = localMtime,
            )

        if (existingRemoteId != null) {
            val archived = tombstoneStore.archiveForEmptyReplace(tombKey, bucket, parentUuid, plainName, ext, localMtime, existingRemoteId, config.keepOverwritten, { checkWriteToken(existingRemoteId, ifMatchETag, remotePath) }) { tryKeepOverwrittenRename(existingRemoteId, plainName) }
            val item =
                if (archived) {
                    createOrAdoptLandedEmpty({ create(plainName) }) { findFileByName(parentUuid, segments.last()) }.also { withContext(Dispatchers.IO) { tombstoneStore.discard(UploadTombstoneStore.pathHash(tombKey)) } }
                } else {
                    api.replaceFile(uuid = existingRemoteId, size = 0L, fileId = null, modificationTime = localMtime).afterReplace(localMtime)
                }
            return item.toCloudItem(parentPath)
        }

        val created =
            try {
                create(plainName)
            } catch (e: InternxtApiException) {
                if (e.statusCode != 409) throw e
                val folderContent = api.getFolderContents(parentUuid)
                                // A trashed folder of the name does not explain the refusal: only a live one stands in the way.
                if (folderContent.children.any { it.isLive() && sanitizeName(it.plainName ?: it.name ?: "") == segments.last() }) throw e
                val remote = findFileByName(parentUuid, segments.last()) ?: throw e
                if ((remote.size?.toLongOrNull() ?: -1L) == 0L) {
                    LogPath.info(log, "#485: remote {} is already an empty file (uuid={}); adopting", LogPath.hashed(remotePath), remote.uuid)
                    remote
                } else {
                    val today =
                        java.time.format.DateTimeFormatter
                            .ofPattern("yyyy-MM-dd")
                            .withZone(java.time.ZoneOffset.UTC)
                            .format(Instant.now())
                    log.warn("#485: collision on {} with a non-empty remote; keeping it, uploading the empty file as a conflict copy", LogPath.of(remotePath))
                    log.debug("#485: collision on {} with a non-empty remote; keeping it, uploading the empty file as a conflict copy", remotePath)
                    var copy: org.krost.unidrive.internxt.model.InternxtFile? = null
                    for (counter in 1..MAX_KEEP_OVERWRITTEN_RETRIES) {
                        try {
                            copy = create(conflictName(plainName, today, counter, ext, strict = config.strictNames))
                            break
                        } catch (ce: InternxtApiException) {
                            if (ce.statusCode == 409 && counter < MAX_KEEP_OVERWRITTEN_RETRIES) continue
                            throw ce
                        }
                    }
                    copy ?: throw InternxtApiException(
                        message = "#485: exhausted $MAX_KEEP_OVERWRITTEN_RETRIES conflict-name attempts for $remotePath",
                        statusCode = 409,
                    )
                }
            }
        return created.toCloudItem(parentPath)
    }

        // A create whose outcome is unknown (lost response, 500/502/504): adopted when the parent lists it with the uploaded
        // bucket fileId and size, else [cause] stands for the next pass. A failing listing proves nothing either way.
    @Suppress("TooGenericExceptionCaught", "ThrowsCount")
    private suspend fun landedOrThrow(
        cause: Exception,
        parentUuid: String,
        name: String,
        entryId: String,
        fileSize: Long,
        remotePath: String,
    ): InternxtFile {
        val listed =
            try {
                findFileByName(parentUuid, name)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.warn("the listing that checks the create of {} failed too ({}); the create stays failed", LogPath.of(remotePath), e.javaClass.simpleName)
                log.debug("the listing that checks the create of {} failed too ({}); the create stays failed", remotePath, e.message)
                cause.addSuppressed(e)
                throw cause
            }
        val landed = listed ?: throw cause
        val landedSize = landed.size?.toLongOrNull() ?: -1L
        if (landed.fileId != entryId || landedSize != fileSize) throw cause
        LogPath.info(log, "createFile landed server-side despite the failed answer for {} (uuid={}); adopting", LogPath.hashed(remotePath), landed.uuid)
        return landed
    }

        // A replace resumed at FINISH_DONE. The file naming our object (and size) means the earlier replace landed: nothing is
        // sent. If it names another, someone may have replaced it since and the server drops the replaced object; it accepts
        // an older fileId with 200 (observed), which would leave the file without one. So the bridge must still hold ours, else
        // the resume state is dropped and the next attempt uploads afresh. Null: send the replace.
    @Suppress("ThrowsCount")
    private suspend fun resumedReplaceLanded(
        existingRemoteId: String,
        bucket: String,
        entryId: String,
        fileSize: Long,
        remotePath: String,
        pathHash: String,
    ): InternxtFile? {
        val current = api.getFileMeta(existingRemoteId)
        if (current.fileId == entryId && current.size?.toLongOrNull() == fileSize) {
            LogPath.info(log, "replace of {} had landed in an earlier attempt (fileId={}); adopting", LogPath.hashed(remotePath), entryId)
            return current
        }
        try {
            api.getBridgeFileInfo(bucket, entryId)
        } catch (e: InternxtApiException) {
            if (!isBucketEntryNotFound(e)) throw e
            withContext(Dispatchers.IO) { tombstoneStore.discard(pathHash) }
            throw ProviderException(
                "the object finished for $remotePath in an earlier attempt ($entryId) is gone and the file names " +
                    "${current.fileId}; not replacing with it, the next attempt uploads afresh",
                cause = e,
            )
        }
        return null
    }

        // Compares the remote's plaintext SHA-256 (decrypted into the staging directory and deleted) with the local one. A
        // failed read proves nothing, and above the compare cap nothing is read: false, and the caller keeps both.
    private suspend fun sameContentAsRemote(
        remote: InternxtFile,
        remotePath: String,
        source: org.krost.unidrive.UploadSource,
        size: Long,
        stagedCiphertext: Path,
        localSha256Hex: String?,
    ): Boolean {
        if (size > collisionCompareMaxBytes) {
            LogPath.info(log,
                "409 on POST /files for {}: the remote file (uuid={}) has the same size ({} bytes) but is above the {}-byte " +
                    "compare cap; not downloaded to compare, keeping both",
                LogPath.hashed(remotePath), remote.uuid, size, collisionCompareMaxBytes,
            )
            return false
        }
        val probe = stagedCiphertext.resolveSibling("${stagedCiphertext.fileName}.compare")
        return try {
            val receipt = downloadWithFileUuid(remote.uuid, remotePath, probe)
            val remoteSha256 = receipt.plaintextSha256 ?: return false
            val localSha256 = localSha256Hex ?: withContext(Dispatchers.IO) { withLocalIoRetry { org.krost.unidrive.io.sourceDigestHex(source, "SHA-256") } }
            receipt.bytesWritten == size &&
                remoteSha256.equals(localSha256, ignoreCase = true)
        } catch (e: ProviderException) {
            log.warn("could not compare {} with the remote file (uuid={}): {}; keeping both", LogPath.of(remotePath), remote.uuid, e.javaClass.simpleName)
            log.debug("could not compare {} with the remote file (uuid={}): {}; keeping both", remotePath, remote.uuid, e.message)
            false
        } catch (e: java.io.IOException) {
            log.warn("could not compare {} with the remote file (uuid={}): {}; keeping both", LogPath.of(remotePath), remote.uuid, e.javaClass.simpleName)
            log.debug("could not compare {} with the remote file (uuid={}): {}; keeping both", remotePath, remote.uuid, e.message)
            false
        } finally {
            withContext(Dispatchers.IO + NonCancellable) { Files.deleteIfExists(probe) }
        }
    }

        // The file of that name after a lost createFile response, by the same live exact-name choice as getMetadata.
    private suspend fun findFileByName(
        parentUuid: String,
        fileName: String,
    ): org.krost.unidrive.internxt.model.InternxtFile? {
        val folderContent = api.getFolderContents(parentUuid)
        return liveFilesForName(folderContent.files, fileName).singleOrNull()
    }

    override suspend fun delete(remotePath: String, ifMatchETag: String?) {
                // Routine deletes go to the trash, so a spurious del-local from a partial delta() gather is recoverable. The
                // permanent path is deletePermanently.
        val metadata = getMetadata(remotePath)
        val type = if (metadata.isFolder) "folder" else "file"
        api.trashItems(listOf(metadata.id to type))
    }

        // By uuid, not by path: same-name siblings make a path lookup an arbitrary pick. [folderFirst] picks which kind is
        // probed first; a 404 falls through to the other, so a stale kind hint is no false not-found. Any other status
        // propagates: a 5xx must not surface as "Item not found", which the engine takes as gone and tombstones the row.
    private suspend fun metadataById(
        remoteId: String,
        parentPath: String,
        path: String,
        folderFirst: Boolean = false,
    ): CloudItem =
        try {
            if (folderFirst) api.getFolderMeta(remoteId).toCloudItem(parentPath) else api.getFileMeta(remoteId).toCloudItem(parentPath)
        } catch (e: InternxtApiException) {
            if (e.statusCode != 404) throw e
            try {
                if (folderFirst) api.getFileMeta(remoteId).toCloudItem(parentPath) else api.getFolderMeta(remoteId).toCloudItem(parentPath)
            } catch (e2: InternxtApiException) {
                if (e2.statusCode != 404) throw e2
                throw RemoteItemNotFoundException("Item not found: $path (remoteId=$remoteId)")
            }
        }

        /**
     * The folder [remoteId] as its meta answers: TRASHED (status or `deleted`), NOT_FOUND (404/410, status `DELETED` or
     * `removed`) or LIVE. Any other failure propagates: it proves nothing. A folder that is gone also leaves the
     * folder-uuid cache.
     */
    override suspend fun folderStateById(remoteId: String): FolderState {
        val state =
            try {
                val folder = api.getFolderMeta(remoteId)
                when (metaRowState(folder.status, folder.deleted, folder.removed)) {
                    MetaRowState.GONE -> FolderState.NOT_FOUND
                    MetaRowState.TRASHED -> FolderState.TRASHED
                    MetaRowState.LIVE -> FolderState.LIVE
                }
            } catch (e: InternxtApiException) {
                if (e.statusCode !in PERMANENT_ABSENCE_STATUSES) throw e
                FolderState.NOT_FOUND
            }
        if (state != FolderState.LIVE) folderCache.invalidateFolder(remoteId)
        return state
    }

        /**
     * The item [remoteId] (file first, then folder) as its meta answers, judged like [folderStateById] by
     * [metaRowState].
     */
    override suspend fun itemStateById(remoteId: String): ItemRemoteState {
        val fileState =
            try {
                val file = api.getFileMeta(remoteId)
                when (metaRowState(file.status, file.deleted, file.removed)) {
                    MetaRowState.GONE -> ItemRemoteState.NotFound
                    MetaRowState.TRASHED -> ItemRemoteState.Trashed(false)
                    MetaRowState.LIVE -> ItemRemoteState.Live(false)
                }
            } catch (e: InternxtApiException) {
                if (e.statusCode !in PERMANENT_ABSENCE_STATUSES) throw e
                null
            }
        if (fileState != null) return fileState
        return when (folderStateById(remoteId)) {
            FolderState.LIVE -> ItemRemoteState.Live(true)
            FolderState.TRASHED -> ItemRemoteState.Trashed(true)
            FolderState.NOT_FOUND -> ItemRemoteState.NotFound
            FolderState.UNKNOWN -> ItemRemoteState.Unknown
        }
    }

        // True when [folderUuid] tops or lies below a tree of its own: climbed through the folders' meta up to the drive root,
        // once per folder and process. A gone folder or a cycle proves nothing and is not remembered. A chain ending at a
        // backup device, or below one, fills [backupFolders].
    private suspend fun isOutsideDrive(folderUuid: String?): Boolean {
        if (folderUuid == null) return false
        val rootUuid = authService.getValidCredentials().rootFolderId
        val climbed = LinkedHashSet<String>()
        var uuid: String? = folderUuid
        while (uuid != null && uuid != rootUuid && uuid !in insideDriveFolders) {
            if (uuid in outsideDriveFolders) break
            if (!climbed.add(uuid)) return false
            val folder =
                try {
                    api.getFolderMeta(uuid)
                } catch (e: InternxtApiException) {
                    if (e.statusCode in PERMANENT_ABSENCE_STATUSES) return false
                    throw e
                }
            uuid = folder.parentUuid
        }
        val outside = uuid == null || uuid in outsideDriveFolders
        (if (outside) outsideDriveFolders else insideDriveFolders).addAll(climbed)
        val top = uuid ?: climbed.lastOrNull()
        if (outside && inBackupTree(top)) backupFolders.addAll(climbed)
        return outside
    }

        // A write by id to an item of a tree of its own never reaches the server, judged by id, parent and kind (from the meta
        // or a listing). A parentless folder is a tree of its own; a file naming no folder passes.
    private suspend fun refuseOutsideDrive(
        id: String,
        parentId: String?,
        isFolder: Boolean,
        remotePath: String,
    ) {
        val rootUuid = authService.getValidCredentials().rootFolderId
        if (id == rootUuid) return
        val devices = backupDevices
        if (id in devices || (parentId != null && parentId in devices)) throw ProviderException(backupRefusal(remotePath))
        val outside =
            when {
                isFolder && parentId == null -> true.also { outsideDriveFolders.add(id) }
                else -> isOutsideDrive(parentId)
            }
        if (!outside) return
        throw ProviderException(if (inBackupFolder(parentId)) backupRefusal(remotePath) else outsideDriveRefusal(remotePath))
    }

        // Marks the chains of [items] that [folderMap] carries to [rootUuid] as inside the drive, so a later delete climbs no
        // ancestor. A chain ending at an unknown folder or a parentless one marks nothing. [memo] dedups across one pass.
    internal fun seedInsideDriveChains(
        items: List<CloudItem>,
        folderMap: Map<String, InternxtFolder>,
        rootUuid: String,
        memo: MutableSet<String>,
    ) {
        for (item in items) {
            if (item.backup) continue
            var uuid = if (item.isFolder) item.id else item.parentId ?: continue
            val chain = ArrayList<String>()
            var reachesRoot = false
            while (uuid != rootUuid && memo.add(uuid)) {
                chain += uuid
                uuid = folderMap[uuid]?.parentUuid ?: break
                if (uuid == rootUuid) reachesRoot = true
            }
            if (reachesRoot) insideDriveFolders.addAll(chain)
        }
    }

    override suspend fun deleteById(remoteId: String, remotePath: String) = deleteByIdWithHint(remoteId, remotePath, false)

    override suspend fun deleteById(remoteId: String, remotePath: String, isFolder: Boolean) =
        deleteByIdWithHint(remoteId, remotePath, isFolder)

        // Listed items go up to 50 per trash call, every other item by its single delete ([trashInBatches]).
    override suspend fun deleteMany(items: List<DeleteRequest>): List<Throwable?> =
        trashInBatches(items, ::listedTrashKind, api::trashItems, listedParents::forget, single = { deleteByIdWithHint(it.remoteId, it.remotePath, it.isFolder) })

        // The wire kind of a listed item, once the refusals the listing settles have passed.
    private suspend fun listedTrashKind(item: DeleteRequest): String? {
        refuseBackupDevice(item.remoteId, item.remotePath)
        val listed = listedParents[item.remoteId] ?: return null
        refuseOutsideDrive(item.remoteId, listed.parentUuid, listed.isFolder, item.remotePath)
        return if (listed.isFolder) "folder" else "file"
    }

    private suspend fun deleteByIdWithHint(remoteId: String, remotePath: String, isFolder: Boolean) {
        refuseBackupDevice(remoteId, remotePath)
                // Fast path: a listing named parent and kind. A first 400 asks the meta: gone is not found, a live item of the
                // listed kind rethrows it.
        val listed = listedParents[remoteId]
        val first400 = listed?.let {
            refuseOutsideDrive(remoteId, it.parentUuid, it.isFolder, remotePath)
            try {
                api.trashItems(listOf(remoteId to if (it.isFolder) "folder" else "file"))
                return listedParents.forget(remoteId)
            } catch (e: InternxtApiException) {
                if (e.statusCode == 400) e else throw e
            }
        }
        val metadata = metadataById(remoteId, parentPathOf(remotePath), remotePath, isFolder)
        if (first400 != null && metadata.isFolder == listed.isFolder) throw first400
        refuseOutsideDrive(metadata.id, metadata.parentId, metadata.isFolder, remotePath)
        api.trashItems(listOf(metadata.id to if (metadata.isFolder) "folder" else "file"))
        listedParents.forget(remoteId)
    }

        // The permanent primitives behind rm --permanent.
    override suspend fun deletePermanently(remotePath: String) = CapabilityResult.Success(purge(getMetadata(remotePath), remotePath))

        // By uuid: same-name siblings cannot redirect a purge to the wrong twin.
    override suspend fun deletePermanentlyById(
        remoteId: String,
        remotePath: String,
    ): CapabilityResult<Unit> {
        refuseBackupDevice(remoteId, remotePath)
        return CapabilityResult.Success(purge(metadataById(remoteId, parentPathOf(remotePath), remotePath), remotePath))
    }

        // A backup device's own folder is refused before any request.
    private fun refuseBackupDevice(
        remoteId: String,
        remotePath: String,
    ) {
        if (remoteId in backupDevices) throw ProviderException(backupRefusal(remotePath))
    }

    private suspend fun purge(
        metadata: CloudItem,
        remotePath: String,
    ) {
        refuseOutsideDrive(metadata.id, metadata.parentId, metadata.isFolder, remotePath)
        if (metadata.isFolder) {
            api.deleteFolder(metadata.id)
        } else {
            api.deleteFile(metadata.id)
        }
    }

        // The server sorts files and folders apart and caps a page at 50, so each type is walked until a short page. No row
        // cap: the SPI promises the whole listing (`--path` needs it complete to refuse an ambiguous name), and a server that
        // stops advancing is an error, not a partial answer.
    override suspend fun listTrash(): CapabilityResult<List<TrashItem>> = CapabilityResult.Success(trashListing())

    private suspend fun trashListing(): List<TrashItem> {
        val rows = ArrayList<TrashItem>()
        for (type in listOf("files", "folders")) {
            walkTrashType(type, rows)
        }
        return rows
    }

    private suspend fun walkTrashType(
        type: String,
        rows: ArrayList<TrashItem>,
    ) {
        var offset = 0L
        var previousFirstUuid: String? = null
        while (true) {
            val page = api.trashPage(type, TRASH_PAGE_SIZE, offset)
            val first = page.result.firstOrNull()?.uuid
            if (first != null && first == previousFirstUuid) {
                throw ProviderException("the trash listing repeats itself at offset $offset ($type); refusing to answer a partial trash")
            }
            for (row in page.result) {
                rows.add(row.toTrashItem(isFolder = type == "folders"))
            }
            if (page.result.size < TRASH_PAGE_SIZE) return
            previousFirstUuid = first
            offset += page.result.size
        }
    }

    internal var versionsClock: () -> java.time.Instant = java.time.Instant::now
    private val versions = InternxtVersions(this) { versionsClock() }

    override suspend fun listVersions(remotePath: String, remoteId: String?) = CapabilityResult.Success(versions.list(remotePath, remoteId))

    override suspend fun restoreVersion(remotePath: String, versionId: String, remoteId: String?) =
        CapabilityResult.Success(versions.restore(remotePath, versionId, remoteId))

    override suspend fun pruneVersions(remotePath: String, versions: List<org.krost.unidrive.RemoteVersion>, remoteId: String?) =
        CapabilityResult.Success(this.versions.prune(remotePath, versions, remoteId))

        // A restore is a move out of the trash (InternxtTrashRestore.kt).
    override suspend fun restoreTrash(item: TrashItem): TrashRestoreOutcome = restoreInternxtTrashItem(api, item) { authService.getValidCredentials().rootFolderId }

    override suspend fun resolveTrashPaths(items: List<TrashItem>): List<TrashItem> = resolveInternxtTrashPaths(api, items) { authService.getValidCredentials().rootFolderId }

    override suspend fun emptyTrash(): CapabilityResult<TrashEmptyOutcome> =
        CapabilityResult.Success(if (api.emptyTrash() == "processing") TrashEmptyOutcome.Queued else TrashEmptyOutcome.Completed)

        // The trash purge deletes by uuid with no TRASHED condition (drive-server-wip `deleteFilesByUser`), so an item
        // restored after the caller's listing would be deleted for good. So the trash is listed afresh before each delete
        // request and nothing is resent without listing again (InternxtTrashPurge.kt). The remaining window, the rest of that
        // walk plus one round trip, is accepted: the web app deletes single trash items. `emptyTrash` needs none of this: its
        // server-side batch selects TRASHED rows only.
    override suspend fun purgeTrash(items: List<TrashItem>): CapabilityResult<TrashPurgeOutcome> =
        CapabilityResult.Success(purgeInternxtTrashItems(api, items, ::trashListing))

        // All but the leaf of [path], for error messages and paths only; the uuid selects.
    private fun parentPathOf(path: String): String = "/" + pathSegments(path).dropLast(1).joinToString("/")

    override suspend fun createFolder(path: String): CloudItem {
        refuseIncompatibleName(path)
        val segments = pathSegments(path)
        val parentPath = "/" + segments.dropLast(1).joinToString("/")
        val name = segments.last()
        val parentUuid = resolveFolder(parentPath)
                // A 409 adopts the one live folder of the name; two are ambiguous, and one this provider trashed is waited out.
        val folder = createFolderPastTrashLag(api, parentUuid, name, log) { throwAmbiguous(it, name, parentPath) }
                // Cached so the next resolveFolder does not race the listing's lag.
        folderCache.put(parentUuid, sanitizeName(name), folder.uuid)
        return folder.toCloudItem(parentPath)
    }

        /**
     * Resolves each parent once and creates its folders in chunks of 5 (the server cap). A bulk 409 names only the
     * conflicting plain names, so the whole chunk falls back to serial [createFolder], which recovers per item.
     */
    override suspend fun createFolders(paths: List<String>): List<CloudItem> {
        paths.forEach(::refuseIncompatibleName)
        if (paths.isEmpty()) return emptyList()
        if (paths.size == 1) return listOf(createFolder(paths.single()))

        // Preserve input order in the result.
        data class Indexed(val originalIndex: Int, val path: String, val name: String, val parentPath: String)
        val indexed =
            paths.mapIndexed { i, p ->
                val segs = pathSegments(p)
                require(segs.isNotEmpty()) { "Cannot create root: $p" }
                Indexed(i, p, segs.last(), "/" + segs.dropLast(1).joinToString("/"))
            }
        val byParent = indexed.groupBy { it.parentPath }
        val results = arrayOfNulls<CloudItem>(paths.size)

        for ((parentPath, group) in byParent) {
            val parentUuid = resolveFolder(parentPath)
            // Chunk against the server's 5-item cap.
            for (chunk in group.chunked(5)) {
                val items = chunk.map { it.name }
                try {
                    val created = api.createFoldersBatch(parentUuid, items)
                    require(created.size == chunk.size) {
                        "createFoldersBatch returned ${created.size} folders for ${chunk.size} requested"
                    }
                    chunk.forEachIndexed { position, idx ->
                                                // Paired by name, as the order of the answer is not documented and a folder cached under another's
                                                // name sends everything below it astray. An answer without names is taken in request order.
                        val folder =
                            created.firstOrNull { it.plainName != null && sanitizeName(it.plainName) == sanitizeName(idx.name) }
                                ?: created[position]
                        folderCache.put(parentUuid, sanitizeName(idx.name), folder.uuid)
                        results[idx.originalIndex] = folder.toCloudItem(parentPath)
                    }
                } catch (e: InternxtApiException) {
                    if (e.statusCode != 409) throw e
                    log.warn("UD-368: bulk POST /folders returned 409 for parent {}; falling back to serial createFolder for {} item(s)", LogPath.of(parentPath), chunk.size)
                    log.debug("UD-368: bulk POST /folders returned 409 for parent {}; falling back to serial createFolder for {} item(s)", parentPath, chunk.size)
                    chunk.forEach { idx ->
                        results[idx.originalIndex] = createFolder(idx.path)
                    }
                }
            }
        }
        @Suppress("UNCHECKED_CAST")
        return (results as Array<CloudItem>).toList()
    }

    override suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem {
        refuseIncompatibleName(toPath)
        return moveResolved(getMetadata(fromPath), fromPath, toPath)
    }

        // The engine comes here whenever the source row has a real uuid, so a same-named sibling cannot redirect the move.
        // The destination parent resolves by path and fails closed if ambiguous.
    override suspend fun moveById(
        remoteId: String,
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem {
        refuseIncompatibleName(toPath)
        refuseBackupDevice(remoteId, fromPath)
        val metadata = metadataById(remoteId, parentPathOf(fromPath), fromPath)
        refuseOutsideDrive(metadata.id, metadata.parentId, metadata.isFolder, fromPath)
        return moveResolved(metadata, fromPath, toPath)
    }

        // The move legs shared by the path and by-id entry points; [metadata] is the resolved source.
    private suspend fun moveResolved(
        metadata: CloudItem,
        fromPath: String,
        toPath: String,
    ): CloudItem {
        val fromSegments = pathSegments(fromPath)
        val toSegments = pathSegments(toPath)
        if (fromSegments.isEmpty() || toSegments.isEmpty()) {
            throw ProviderException("Cannot move from/to root: $fromPath -> $toPath")
        }
        val fromParent = fromSegments.dropLast(1)
        val toParent = toSegments.dropLast(1)
        val fromName = fromSegments.last()
        val toName = toSegments.last()
        val toParentPath = "/" + toParent.joinToString("/")

        val sameParent = fromParent == toParent
        val sameName = fromName == toName

        if (sameParent && sameName) return metadata // no-op

                // A rename within one parent is metadata-only (PUT /…/meta), not a re-upload; a parent change is a PATCH, both
                // together do both. Each leg stamps a new modificationTime but answers with the pre-update one, so the result is
                // re-read at the end (afterMove) against the time the item had at the start.
        val startedFrom = metadata.modified
        if (sameParent) {
            return if (metadata.isFolder) {
                api.renameFolder(metadata.id, toName).afterMove(startedFrom).toCloudItem(toParentPath)
            } else {
                val newType = newFileType(toName)
                api.renameFile(metadata.id, plainName = stripExtension(toName), type = newType)
                    .afterMove(startedFrom)
                    .toCloudItem(toParentPath)
            }
        }

        val destFolderUuid = resolveFolder(toParentPath)
                // A retry by id starts from where the item is now: a move leg may have landed before its rename leg failed.
        val needsRename = !sameName && metadata.name != toName
        if (metadata.parentId == destFolderUuid) {
            if (!needsRename) return metadata.copy(path = "/" + toSegments.joinToString("/"))
            return if (metadata.isFolder) {
                api.renameFolder(metadata.id, toName).afterMove(startedFrom).toCloudItem(toParentPath)
            } else {
                api.renameFile(metadata.id, plainName = stripExtension(toName), type = newFileType(toName))
                    .afterMove(startedFrom)
                    .toCloudItem(toParentPath)
            }
        }
        val order = if (needsRename) moveRenameOrder(metadata, fromParent, destFolderUuid, toName) else MoveOrder.MoveOnly
        return if (metadata.isFolder) {
            runMoveLegs(order, toName, { api.moveFolder(metadata.id, destFolderUuid) }) { api.renameFolder(metadata.id, it) }
                .afterMove(startedFrom)
                .toCloudItem(toParentPath)
        } else {
                        // The temporary name is `.unidrive-move-<uuid>` plus the final type. stripExtension would read its only dot
                        // as a separator and send an empty plain name, which Internxt rejects, so the temp leg is split here.
            val tempName = (order as? MoveOrder.ViaTemp)?.name
            runMoveLegs(order, toName, { api.moveFile(metadata.id, destFolderUuid) }) { name ->
                val (plain, type) =
                    if (name == tempName) {
                        val dot = name.lastIndexOf('.')
                        if (dot <= 0) name to null else name.substring(0, dot) to name.substring(dot + 1)
                    } else {
                        stripExtension(name) to newFileType(name)
                    }
                api.renameFile(metadata.id, plainName = plain, type = type)
            }.afterMove(startedFrom).toCloudItem(toParentPath)
        }
    }

        // The leg order of a move into another folder under a new name. No call does both, and each leg answers 409 when its
        // folder holds the name the item has at that moment: move first when the destination is free of the current name;
        // else rename first when the final name is free in the source; else go through a temporary name neither holds. An
        // item of the same kind with the FINAL name in the destination is refused up front with the server's 409, instead
        // of leaving the item half moved.
    private suspend fun moveRenameOrder(
        metadata: CloudItem,
        fromParent: List<String>,
        destFolderUuid: String,
        toName: String,
    ): MoveOrder {
        val mnemonic = mnemonicOrNull()
        val dest = api.getFolderContentsPaged(destFolderUuid)
        if (toName in liveNames(dest, mnemonic, onlyFolders = metadata.isFolder)) {
            throw InternxtApiException(
                "A ${if (metadata.isFolder) "folder" else "file"} named '$toName' already exists in the destination folder",
                statusCode = 409,
                responseReceived = true,
            )
        }
        val destNames = liveNames(dest, mnemonic)
        if (metadata.name !in destNames) return MoveOrder.MoveFirst
        val sourceUuid = metadata.parentId ?: resolveFolder("/" + fromParent.joinToString("/"))
        val sourceNames = liveNames(api.getFolderContentsPaged(sourceUuid), mnemonic)
        if (toName !in sourceNames) return MoveOrder.RenameFirst
        val ext = newFileType(toName)?.takeIf { !metadata.isFolder }?.let { ".$it" } ?: ""
                // The whole uuid: the first characters of uuid v7 ids minted in one window are shared.
        val temp =
            generateSequence(0) { it + 1 }
                .map { n -> "${org.krost.unidrive.FrozenNames.MOVE_TEMP_PREFIX}${metadata.id}${if (n == 0) "" else "-$n"}$ext" }
                .first { it !in sourceNames && it !in destNames }
        return MoveOrder.ViaTemp(temp)
    }

        // Live names as the paths name them (a file with its type, legacy names decrypted); [onlyFolders] null is both.
    private fun liveNames(
        content: FolderContentResponse,
        mnemonic: String?,
        onlyFolders: Boolean? = null,
    ): Set<String> {
        val folders =
            if (onlyFolders == false) {
                emptyList()
            } else {
                content.children.filter { it.isLive() }.map { folderToCloudItem(it, "/", mnemonic).name }
            }
        val files =
            if (onlyFolders == true) {
                emptyList()
            } else {
                content.files.filter { it.isLive() }.map { fileToCloudItem(it, "/", mnemonic).name }
            }
        return (folders + files).toSet()
    }

    private sealed interface MoveOrder {
        object MoveOnly : MoveOrder

        object MoveFirst : MoveOrder

        object RenameFirst : MoveOrder

        data class ViaTemp(
            val name: String,
        ) : MoveOrder
    }

    private suspend fun <T> runMoveLegs(
        order: MoveOrder,
        toName: String,
        move: suspend () -> T,
        rename: suspend (String) -> T,
    ): T =
        when (order) {
            MoveOrder.MoveOnly -> move()
            MoveOrder.MoveFirst -> move().let { rename(toName) }
            MoveOrder.RenameFirst -> rename(toName).let { move() }
            is MoveOrder.ViaTemp -> rename(order.name).let { move() }.let { rename(toName) }
        }

        // PUT /files/{uuid} answers with the entity as it was BEFORE the server stamped its new modificationTime (observed:
        // size and fileId updated, timestamp not); rename and move are treated the same. Stored in state.db, that value makes
        // the next delta plan a download of the file just uploaded. POST /files is unaffected. So only the timestamp is
        // overlaid from a fresh GET .../meta, which reports what the listing will. Best effort: the write has landed and a
        // move cannot be retried, so a failed read keeps the write response (one redundant download).
        //
        // The meta read can lag too, so a value provably still pre-write is re-read after each of [modifiedRereadDelaysMs];
        // if it never moves, the last value is kept.
        //   - replace: lagging = older than the time we SENT (whole seconds), or equal to the write response's value when
        //     that differs from what we sent (an upload restoring an OLDER copy sends a time below the pre-write stamp).
        //   - rename/move: lagging = equal to the time the item had before, as the server always stamps a new one.
    internal var modifiedRereadDelaysMs: List<Long> = listOf(300L, 600L, 1_000L)

    private suspend fun InternxtFile.afterReplace(sent: Instant): InternxtFile {
        val sentSecond = sent.truncatedTo(ChronoUnit.SECONDS)
        val responseSecond = modificationInstant?.truncatedTo(ChronoUnit.SECONDS)
        return withServerModified {
            it < sentSecond || (responseSecond != null && responseSecond != sentSecond && it == responseSecond)
        }
    }

    private suspend fun InternxtFile.afterMove(startedFrom: Instant?): InternxtFile =
        withServerModified { it == startedFrom || it == modificationInstant }

    private suspend fun InternxtFolder.afterMove(startedFrom: Instant?): InternxtFolder =
        copy(
            modificationTime =
                rereadModificationTime("folder", uuid, modificationTime, { it == startedFrom || it == modificationInstant }) {
                    api.getFolderMeta(uuid).modificationTime
                },
        )

    private suspend fun InternxtFile.withServerModified(isLagging: (Instant) -> Boolean): InternxtFile =
        copy(
            modificationTime =
                rereadModificationTime("file", uuid, modificationTime, isLagging) {
                    api.getFileMeta(uuid).modificationTime
                },
        )

        // The modificationTime to use: the first re-read value that is not [isLagging], else the last value read, else
        // [fallback] (the write response's) when the read is unavailable. Throws only on cancellation.
    private suspend fun rereadModificationTime(
        kind: String,
        uuid: String,
        fallback: String?,
        isLagging: (Instant) -> Boolean,
        read: suspend () -> String?,
    ): String? {
        var latest: String? = null
        try {
            latest = read() ?: return fallback
            for (delayMs in modifiedRereadDelaysMs) {
                val instant = tryParseInternxtInstant(latest)
                                // Unparseable counts as lagging; the last value read still wins.
                if (instant != null && !isLagging(instant)) return latest
                kotlinx.coroutines.delay(delayMs)
                latest = read() ?: return latest
            }
            val last = tryParseInternxtInstant(latest)
            if (last != null && isLagging(last)) {
                log.debug(
                    "#417: {} {} still reports the pre-write modified time {} after {} re-reads; keeping it",
                    kind,
                    uuid,
                    latest,
                    modifiedRereadDelaysMs.size,
                )
            }
            return latest
        } catch (ce: kotlinx.coroutines.CancellationException) {
            throw ce
        } catch (e: Exception) {
            LogPath.warn(
                log,
                "#417: re-reading {} {} after write failed ({}: {}); keeping the last known modified time",
                kind,
                uuid,
                e.nameAndStatus(),
                LogPath.atDebug(e.message),
            )
            return latest ?: fallback
        }
    }

        /**
     * Fast bootstrap: the server's clock as the cursor, without enumerating. Every file already on the remote stays
     * invisible until it next changes; uploads are unaffected. Internxt has no `?token=latest`, but its cursor is a
     * plain `updatedAt` time.
     */
    override suspend fun deltaFromLatest(scanContext: org.krost.unidrive.ScanContext?): CapabilityResult<DeltaPage> =
        CapabilityResult.Success(
            DeltaPage(
                items = emptyList(),
                cursor = serverNow().toString(),
                hasMore = false,
                complete = true,
            ),
        )

        /**
     * The instant a cursor is taken at, by the server's clock: a client clock more than [REWIND_CURSOR_SECONDS] ahead
     * would hide every change since the gather. From the `Date` header, fetched by [InternxtApiService.checkSession] if
     * none was seen; only without that the client clock.
     */
    private suspend fun serverNow(): Instant {
        api.serverNowOrNull()?.let { return it }
        try {
            api.checkSession()
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (e: Exception) {
            LogPath.warn(log, "No server time for the cursor ({}: {}), using the client clock", e.nameAndStatus(), LogPath.atDebug(e.message))
        }
        return api.serverNowOrNull() ?: Instant.now()
    }

    override suspend fun delta(
        cursor: String?,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        scanContext: org.krost.unidrive.ScanContext?,
    ): DeltaPage =
                // Only a full enumeration waits out a connect outage: it has a long listing to lose. A poll must fail fast, so
                // that an offline account is reported as such.
        if (cursor == null) {
            kotlinx.coroutines.withContext(EnumerationOutageRetry()) { deltaImpl(cursor, onPageProgress, scanContext) }
        } else {
            deltaImpl(cursor, onPageProgress, scanContext)
        }

    private suspend fun deltaImpl(
        cursor: String?,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        scanContext: org.krost.unidrive.ScanContext?,
    ): DeltaPage {
        listsBackups = scanContext?.backups == true
                // The next chunk of a staged full gather (see [GatherHandover]) is not a poll, whatever the cursor looks like.
        if (cursor != null && cursor.startsWith(GATHER_CURSOR_PREFIX)) return continueGather(cursor, onPageProgress, scanContext)
                // A walk that cannot be resumed (its rows are gone) hands the scan back to the listing it took over from, with
                // that listing's own marker.
        walkHandedBack(cursor, scanContext)?.let { return deltaImpl(cursor, onPageProgress, it) }
        foldersScanned.set(0)
        foldersSkipped.set(0)
                // A full enumeration of a scoped profile lists only the scope roots; an incremental delta stays account-wide and
                // the engine drops what is outside.
        val scopeRoots = scanContext?.scopeRoots.orEmpty()
        val onProgress = scanContext?.onProgress
        if (cursor == null && scopeRoots.isNotEmpty()) return scopedFullDelta(scopeRoots, onPageProgress, onProgress, scanContext = scanContext)
                // After a full gather found the account-wide listing unavailable, later full gathers skip it for a while: one
                // doomed attempt costs minutes of heavy load before the walk replaces it anyway. Full gathers only: a poll is one
                // cheap query, and a walk in its place costs a whole enumeration. In-process on purpose: a restart pays one
                // attempt to learn it again.
        if (cursor == null && Instant.now().isBefore(heavyListingsUnavailableUntil.get())) {
            log.warn("Account-wide listings unavailable until {}; walking the folder tree directly{}", heavyListingsUnavailableUntil.get(), if (scopeRoots.isEmpty()) "" else " of " + scopeRoots.joinToString(" ") { LogPath.of(it) })
            log.debug("Account-wide listings unavailable until {}; walking the folder tree directly{}", heavyListingsUnavailableUntil.get(), if (scopeRoots.isEmpty()) "" else " of $scopeRoots")
            return scopedFullDelta(scopeRoots.ifEmpty { listOf("/") }, onPageProgress, onProgress, scanContext = scanContext)
        }
                // A stored walk (of a failed listing, or of the window above) resumes from its staged rows, in a new process too;
                // the account-wide listing would leave them unused and pay the failing attempt again.
        if (resumesStoredWalk(cursor, scanContext)) {
            log.info("The stored scan is a walk of the folder tree; resuming the walk")
            return scopedFullDelta(listOf("/"), onPageProgress, onProgress, scanContext = scanContext)
        }
                // A full enumeration pages the cursor listings: the offset listing needs 25-56 s a page on a large account and
                // the gateway cuts at about two minutes. Only a server without them carries on with the offset listing.
        if (cursor == null) cursorFullDelta(onPageProgress, scanContext, onProgress)?.let { return it }
        val adjustedCursor = cursor?.let { rewindCursor(it) }
        val limit = InternxtConfig.LISTING_PAGE_SIZE
                // As drive-desktop: a full enumeration uses sort=uuid (stable offsets) and status=EXISTS (no tombstones, there
                // is no local state to diff). The offset listing of a poll, only the fallback without sync listings, uses
                // sort=updatedAt so the page max() advances, and status=ALL because tombstones ARE the delete signal.
        val sort = if (cursor == null) "uuid" else "updatedAt"
        val status = if (cursor == null) "EXISTS" else "ALL"

                // With a scanContext the engine stages pages in state.db; a resumed scan gets the fetched rows in resumedItems
                // and the stream offsets in resumeMarker.
        val resume = parseResumeOffsets(scanContext?.resumeMarker)
        val allFiles = mutableListOf<InternxtFile>()
        val allFolders = mutableListOf<InternxtFolder>()
                // Resumed rows carry no updatedAt, so they do not count for the cursor below.
        logRowsWithoutStoredObject(resumeOffsetRows(scanContext?.resumedItems ?: emptyList(), allFolders, allFiles), "offset listing")

                // One DeltaPage holds all pages, many minutes on a large account, so the heartbeat reports during the gather.
        val heartbeat = onPageProgress?.let { cb -> ScanHeartbeat(cb) }

                // Files and folders stream concurrently, each asking for up to 2 pages at a time. A heavy listing holds a permit
                // of the Drive budget for its request, and an enumeration runs as background work, which gets one of the two
                // permits (the other is kept for user requests): the listings of a gather run one after the other on the wire.
                // The API itself tolerates more (measured: throughput still scaled at concurrency 8 without a throttle).
                // The counts include the resumed rows, so the heartbeat total never decreases.
        val filesCount = AtomicInteger(allFiles.size)
        val foldersCount = AtomicInteger(allFolders.size)

        val combinedTotal: () -> Int = { filesCount.get() + foldersCount.get() }

                // One report per page of either stream, reading both counters.
        val reportAccountProgress: (() -> Unit)? =
            onProgress?.let { cb ->
                { cb(ScanProgress(items = combinedTotal(), listing = ScanProgress.LISTING_ACCOUNT)) }
            }
        reportAccountProgress?.invoke()

                // Coalesces page arrivals of both streams into one checkpoint write per page; a no-op without a scanContext.
        val persister =
            scanContext?.let { ctx ->
                PageBoundaryPersister(
                    persistPage = ctx.persistPage,
                    creds = authService.getValidCredentials(),
                    nextFilesOffset = resume.filesOffset,
                    nextFoldersOffset = resume.foldersOffset,
                )
            }

                // The account-wide offset listings are slow server-side on a large account (25-56 s a folder page, more for
                // files, growing with the row count, not the offset). A listing that fails as 500/503 (the gateway's 524 arrives
                // as a 503) means: walk the folder tree instead, as a scoped profile does anyway.
                //
                // The last page of each stream is kept as (offset, rows) and re-read afterwards to detect a moved listing.
        val lastFolderPage = java.util.concurrent.atomic.AtomicReference<Pair<Int, List<InternxtFolder>>?>(null)
        val lastFilePage = java.util.concurrent.atomic.AtomicReference<Pair<Int, List<InternxtFile>>?>(null)
        try {
            if (cursor != null) {
                                // The poll reads its changes through the sync listings (keyset, no status filter): a row changing
                                // mid-gather pushes no other past a page boundary, and tombstones arrive in the stream. Null: the server
                                // lacks them, and the offset listing below is the poll.
                cursorIncrementalDelta(cursor, onPageProgress, scanContext, onProgress)?.let { page ->
                                        // The sync listings answered: an earlier run of failures is over.
                    incrementalUnavailableSince.set(null)
                    return page
                }
            }
            coroutineScope {
                val foldersDeferred =
                    async {
                        speculativeFetchPages(
                            limit = limit,
                            runningCount = foldersCount,
                            heartbeat = heartbeat,
                            combinedTotal = combinedTotal,
                            reportProgress = reportAccountProgress,
                            label = "folders",
                            startOffset = resume.foldersOffset,
                            fetchPage = { offset -> api.listFolders(adjustedCursor, limit, offset, status, sort) },
                            onPage = { page, nextOffset ->
                                if (page.isNotEmpty()) lastFolderPage.set(nextOffset - page.size to page)
                                persister?.notifyFoldersPage(page, nextOffset)
                            },
                        )
                    }
                val filesResult: List<InternxtFile> =
                    speculativeFetchPages(
                        limit = limit,
                        runningCount = filesCount,
                        heartbeat = heartbeat,
                        combinedTotal = combinedTotal,
                        reportProgress = reportAccountProgress,
                        label = "files",
                        startOffset = resume.filesOffset,
                        fetchPage = { offset -> api.listFiles(adjustedCursor, limit, offset, status, sort) },
                        onPage = { page, nextOffset ->
                            if (page.isNotEmpty()) lastFilePage.set(nextOffset - page.size to page)
                            persister?.notifyFilesPage(page, nextOffset)
                        },
                    )
                allFiles.addAll(filesResult)
                allFolders.addAll(foldersDeferred.await())
            }
        } catch (e: InternxtApiException) {
            if (e.statusCode !in SERVER_UNAVAILABLE_STATUSES) throw e
            return unavailableListingFallback(e, cursor, scopeRoots, onPageProgress, onProgress, combinedTotal(), scanContext?.creatableRoots.orEmpty())
        }
                // The cheap listing answered: an earlier run of failures is over.
        if (cursor != null) incrementalUnavailableSince.set(null)

        val seenMax =
            (allFiles.mapNotNull { it.updatedAt } + allFolders.mapNotNull { it.updatedAt })
                .maxOrNull()
                // Only an incremental delta believes the engine's rows.
        val tracked = scanContext?.trackedRow.takeIf { cursor != null }
                // An offset listing is only as good as its stability: a row changing mid-gather moves in the updatedAt order and
                // the row at a page boundary is fetched by no page, while the promoted cursor steps over it. So the last page of
                // each stream is re-read. A shift inside an earlier page is not visible; the sync listings are the fix.
        val listingStable =
            lastPageStable(lastFolderPage.get(), { it.uuid }) { offset ->
                api.listFolders(adjustedCursor, limit, offset, status, sort)
            } &&
                lastPageStable(lastFilePage.get(), { it.uuid }) { offset ->
                    api.listFiles(adjustedCursor, limit, offset, status, sort)
                }
        return assembleOffsetDelta(allFiles, allFolders, seenMax, cursor, listingStable, onProgress, tracked)
    }

        // The account-wide listings answered unavailable: a poll fails fast and walks only after INCREMENTAL_WALK_AFTER; a
        // full gather walks at once and opens the skip window.
    private suspend fun unavailableListingFallback(
        e: InternxtApiException,
        cursor: String?,
        scopeRoots: List<String>,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        onProgress: ((ScanProgress) -> Unit)?,
        itemsSoFar: Int,
        creatableRoots: Set<String>,
    ): DeltaPage {
        if (cursor != null) {
                        // The poll's listing is one cheap query, the walk a whole enumeration, so a blip fails the poll and the next
                        // one asks again from the same cursor. But the walk is the only way out when the listing STAYS unavailable
                        // (an old cursor whose query the gateway keeps cutting), else the view freezes: after
                        // INCREMENTAL_WALK_AFTER the poll walks once.
            val now = clock()
            val since = incrementalUnavailableSince.updateAndGet { it ?: now }!!
            if (java.time.Duration.between(since, now) < INCREMENTAL_WALK_AFTER) throw e
            incrementalUnavailableSince.set(null)
            log.warn("Incremental listing unavailable since {} ({}: {}), walking the folder tree once{}", since, e.statusCode, e.javaClass.simpleName, if (scopeRoots.isEmpty()) "" else " of " + scopeRoots.joinToString(" ") { LogPath.of(it) })
            log.debug("Incremental listing unavailable since {} ({}: {}), walking the folder tree once{}", since, e.statusCode, e.message, if (scopeRoots.isEmpty()) "" else " of $scopeRoots")
                        // An incremental walk does not open the full-gather window.
            return scopedFullDelta(scopeRoots.ifEmpty { listOf("/") }, onPageProgress, onProgress, itemsSoFar, creatableRoots = creatableRoots)
        }
        // Only a full gather opens the window.
        heavyListingsUnavailableUntil.set(Instant.now().plus(LISTING_UNAVAILABLE_TTL))
        log.warn("Account-wide listing unavailable ({}: {}), falling back to the folder tree walk{}; skipping the account-wide attempt until {}", e.statusCode, e.javaClass.simpleName, if (scopeRoots.isEmpty()) "" else " of " + scopeRoots.joinToString(" ") { LogPath.of(it) }, heavyListingsUnavailableUntil.get())
        log.debug("Account-wide listing unavailable ({}: {}), falling back to the folder tree walk{}; skipping the account-wide attempt until {}", e.statusCode, e.message, if (scopeRoots.isEmpty()) "" else " of $scopeRoots", heavyListingsUnavailableUntil.get())
        return scopedFullDelta(scopeRoots.ifEmpty { listOf("/") }, onPageProgress, onProgress, itemsSoFar, creatableRoots = creatableRoots)
    }

        // The offset gather's DeltaPage. When the listing moved, a poll keeps its cursor and stays complete (an incomplete
        // page would latch a full re-list for a change the next poll re-reads anyway). A full gather is incomplete, or a row
        // it missed would be taken for gone.
    private suspend fun assembleOffsetDelta(
        allFiles: List<InternxtFile>,
        allFolders: List<InternxtFolder>,
        seenMax: String?,
        cursor: String?,
        stable: Boolean,
        onProgress: ((ScanProgress) -> Unit)?,
        tracked: ((String) -> CloudItem?)?,
    ): DeltaPage {
        if (stable) {
            return assembleFullDelta(allFiles, allFolders, advanceCursor(seenMax, cursor, api.serverNowOrNull()), onProgress = onProgress, listing = ScanProgress.LISTING_ACCOUNT, tracked = tracked, fullGather = cursor == null)
        }
        if (cursor != null) {
            log.warn("The offset listing moved while the poll ran; the cursor stays at {}, the next poll re-reads the window", cursor)
            return assembleFullDelta(allFiles, allFolders, cursor, onProgress = onProgress, listing = ScanProgress.LISTING_ACCOUNT, tracked = tracked, fullGather = false)
        }
        log.warn("The offset listing moved while the full gather ran; returning DeltaPage(complete=false)")
        return assembleFullDelta(allFiles, allFolders, advanceCursor(seenMax, null, api.serverNowOrNull()), onProgress = onProgress, listing = ScanProgress.LISTING_ACCOUNT, tracked = tracked, fullGather = true)
            .copy(complete = false)
    }

        // Re-reads a stream's last page: false when it no longer begins with the rows gathered, or the re-read fails. Rows
        // after them arrived at the end since and move nothing. Null [last] has no boundary to check.
    private suspend fun <T> lastPageStable(
        last: Pair<Int, List<T>>?,
        uuid: (T) -> String,
        refetch: suspend (offset: Int) -> List<T>,
    ): Boolean {
        val (offset, rows) = last ?: return true
        val again =
            try {
                refetch(offset)
            } catch (e: InternxtApiException) {
                LogPath.warn(
                    log,
                    "Re-reading the last page of the listing at offset {} failed ({} {}: {}); the gather is not trusted as complete",
                    offset,
                    e.javaClass.simpleName,
                    e.statusCode,
                    LogPath.atDebug(e.message),
                )
                return false
            }
        return again.take(rows.size).map(uuid).sorted() == rows.map(uuid).sorted()
    }

        // The incremental poll through the sync listings: both streams read by keyset from the rewound cursor, without a
        // status filter, so a changing row pushes no other past a page boundary. Trashed and deleted rows become tombstones;
        // a row without a status fails the poll (SyncRowWithoutStatus). The cursor is the newest updatedAt seen; a stream a
        // guard ended makes the page incomplete. Null when the server lacks the listings (404/405/501 on a first page);
        // any other failure propagates.
    private suspend fun cursorIncrementalDelta(
        cursor: String,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        scanContext: ScanContext?,
        onProgress: ((ScanProgress) -> Unit)?,
    ): DeltaPage? {
        val since = rewindCursor(cursor)
        val heartbeat = onPageProgress?.let { cb -> ScanHeartbeat(cb) }
        val lock = Mutex()
                // A row can turn up twice (old key, then new key at the tail): the later page wins.
        val files = LinkedHashMap<String, InternxtFile>()
        val folders = LinkedHashMap<String, InternxtFolder>()
        var maxSeen: String? = null
        fun report() {
            val total = files.size + folders.size
            heartbeat?.tick(total)
            onProgress?.invoke(ScanProgress(items = total, listing = ScanProgress.LISTING_CURSOR))
        }
        report()

        val cutShort: Boolean
        try {
            cutShort =
                coroutineScope {
                    val foldersEnd =
                        async {
                            pageCursorStream(
                                stream = "folders",
                                start = StreamPosition(),
                                fetch = { c -> api.getFoldersSync(updatedAt = since.takeIf { c == null }, cursor = c, status = null) },
                                onPage = { page, _ ->
                                    lock.withLock {
                                        page.forEach { folders[it.uuid] = it }
                                        maxSeen = seenThrough(maxSeen, page) { it.updatedAt }
                                        report()
                                    }
                                },
                            )
                        }
                    val filesEnd =
                        async {
                            pageCursorStream(
                                stream = "files",
                                start = StreamPosition(),
                                fetch = { c -> api.getFilesSync(updatedAt = since.takeIf { c == null }, cursor = c, status = null) },
                                onPage = { page, _ ->
                                    lock.withLock {
                                        page.forEach { files[it.uuid] = it }
                                        maxSeen = seenThrough(maxSeen, page) { it.updatedAt }
                                        report()
                                    }
                                },
                            )
                        }
                    StreamEnd.CUT_SHORT in listOf(foldersEnd.await(), filesEnd.await())
                }
        } catch (e: CursorListingUnavailable) {
            log.info("{}; the poll falls back to the offset listing", e.message)
            return null
        }

                // A poll re-delivers the rewound window; the unchanged folders above are answered by the engine's rows.
        val echoes = echoedFolders(folders.values, cursor, authService.getValidCredentials().rootFolderId, mnemonicOrNull(), scanContext?.trackedRow)
                // An echo skips the trash check only for a revision a check confirmed; a failed or capped check stays pending.
        val suppressed = echoes.filterTo(HashSet()) { verifiedEchoRevisions[it] == folders[it]?.updatedAt }
        val checked = HashSet<String>()
        val (verifiedFiles, reapedFolders) = reapLaggedDeletions(files.values.toList(), folders.values.filter { it.uuid !in suppressed }, checked)
        val verifiedFolders =
            reapedFolders.filter { folder ->
                val unchanged = folder.uuid in echoes && folder.uuid !in suppressed && folder.uuid in checked && !folder.deleted
                if (unchanged) folder.updatedAt?.let { verifiedEchoRevisions[folder.uuid] = it }
                !unchanged
            }
        val page =
            assembleFullDelta(
                verifiedFiles,
                verifiedFolders,
                advanceCursor(maxSeen, cursor, api.serverNowOrNull()),
                onProgress = onProgress,
                listing = ScanProgress.LISTING_CURSOR,
                tracked = scanContext?.trackedRow,
                fullGather = false,
            )
        if (!cutShort) return page
        log.warn(
            "A sync stream of the poll was cut short by a guard; returning DeltaPage(complete=false). " +
                "The next gather lists the drive instead of trusting the poll.",
        )
        return page.copy(complete = false)
    }

    internal val reapReports = LaggedReapReports() // one line per reaped row, once per row and run

        // The `/files` and `/folders` index lags a trash made in the web UI by an hour or more: the row arrives in the sync
        // stream with a new `updatedAt`, still `EXISTS`, neither `removed` nor `deleted`. The folder-contents endpoint shows
        // the trash at once (measured). So every changed live row is checked against its parent's content, and one the
        // folder no longer holds live is delivered as a tombstone. A failed content call concludes nothing. A full gather is
        // not checked: it would mean asking the whole drive folder by folder.
    private suspend fun reapLaggedDeletions(
        files: List<InternxtFile>,
        folders: List<InternxtFolder>,
        checked: MutableSet<String>? = null,
    ): Pair<List<InternxtFile>, List<InternxtFolder>> {
        val rootUuid = authService.getValidCredentials().rootFolderId
        val liveFiles = files.filter { it.isLive() }
        val liveFolders = folders.filter { it.isLive() }
        if (liveFiles.isEmpty() && liveFolders.isEmpty()) return files to folders
        val byParent = LinkedHashMap<String, MutableList<String>>()
        for (file in liveFiles) byParent.getOrPut(file.folderUuid ?: rootUuid) { mutableListOf() }.add(file.uuid)
        for (folder in liveFolders) byParent.getOrPut(folder.parentUuid ?: rootUuid) { mutableListOf() }.add(folder.uuid)
        val gone = HashSet<String>()
        val rowNames = HashMap<String, String?>()
        for (row in liveFiles) rowNames[row.uuid] = row.plainName ?: row.name
        for (row in liveFolders) rowNames[row.uuid] = row.plainName ?: row.name
                // One content call returns a whole folder (29k files: about 105 s), so the check is capped per poll.
        if (byParent.size > MAX_LAGGED_DELETION_PARENTS) {
            log.info(
                "The poll changed rows in {} folders; {} of them are checked for a lagging trash, the rest stay as the stream reported them",
                byParent.size,
                MAX_LAGGED_DELETION_PARENTS,
            )
        }
        for ((parent, uuids) in byParent.entries.take(MAX_LAGGED_DELETION_PARENTS)) {
            val content =
                try {
                    api.getFolderContents(parent)
                } catch (e: CancellationException) {
                    throw e // a cancelled poll ends; it must not read as "could not be read" and go on
                } catch (e: Exception) {
                    log.info(
                        "The content of folder {} could not be read for the trash check ({}); its changed rows stay as the stream reported them",
                        parent,
                        e.javaClass.simpleName,
                    )
                    continue
                }
            val heldLive = content.files.filter { it.isLive() }.mapTo(HashSet()) { it.uuid } +
                content.children.filter { it.isLive() }.mapTo(HashSet()) { it.uuid }
            checked?.addAll(uuids)
            reapReports.reaped(gone, uuids, rowNames, heldLive, content)
        }
        if (gone.isEmpty()) return files to folders
        return files.map { if (it.uuid in gone) it.copy(deleted = true) else it } to
            folders.map { if (it.uuid in gone) it.copy(deleted = true) else it }
    }

        // Timestamps are compared lexicographically, as cursors are (ISO-8601 with one suffix).
    private fun <T> seenThrough(
        seen: String?,
        rows: List<T>,
        updatedAt: (T) -> String?,
    ): String? {
        val newest = rows.mapNotNull(updatedAt).maxOrNull() ?: return seen
        return if (seen == null || newest > seen) newest else seen
    }

        // The DeltaPage of a full gather, for the offset and the cursor listing alike: a path for every item, items with
        // unresolvable ancestors dropped and counted. [ancestorRows] are trashed folders the listing saw: paths resolve from
        // them, and only unknown folders are asked for, before any path is built. [tracked] is state.db, for an incremental
        // delta only, and answers paths where [trackedAncestorRows] finds its rows believable.
    @Suppress("LongParameterList")
    private suspend fun assembleFullDelta(
        allFiles: Collection<InternxtFile>,
        allFolders: Collection<InternxtFolder>,
        cursor: String,
        ancestorRows: Map<String, InternxtFolder> = emptyMap(),
        onProgress: ((ScanProgress) -> Unit)? = null,
        listing: String? = null,
        tracked: ((String) -> CloudItem?)? = null,
        fullGather: Boolean = false,
    ): DeltaPage {
        val assembly =
            FullAssembly(
                allFolders = allFolders,
                fileParents = allFiles.asSequence().map { it.folderUuid },
                gathered = allFiles.size + allFolders.size,
                trackedFiles = allFiles,
                cursor = cursor,
                ancestorRows = ancestorRows,
                onProgress = onProgress,
                listing = listing,
                tracked = tracked,
                fullGather = fullGather,
            )
        assembly.prepare()
        val files = assembly.placeFiles(allFiles)
        val rest = assembly.finish()
        return rest.copy(items = files + rest.items)
    }

        // [assembleFullDelta] in three steps, so a gather that cannot hold its files places them a chunk at a time:
        // [prepare] resolves every folder first, [placeFiles] may be called repeatedly, [finish] places the folders and
        // trashed folders. Items come out as files, folders, trashed folders. [trackedFiles] are read only with [tracked].
    @Suppress("LongParameterList", "TooManyFunctions")
    private inner class FullAssembly(
        private val allFolders: Collection<InternxtFolder>,
        private val fileParents: Sequence<String?>,
        private val gathered: Int,
        private val trackedFiles: Collection<InternxtFile>,
        private val cursor: String,
        private val ancestorRows: Map<String, InternxtFolder>,
        private val onProgress: ((ScanProgress) -> Unit)?,
        private val listing: String?,
        private val tracked: ((String) -> CloudItem?)?,
        private val fullGather: Boolean,
    ) {
        private var rootUuid: String = ""

                // Fetched ancestors live only here: they resolve paths without being emitted as folder changes.
        private val folderMap = allFolders.associateByTo(mutableMapOf()) { it.uuid }

                // Each missing ancestor is fetched at most once, gone or not.
        private val unfetchableAncestors = mutableSetOf<String>()

                // Gone for good (404/410), not merely out of reach; a subset of [unfetchableAncestors], filled concurrently.
        private val goneAncestors: MutableSet<String> = ConcurrentHashMap.newKeySet()

                // An unresolvable ancestor drops its descendants, counted, never a throw out of delta(). Gone (404/410): they are
                // unreachable and the pass is still complete. Any other failure may be over next pass, so complete=false. A meta
                // the model cannot read is of the second kind (the same body comes back).
                // [treeTops]: only a fetched meta proves that a folder has no parent; a staged or state.db row says null for a
                // folder below the root too.
        private val treeTops: MutableSet<String> = ConcurrentHashMap.newKeySet()
        private val fetchAncestor: suspend (String) -> InternxtFolder? = { uuid ->
            try {
                api.getFolderMeta(uuid).also { if (it.parentUuid == null && uuid != rootUuid) treeTops.add(uuid) }
            } catch (e: InternxtApiException) {
                if (e.statusCode in PERMANENT_ABSENCE_STATUSES) {
                    goneAncestors.add(uuid)
                    log.debug("Ancestor folder {} is gone ({}); its descendants are unreachable this pass", uuid, e.statusCode)
                } else {
                    log.warn("Ancestor folder {} unfetchable ({}); dropping its descendants this pass", uuid, e.statusCode)
                }
                null
            } catch (e: InternxtUnreadableResponse) {
                log.warn("{} (server request id {}); dropping its descendants this pass", e.message, e.requestId ?: "not sent")
                null
            }
        }
        private var nameDecryptor: String? = null
        private var rowsSeen: Map<String, InternxtFolder> = emptyMap()
        private lateinit var trashed: TrashChains

                // Why each item left out was left out.
        private val unreachable = UnreachableItems()
        private var filesDropped = 0
        private var foldersDropped = 0
        private val outsideItems = OutsideDriveItems()

                // Items of backup devices, and those devices; the device list is asked only once a tree of its own is met.
        private val backupIds = HashSet<String>()
        private val backupDevicesMet = HashSet<String>()

                // [listBackups] is [listsBackups] at the start of the pass.
        private val listBackups = listsBackups
        private val listedIds = HashSet<String>()
        private val devicesListed = HashSet<String>()

                // Chains already walked by [seedInsideDriveChains].
        private val seededInside = HashSet<String>()
        private var deviceListing: DeviceListing? = null
        private val censusFiles = HashMap<String, Int>()
        private val censusFolders = HashMap<String, Int>()
        private var inTrash = 0
        private var foldersInTrash = 0

        suspend fun prepare() {
            rootUuid = authService.getValidCredentials().rootFolderId
                        // What the folder cache holds for the folders named here is from before: another device's
                        // `mv docs old-docs; mkdir docs` must not keep sending uploads to the old folder.
            folderCache.invalidateFolders(allFolders.map { it.uuid })
            allFolders.filter { it.updatedAt != null && it.parentUuid == null && it.uuid != rootUuid }.mapTo(treeTops) { it.uuid }
                        // Folders last, so that path collisions in gatherRemoteChanges resolve in favour of folders.
            nameDecryptor = mnemonicOrNull()
                        // All folders on every path are found before the first path, a few fetches at a time; rows the engine
                        // tracks and this pass does not contradict answer them too.
            val trackedRows = tracked?.let { trackedAncestorRows(trackedFiles, allFolders, folderMap, ancestorRows, rootUuid, it) }.orEmpty()
            rowsSeen = if (trackedRows.isEmpty()) ancestorRows else trackedRows + ancestorRows
            val resolution =
                resolveAncestors(
                    parents = fileParents + allFolders.asSequence().map { it.parentUuid },
                    folderMap = folderMap,
                    ancestors = rowsSeen,
                    rootUuid = rootUuid,
                    unfetchable = unfetchableAncestors,
                    fetchFolder = fetchAncestor,
                ) { done, total ->
                    onProgress?.invoke(ScanProgress(items = gathered, listing = listing, pathsDone = done, pathsTotal = total))
                }
            if (resolution.needed > 0) {
                log.info(
                    "Resolved the paths of {} items: {} folders were not in the listing, {} came from rows it saw ({} of them rows state.db tracks), {} were fetched, {} could not be",
                    gathered,
                    resolution.needed,
                    resolution.fromRows,
                    trackedRows.keys.count { it in folderMap },
                    resolution.fetched,
                    resolution.unfetchable,
                )
            }
            trashed = TrashChains(folderMap, rootUuid)
        }

        /** The items of [files], each with its path; the ones whose folders cannot be resolved are left out and counted. */
        suspend fun placeFiles(files: Collection<InternxtFile>): List<CloudItem> {
            val raw = files.map { it.toDeltaCloudItem(folderMap, rootUuid, unfetchableAncestors, fetchAncestor, rowsSeen, nameDecryptor) }
            files.zip(raw).forEach { (file, item) ->
                if (item != null) return@forEach
                val gone = goneAncestorOf(file.folderUuid, folderMap, rowsSeen, rootUuid, unfetchableAncestors, goneAncestors)
                if (gone != null) unreachable.add(file.uuid, gone, isFolder = false) else filesDropped++
            }
            return keepInDrive(files.zip(raw).mapNotNull { (file, item) -> item?.markIfTrashed(trashed, file.folderUuid) })
        }

                // A full gather asks for the backup devices once; a poll takes those of the last full gather.
        private suspend fun devices(): DeviceListing =
            deviceListing
                ?: (if (fullGather) readBackupDevices() else DeviceListing.Listed(backupDevices, shownBackupDevices)).also { deviceListing = it }

                // Listed devices met as tree tops. An unreadable list leaves the devices the last full gather confirmed.
        private suspend fun confirmedDevices(): Set<String> {
            val listed =
                when (val listing = devices()) {
                    is DeviceListing.Listed -> listing.uuids
                    DeviceListing.NotEnabled -> emptySet()
                    is DeviceListing.Failed -> backupDevices
                }
            return listed.filterTo(HashSet()) { it in treeTops }
        }

                // Of those, the ones the account shows.
        private suspend fun shownDevices(): Set<String> {
            val shown =
                when (val listing = devices()) {
                    is DeviceListing.Listed -> listing.shown
                    DeviceListing.NotEnabled -> emptySet()
                    is DeviceListing.Failed -> shownBackupDevices
                }
            return shown.filterTo(HashSet()) { it in treeTops }
        }

                // Counted under the top of the item's tree.
        private fun topOf(item: CloudItem): String? = if (item.id in treeTops) item.id else treeTopOf(item.parentId, folderMap, rootUuid, treeTops)

        private fun count(item: CloudItem) {
            val top = topOf(item) ?: return
            (if (item.isFolder) censusFolders else censusFiles).merge(top, 1, Int::plus)
        }

        /** The folders, then the trashed folders the placed items hang below, and what the whole pass left out. */
        suspend fun finish(): DeltaPage {
            val rawFolders =
                allFolders.map { it.toDeltaCloudItem(folderMap, rootUuid, unfetchableAncestors, fetchAncestor, rowsSeen, nameDecryptor) }
            allFolders.zip(rawFolders).forEach { (folder, item) ->
                if (item != null) return@forEach
                val gone = goneAncestorOf(folder.parentUuid, folderMap, rowsSeen, rootUuid, unfetchableAncestors, goneAncestors)
                if (gone != null) unreachable.add(folder.uuid, gone, isFolder = true) else foldersDropped++
            }
            val placed =
                allFolders.zip(rawFolders).mapNotNull { (folder, item) -> item?.markIfTrashed(trashed, folder.parentUuid) } +
                    trashedFolderItems(trashed, allFolders.mapTo(HashSet()) { it.uuid }) { folder ->
                        folder.toDeltaCloudItem(folderMap, rootUuid, unfetchableAncestors, fetchAncestor, rowsSeen, nameDecryptor)
                    }
            val items = keepInDrive(placed)
            if (treeTops.isNotEmpty()) {
                log.info(
                    "Internxt delta gather: {} item(s) sit below {} folder(s) outside the drive (trees of their own, such as device backups), " +
                        "{} of them in {} backup device(s); {} are listed as read-only backups, the rest are left out, and none is written to",
                    outsideItems.size,
                    treeTops.size,
                    backupIds.size,
                    backupDevicesMet.size,
                    listedIds.size,
                )
            }
            if (fullGather) {
                logTreeTops(censusFiles, censusFolders, treeTops, if (treeTops.isEmpty()) null else devices())
                                // What the next writes and polls go by.
                if (treeTops.isEmpty()) {
                    backupDevices = emptySet()
                    shownBackupDevices = emptySet()
                } else if (deviceListing !is DeviceListing.Failed) {
                    backupDevices = confirmedDevices()
                    shownBackupDevices = shownDevices()
                }
            }
            if (inTrash > 0) {
                log.info("{} items sit in the trash ({} of them trashed folders); they are reported as trashed", inTrash, foldersInTrash)
            }
            val skipped = foldersSkipped.get()
            if (skipped > 0) {
                log.warn(
                    "Internxt delta gather skipped {} folder(s) due to 500/503; " +
                        "returning DeltaPage(complete=false). detectMissingAfterFullSync will be suppressed.",
                    skipped,
                )
            }
            val ancestorDrops = filesDropped + foldersDropped
            if (ancestorDrops > 0) {
                log.warn(
                    "Internxt delta gather dropped {} item(s) ({} file(s), {} folder(s)) " +
                        "whose ancestor folder could not be resolved even after re-fetch " +
                        "(unavailable / unreadable); returning DeltaPage(complete=false). " +
                        "Dropped items recover when their ancestors answer again or via --reset.",
                    ancestorDrops,
                    filesDropped,
                    foldersDropped,
                )
            }
                        // One line for all. They are not deleted (the server still lists them), so the engine leaves their rows.
            if (unreachable.count > 0) {
                log.info(
                    "Internxt delta gather: {} item(s) ({} file(s), {} folder(s)) sit below {} folder(s) that no longer exist " +
                        "(HTTP 404 / 410); they are unreachable, not deleted, and the pass is complete without them.",
                    unreachable.count,
                    unreachable.files,
                    unreachable.folders,
                    unreachable.goneFolders.size,
                )
            }
            val (outsideIds, outsideTops) = outsideItems.without(listedIds)
            return DeltaPage(
                items = items,
                cursor = cursor,
                hasMore = false,
                complete = skipped == 0 && ancestorDrops == 0,
                unreachableIds = if (outsideIds.isEmpty()) unreachable.ids else unreachable.ids + outsideIds,
                outsideRootIds = outsideIds,
                outsideRootFolders = outsideTops,
            )
        }

                // Items of a tree of its own would get a path at the sync root (`/<device>/...`), be ordinary writable rows and
                // merge by name into a real top-level folder. They are left out and named unreachable: the engine keeps its rows,
                // deletes nothing locally, creates none. A pass that lists backups hands over, marked, those of a shown device and
                // that device's folder; the engine places them apart.
        private suspend fun keepInDrive(placed: List<CloudItem>): List<CloudItem> {
            val outside = outsideDriveItems(placed, treeTops, folderMap, rootUuid)
            val listed = ArrayList<CloudItem>()
            if (outside.isNotEmpty()) {
                val outsidePlaced = placed.filter { it.id in outside }
                outsidePlaced.forEach { outsideItems.add(it.id, topOf(it)) }
                if (fullGather) outsidePlaced.forEach(::count)
                val trees = BackupTrees(confirmedDevices(), folderMap, rootUuid)
                val shown = if (listBackups) shownDevices() else emptySet()
                for (item in trees.mark(outsidePlaced)) {
                    if (!item.backup) continue
                    backupIds.add(item.id)
                    val device = trees.deviceOf(item) ?: continue
                    backupDevicesMet.add(device)
                    if (device !in shown) continue
                    listed += item
                    if (item.id == device) devicesListed.add(device)
                }
                listed += deviceFolders(listed.mapNotNull(trees::deviceOf))
                listed.mapTo(listedIds) { it.id }
            }
            val items = if (outside.isEmpty()) placed else placed.filter { it.id !in outside } + listed
            seedInsideDriveChains(items, folderMap, rootUuid, seededInside)
            for (item in items) {
                if (!item.trashed) continue
                inTrash++
                if (item.isFolder) foldersInTrash++
            }
            return items
        }

                // Each device as a backup item at `/<device>`: the folder its items hang from, which no listing stream returns.
        private suspend fun deviceFolders(devices: Collection<String>): List<CloudItem> =
            devices.distinct().filter { devicesListed.add(it) }.mapNotNull { uuid ->
                folderMap[uuid]
                    ?.toDeltaCloudItem(folderMap, rootUuid, unfetchableAncestors, fetchAncestor, rowsSeen, nameDecryptor)
                    ?.copy(backup = true, parentId = null)
            }
    }

    // The ids of the [items] that are the top of a tree of its own ([treeTops]) or hang below one.
    private fun outsideDriveItems(
        items: List<CloudItem>,
        treeTops: Set<String>,
        folderMap: Map<String, InternxtFolder>,
        rootUuid: String,
    ): Set<String> {
        if (treeTops.isEmpty()) return emptySet()
        outsideDriveFolders.addAll(treeTops)
        return items.asSequence().filter { it.id in treeTops || treeTopOf(it.parentId, folderMap, rootUuid, treeTops) != null }.mapTo(HashSet()) { it.id }
    }

        // One line per full gather: the items below each tree of its own, by the top folder's uuid, and which tops are backup
        // devices. Never a name or a path, as these logs get shared. A device list that cannot be read never fails a gather.
    private fun logTreeTops(
        files: Map<String, Int>,
        folders: Map<String, Int>,
        treeTops: Set<String>,
        listing: DeviceListing?,
    ) {
        if (treeTops.isEmpty()) {
            log.info("Internxt full gather: no item hangs below a folder without a parent other than the drive root")
            return
        }
        val ordered =
            treeTops.sortedWith(compareByDescending<String> { (files[it] ?: 0) + (folders[it] ?: 0) }.thenBy { it })
        val tops = ordered.joinToString(", ") { "$it: ${files[it] ?: 0} files, ${folders[it] ?: 0} folders" }
        val devices =
            when (listing) {
                null, DeviceListing.NotEnabled -> "backups are not enabled for the account"
                is DeviceListing.Failed -> "the backup devices could not be listed (${listing.reason})"
                is DeviceListing.Listed -> {
                    val matched = ordered.filter { it in listing.uuids }
                    val summary =
                        "${matched.size} of the tops are among the ${listing.uuids.size} backup device folder(s) the account lists"
                    if (matched.isEmpty()) summary else "$summary: ${matched.joinToString(", ")}"
                }
            }
        log.info(
            "Internxt full gather: {} file(s) and {} folder(s) hang below {} folder(s) without a parent other than the drive root " +
                "[{}]; {}",
            files.values.sum(),
            folders.values.sum(),
            treeTops.size,
            tops,
            devices,
        )
    }

        // Uuids only, never names; a failure carries only its HTTP status or exception class.
    private sealed interface DeviceListing {
                // [shown]: the subset the account shows.
        data class Listed(
            val uuids: Set<String>,
            val shown: Set<String> = uuids,
        ) : DeviceListing

        data object NotEnabled : DeviceListing

        data class Failed(
            val reason: String,
        ) : DeviceListing
    }

        // A failure here does not fail the gather.
    private suspend fun readBackupDevices(): DeviceListing =
        try {
            api.getBackupDevices()?.let { list ->
                DeviceListing.Listed(list.mapTo(LinkedHashSet()) { it.uuid }, list.filter { it.shown }.mapTo(LinkedHashSet()) { it.uuid })
            } ?: DeviceListing.NotEnabled
        } catch (ce: kotlinx.coroutines.CancellationException) {
            throw ce
        } catch (e: Exception) {
            DeviceListing.Failed((e as? InternxtApiException)?.statusCode?.let { "HTTP $it" } ?: e.javaClass.simpleName)
        }

        // A live item below a trashed folder keeps its path and is marked trashed, so the engine puts it under the trash
        // namespace. A tombstone stays one.
    private fun CloudItem.markIfTrashed(
        chains: TrashChains,
        parentUuid: String?,
    ): CloudItem = if (!deleted && chains.contains(parentUuid)) copy(trashed = true) else this

        // The trashed folders a live item hangs below, as items of the trash namespace, which could not reach it otherwise.
        // One already in the page stays the deletion it is.
    private suspend fun trashedFolderItems(
        chains: TrashChains,
        inPage: Set<String>,
        itemOf: suspend (InternxtFolder) -> CloudItem?,
    ): List<CloudItem> =
        chains.trashedFolders
            .filter { it.uuid !in inPage }
            .mapNotNull { folder -> itemOf(folder)?.copy(deleted = false, trashed = true) }

        // None of this can be resumed by the cursor listing; the engine clears the staging when the enumeration completes.
    private fun logFreshCursorStart(
        marker: String?,
        hasStagedRows: Boolean,
    ) {
        if (marker != null || hasStagedRows) {
            log.info(
                "The stored scan (marker {}, staged rows: {}) is not one the cursor listing can resume; listing from the start",
                marker?.take(60),
                hasStagedRows,
            )
        } else {
            log.info("Listing the whole drive by cursor: folders and files, one request at a time each")
        }
    }

    // ---- a full gather that hands its files over from the staging ----
    //
        // Holding every file of a large account (245k items) until the last page had the remote tree in the heap twice. With
        // a readable staging (ScanContext.stagedPage) the gather keeps only what paths need: the folders, the parents of the
        // files and the rows to forget. Each file page is staged with both cursors and released; afterwards the files are read
        // back a page at a time and handed over as pages of their own (hasMore), the last one carrying the folders. A crash
        // leaves staged pages and cursors to resume from; a row staged twice keeps the later version.

    /** What the cursor listing keeps of the files of a gather whose files wait in the staging. */
    private class GatherStream(
        val id: String,
                // True for a resumed listing: rows without a payload (staged earlier) belong to the gather they are resumed into.
        private val legacyRows: Boolean,
    ) {
        /** The folders the staged files hang below, as the listing named them (null: no folder named). */
        val parents = HashSet<String?>()

                // Files an unfiltered page delivered as not live: their staged rows are not handed over unless live again later.
        private val gone = HashSet<String>()

        /** The rows staged so far; a row delivered twice is counted twice, so it is a progress figure and no more. */
        var staged = 0
            private set

        fun pageIn(
            live: List<InternxtFile>,
            notLive: List<InternxtFile>,
        ) {
            for (f in notLive) gone.add(f.uuid)
            for (f in live) {
                gone.remove(f.uuid)
                parents.add(f.folderUuid)
            }
            staged += live.size
        }

        fun resumed(row: CloudItem) {
            parents.add(row.parentId)
            staged++
        }

        /** The file of [row] to hand over, or null for a row that is no file of this gather. */
        fun fileOf(row: CloudItem): InternxtFile? {
            if (row.isFolder || !isCursorStaged(row) || row.id in gone) return null
            val payload = stagedFilePayloadOf(row)
            return when {
                payload != null -> payload.file.takeIf { payload.gather == id }
                legacyRows -> row.toResumedFile()
                else -> null
            }
        }
    }

    /** A finished listing whose files are handed over in chunks: the paths it builds them with, and where the hand-over stands. */
    private inner class GatherHandover(
        val stream: GatherStream,
        val assembly: FullAssembly,
        val stagedPage: (afterId: String?, limit: Int) -> List<CloudItem>,
        val cutShort: Boolean,
    ) {
        val id: String = java.util.UUID.randomUUID().toString()
        var after: String? = null
    }

        // Rows staged before they carried their stored object have no contentId until the file changes. Said once per resume.
    private fun logRowsWithoutStoredObject(
        count: Int,
        listing: String,
    ) {
        if (count == 0) return
        log.info("{} files resumed from rows the {} staged before they named the stored object: delivered without a content id", count, listing)
    }

        // Staged rows back into the gather; with a [stream] the files are only recorded there.
    private fun resumeFrom(
        resume: CursorResume,
        staged: Iterable<CloudItem>,
        stream: GatherStream?,
        folders: MutableMap<String, InternxtFolder>,
        files: MutableMap<String, InternxtFile>,
        ancestors: MutableMap<String, InternxtFolder>,
    ): Int {
        var withoutObject = 0
        for (row in staged.asSequence().filter { isCursorStaged(it) || it.hash == CURSOR_ANCESTOR_TAG }) {
            if (namesNoStoredObject(row)) withoutObject++
            when {
                row.hash == CURSOR_ANCESTOR_TAG -> ancestors[row.id] = row.toResumedAncestor()
                row.isFolder -> folders[row.id] = row.toResumedFolder()
                stream != null -> stream.resumed(row)
                else -> files[row.id] = row.resumedFile(resume.marker.startedAt)
            }
        }
        return withoutObject
    }

        // Into [files], or into [stream] for a hand-over.
    private fun keepFilePage(
        stream: GatherStream?,
        files: MutableMap<String, InternxtFile>,
        live: List<InternxtFile>,
        gone: List<InternxtFile>,
    ) {
        if (stream != null) {
            stream.pageIn(live, gone)
            return
        }
        for (f in gone) files.remove(f.uuid)
        for (f in live) files[f.uuid] = f
    }

        // Paths are built a chunk at a time from the folders in hand.
    @Suppress("LongParameterList")
    private suspend fun startHandover(
        stream: GatherStream,
        readBack: (afterId: String?, limit: Int) -> List<CloudItem>,
        folders: List<InternxtFolder>,
        ancestors: Map<String, InternxtFolder>,
        startedAt: String,
        onProgress: ((ScanProgress) -> Unit)?,
        cutShort: Boolean,
    ): DeltaPage {
        val assembly =
            FullAssembly(
                allFolders = folders,
                fileParents = stream.parents.asSequence(),
                gathered = folders.size + stream.staged,
                trackedFiles = emptyList(),
                cursor = startedAt,
                ancestorRows = ancestors,
                onProgress = onProgress,
                listing = ScanProgress.LISTING_CURSOR,
                tracked = null,
                fullGather = true,
            )
        assembly.prepare()
        val handover = GatherHandover(stream, assembly, readBack, cutShort)
        gatherHandover.set(handover)
        return nextGatherChunk(handover)
    }

        // With a [stream] the row carries the file's payload.
    private fun InternxtFile.toStagedFileRow(
        rootUuid: String,
        stream: GatherStream?,
    ): CloudItem =
        toStagedCloudItem(rootUuid).copy(
            hash = stagedFileTag(CURSOR_FILE_PREFIX, this),
            version = if (stream != null) stagedFilePayload(stream.id, this) else stagedFileId(this),
        )

        // The next chunk: files of the next staging page; the last also carries the folders and the drops. A page without
        // files (folder rows sort among them by uuid) is passed over, so no chunk before the last is empty.
    private suspend fun nextGatherChunk(handover: GatherHandover): DeltaPage {
        while (true) {
            val rows = withContext(Dispatchers.IO) { handover.stagedPage(handover.after, gatherChunkRows) }
            if (rows.isNotEmpty()) handover.after = rows.last().id
            val last = rows.size < gatherChunkRows
            val files = rows.mapNotNull(handover.stream::fileOf)
            if (files.isEmpty() && !last) continue
            if (files.size > gatherPeakFileRows) gatherPeakFileRows = files.size
            val items = handover.assembly.placeFiles(files)
            if (!last) return DeltaPage(items = items, cursor = GATHER_CURSOR_PREFIX + handover.id, hasMore = true)
            val rest = handover.assembly.finish()
            gatherHandover.compareAndSet(handover, null)
            val page = rest.copy(items = items + rest.items)
            if (!handover.cutShort) return page
            log.warn(
                "A cursor stream was cut short by a guard; returning DeltaPage(complete=false). " +
                    "detectMissingAfterFullSync will be suppressed.",
            )
            return page.copy(complete = false)
        }
    }

        // A provider that does not hold the hand-over (rebuilt, or replaced by another full gather) lists the drive again,
        // resuming from the stored cursors.
    private suspend fun continueGather(
        cursor: String,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        scanContext: ScanContext?,
    ): DeltaPage {
        val handover = gatherHandover.get()
        if (handover != null && cursor == GATHER_CURSOR_PREFIX + handover.id) return nextGatherChunk(handover)
        log.warn("The continuation {} of a full gather is not one this provider holds; listing the drive again", cursor)
        return delta(null, onPageProgress, scanContext)
    }

    private val gatherHandover = java.util.concurrent.atomic.AtomicReference<GatherHandover?>(null)

    // How many staged rows are read back for one chunk of a hand-over.
    @Volatile
    internal var gatherChunkRows: Int = InternxtConfig.LISTING_PAGE_SIZE

        // The most files one chunk has held: the measure of the memory bound (a test reads it).
    @Volatile
    internal var gatherPeakFileRows: Int = 0

        // The full enumeration by the cursor listings. Folders and files run at once, each one request at a time. Every page
        // is staged with a marker holding both cursors, so a killed attempt continues from them. Items are deduplicated by
        // uuid, the later winning: the keyset is (updatedAt, uuid), so a changing item turns up again further on.
        //
        // Null when the server has no cursor endpoints (404/405/501 on a stream's first page): the offset listing carries on,
        // marker and staged rows stay. A server-side failure (5xx, the gateway's 524 at about 125 s, a cut connection as 0 or
        // 503) hands the gather to the folder tree walk and skips the account-wide listings for the TTL, as the same page
        // fails every time. The walk carries the cursor marker in its own; one that cannot resume gives the scan back. A
        // client error ends with an exception, marker intact: a walk cannot fix it.
        //
        // The page's cursor is the instant the enumeration began (kept across a resume), not the newest updatedAt, as the
        // streams end at different times. A stream a guard cut short makes the page incomplete.
        //
        // A stream that failed twice on one cursor with a timeout-like status continues from an updatedAt a little before it,
        // without the status filter (see pageStreamWithFallback). Rows not live are dropped, and leave what an earlier page
        // stored; a staged copy can return after a restart, which the next incremental delta reports as a tombstone. Trashed
        // folders among them are kept as ancestor-only records, never items, to answer paths.
        //
        // Scoped profiles walk instead: this listing cannot be narrowed to a subtree.
    private suspend fun cursorFullDelta(
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        scanContext: ScanContext?,
        onProgress: ((ScanProgress) -> Unit)?,
    ): DeltaPage? {
        val begun = System.nanoTime()
        val rootUuid = authService.getValidCredentials().rootFolderId
        val staged = (scanContext?.resumedItems ?: emptyList())
        val resume = cursorResumeOf(scanContext?.resumeMarker, staged)
        val startedAt = resume?.marker?.startedAt ?: serverNow().toString()
        var foldersAt = resume?.marker?.folders ?: StreamPosition()
        var filesAt = resume?.marker?.files ?: StreamPosition()
        val folders = LinkedHashMap<String, InternxtFolder>()
        val files = LinkedHashMap<String, InternxtFile>()
                // Without a staging to read back from, the files stay in [files].
        val readBack = scanContext?.stagedPage
        val stream = if (readBack != null) GatherStream(startedAt, legacyRows = resume != null) else null
                // Trashed folders from unfiltered pages: no items, but they answer paths. Staged, so a restart keeps them.
        val ancestors = LinkedHashMap<String, InternxtFolder>()
        if (resume == null) {
            logFreshCursorStart(scanContext?.resumeMarker, staged.any())
        } else {
            logRowsWithoutStoredObject(resumeFrom(resume, staged, stream, folders, files, ancestors), "cursor listing")
            log.info(
                "Resuming the cursor listing begun {}: folders {}, files {}, {} staged rows, {} ancestor-only rows",
                startedAt,
                describeResume(foldersAt),
                describeResume(filesAt),
                folders.size + (stream?.staged ?: files.size),
                ancestors.size,
            )
        }

        val persist = scanContext?.persistPage
        val lock = Mutex()
        val heartbeat = onPageProgress?.let { cb -> ScanHeartbeat(cb) }

                // Read under the lock, so reports arrive in order. An unfiltered page can lower the count by the few rows that
                // turn out not live.
        fun report() {
            val total = folders.size + (stream?.staged ?: files.size)
            heartbeat?.tick(total)
            onProgress?.invoke(ScanProgress(items = total, listing = ScanProgress.LISTING_CURSOR))
        }
        report()

        val cutShort =
            try {
                coroutineScope {
                    val foldersEnd =
                        async {
                            pageStreamWithFallback(
                                stream = "folders",
                                start = foldersAt,
                                fetch = { r -> api.getFoldersSync(updatedAt = r.updatedAt, cursor = r.cursor, status = r.status) },
                                onPage = { page, at ->
                                    lock.withLock {
                                        val rows = keepFolderPage(page, at.unfiltered, folders, ancestors, rootUuid)
                                        foldersAt = at
                                        persist?.invoke(rows, cursorMarker(startedAt, foldersAt, filesAt))
                                        report()
                                    }
                                },
                                onPosition = { at ->
                                    lock.withLock {
                                        foldersAt = at
                                        persist?.invoke(emptyList(), cursorMarker(startedAt, foldersAt, filesAt))
                                    }
                                },
                            )
                        }
                    val filesEnd =
                        async {
                            pageStreamWithFallback(
                                stream = "files",
                                start = filesAt,
                                fetch = { r -> api.getFilesSync(updatedAt = r.updatedAt, cursor = r.cursor, status = r.status) },
                                onPage = { page, at ->
                                    lock.withLock {
                                        val (live, gone) = page.partitionLive(at.unfiltered) { it.isLive() }
                                        keepFilePage(stream, files, live, gone)
                                        filesAt = at
                                        persist?.invoke(live.map { it.toStagedFileRow(rootUuid, stream) }, cursorMarker(startedAt, foldersAt, filesAt))
                                        report()
                                    }
                                },
                                onPosition = { at ->
                                    lock.withLock {
                                        filesAt = at
                                        persist?.invoke(emptyList(), cursorMarker(startedAt, foldersAt, filesAt))
                                    }
                                },
                            )
                        }
                    StreamEnd.CUT_SHORT in listOf(foldersEnd.await(), filesEnd.await())
                }
            } catch (e: CursorListingUnavailable) {
                log.warn("{}; falling back to the offset listing", e.message)
                return null
            } catch (e: InternxtApiException) {
                if (!isServerSideListingFailure(e.statusCode)) throw e
                heavyListingsUnavailableUntil.set(Instant.now().plus(LISTING_UNAVAILABLE_TTL))
                LogPath.warn(log, "The cursor listing failed server-side ({} {}: {}), falling back to the folder tree walk; " + "skipping the account-wide listings until {}", e.nameAndStatus(), e.statusCode, LogPath.atDebug(e.message), heavyListingsUnavailableUntil.get())
                                // The walk's marker carries the cursor marker along ([TreeMarker.takenOverFrom]); the cursor rows stay.
                return scopedFullDelta(
                    scanContext?.scopeRoots.orEmpty().ifEmpty { listOf("/") },
                    onPageProgress,
                    onProgress,
                    folders.size + (stream?.staged ?: files.size),
                    scanContext = scanContext?.copy(resumeMarker = cursorMarker(startedAt, foldersAt, filesAt)),
                )
            }

        log.info(
            "Cursor listing finished in {} s: {} folders, {} files",
            (System.nanoTime() - begun) / 1_000_000_000L,
            folders.size,
            stream?.staged ?: files.size,
        )
        if (stream != null && readBack != null) {
            return startHandover(stream, readBack, folders.values.toList(), ancestors, startedAt, onProgress, cutShort)
        }
        val page = assembleFullDelta(files.values.toList(), folders.values.toList(), startedAt, ancestors, onProgress, ScanProgress.LISTING_CURSOR, fullGather = true)
        if (!cutShort) return page
        log.warn(
            "A cursor stream was cut short by a guard; returning DeltaPage(complete=false). " +
                "detectMissingAfterFullSync will be suppressed.",
        )
        return page.copy(complete = false)
    }

        // The combined content call dies server-side for a folder whose one body the gateway cannot deliver. On a 5xx the
        // folder is listed through the paged endpoints instead of skipped: its files would otherwise be lost to the walk, and
        // a poll cannot pick them up later as their updatedAt is old. A failing fallback propagates, so the caller still
        // counts the folder as skipped and the gather as incomplete.
    private suspend fun folderContentsWithPerPageFallback(folderUuid: String): FolderContentResponse =
        try {
            api.getFolderContents(folderUuid)
        } catch (e: InternxtApiException) {
            if (e.statusCode < 500 && e.statusCode != 0) throw e
            log.warn(
                "Folder {} content call failed ({}); listing it through the paginated per-folder endpoints",
                folderUuid,
                e.statusCode,
            )
            api.getFolderContentsPaged(folderUuid)
        }

        // A full gather whose stored marker is a walk's.
    private fun resumesStoredWalk(
        cursor: String?,
        scanContext: ScanContext?,
    ): Boolean = cursor == null && scanContext != null && scanContext.scopeRoots.isEmpty() && decodeTreeMarker(scanContext.resumeMarker) != null

        // For a stored walk that cannot be resumed: the context with the marker of the listing it took over from. Null when
        // there is nothing to hand back.
    private fun walkHandedBack(
        cursor: String?,
        scanContext: ScanContext?,
    ): ScanContext? {
        if (cursor != null || scanContext == null || scanContext.scopeRoots.isNotEmpty()) return null
        val walk = decodeTreeMarker(scanContext.resumeMarker) ?: return null
        if (hasResumableTreeWalk(scanContext.resumeMarker, scanContext.resumedItems, listOf("/"))) return null
        log.info(
            "The stored walk of the folder tree cannot be resumed; {}",
            if (walk.takenOverFrom == null) "starting over" else "the listing it took over from goes on",
        )
        return scanContext.copy(resumeMarker = walk.takenOverFrom)
    }

    // The cursor is the walk's start, not the newest in-scope updatedAt, which can be years old and make the first delta
    // list the whole account. [progressBaseline] seeds the heartbeat with what the listings counted, so the total never
    // jumps down; [onProgress] is not seeded, it reports the walk's own items.
    private suspend fun scopedFullDelta(
        scopeRoots: List<String>,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        onProgress: ((ScanProgress) -> Unit)?,
        progressBaseline: Int = 0,
                // With a context the walk stores progress and resumes. One that takes over from a listing gets that listing's
                // marker, starts fresh and carries it along ([TreeMarker.takenOverFrom]). An incremental walk gets none.
        scanContext: ScanContext? = null,
                // Scope roots that may be missing on the remote; an incremental walk is handed them on their own.
        creatableRoots: Set<String> = scanContext?.creatableRoots.orEmpty(),
    ): DeltaPage {
        val resume = treeResumeOf(scanContext?.resumeMarker, (scanContext?.resumedItems ?: emptyList()), scopeRoots)
        val takenOverFrom = listingMarkerToCarry(scanContext?.resumeMarker)
                // The page's cursor is the instant the walk began, kept by a resumed walk.
        val startedAt = resume?.marker?.startedAt?.let(Instant::parse) ?: serverNow()
        if (resume != null) {
            log.info(
                "Resuming the folder walk begun {}: {} folders listed, {} staged rows",
                startedAt,
                resume.listedFolders.size,
                resume.files.size + resume.folders.size,
            )
            logRowsWithoutStoredObject(resume.files.count { it.fileId == null && (it.size?.toLongOrNull() ?: 0) > 0 }, "folder walk")
        }
        val heartbeat = onPageProgress?.let { cb -> ScanHeartbeat(cb) }
        val rootUuid = authService.getValidCredentials().rootFolderId
        val persist = scanContext?.persistPage
        val inventory =
            collectScopedInventoryImpl(
                getContents = ::folderContentsWithPerPageFallback,
                driveRootUuid = rootUuid,
                scopeRoots = scopeRoots,
                scanned = foldersScanned,
                skipped = foldersSkipped,
                log = log,
                onProgress = { progress ->
                    heartbeat?.tick(progress.items + progressBaseline)
                    onProgress?.invoke(progress)
                },
                resume = resume,
                tracked = scanContext?.trackedRow,
                creatable = creatableRoots,
                persist =
                    persist?.let { store ->
                        { rows, startsDone -> store(rows, treeMarker(startedAt.toString(), scopeRoots, startsDone, takenOverFrom)) }
                    },
            )
        val skipped = foldersSkipped.get()
        if (skipped > 0) {
            log.warn(
                "Internxt scoped gather skipped {} folder(s) due to 500/503; returning DeltaPage(complete=false).",
                skipped,
            )
        }
        folderCache.invalidateFolders(inventory.folders.map { it.uuid }) // see assembleFullDelta
        return scopedDeltaPage(inventory, rootUuid, startedAt.toString(), skipped)
    }

        // Turns page arrivals of both streams into one persistPage call per page, with a marker holding both offsets. The
        // mutex serialises the SQL transactions of the two streams.
    private class PageBoundaryPersister(
        private val persistPage: suspend (items: List<org.krost.unidrive.CloudItem>, marker: String) -> Unit,
        private val creds: org.krost.unidrive.internxt.model.InternxtCredentials,
        nextFilesOffset: Int,
        nextFoldersOffset: Int,
    ) {
        private val mutex = kotlinx.coroutines.sync.Mutex()

        @Volatile
        private var filesOffset: Int = nextFilesOffset

        @Volatile
        private var foldersOffset: Int = nextFoldersOffset

        suspend fun notifyFilesPage(
            page: List<InternxtFile>,
            newOffset: Int,
        ) {
            mutex.lock()
            try {
                filesOffset = newOffset
                val items = page.map { it.toStagedCloudItem(creds.rootFolderId).copy(hash = stagedFileTag(OFFSET_FILE_PREFIX, it)) }
                persistPage(items, buildMarker(filesOffset, foldersOffset))
            } finally {
                mutex.unlock()
            }
        }

        suspend fun notifyFoldersPage(
            page: List<InternxtFolder>,
            newOffset: Int,
        ) {
            mutex.lock()
            try {
                foldersOffset = newOffset
                val items = page.map { it.toStagedCloudItem(creds.rootFolderId) }
                persistPage(items, buildMarker(filesOffset, foldersOffset))
            } finally {
                mutex.unlock()
            }
        }
    }

        // Keeps up to 2 page fetches in flight and appends in offset order. The offset advances by the rows served, not by the
        // limit, so a server that clamps the limit opens no gap; only an empty page ends the listing. The second fetch is
        // speculative: a short page moves the boundary, so it is cancelled and re-seeded. A scan resumes at [startOffset].
        // [onPage] gets each page and the next offset, so it is persisted before the pipeline tops up. [reportProgress]
        // fires after every page.
    private suspend fun <T> speculativeFetchPages(
        limit: Int,
        runningCount: AtomicInteger,
        heartbeat: ScanHeartbeat?,
        combinedTotal: () -> Int,
        reportProgress: (() -> Unit)?,
        label: String,
        startOffset: Int = 0,
        fetchPage: suspend (offset: Int) -> List<T>,
        onPage: (suspend (page: List<T>, nextOffset: Int) -> Unit)? = null,
    ): List<T> =
        coroutineScope {
            val accumulated = mutableListOf<T>()
            val pipeline: ArrayDeque<Pair<Int, Deferred<List<T>>>> = ArrayDeque()
            var nextOffset = startOffset
                        // The second is speculative: it assumes a full first page.
            repeat(2) {
                val offset = nextOffset
                pipeline.addLast(offset to async { fetchPage(offset) })
                nextOffset += limit
            }
            while (pipeline.isNotEmpty()) {
                val (pageOffset, deferred) = pipeline.removeFirst()
                val batch = deferred.await()
                accumulated.addAll(batch)
                runningCount.addAndGet(batch.size)
                log.debug("Scanning {}: {}", label, runningCount.get())
                heartbeat?.tick(combinedTotal())
                reportProgress?.invoke()
                                // Persisted before the pipeline tops up, so a failed staging write does not lose the offset queued ahead.
                onPage?.invoke(batch, pageOffset + batch.size)
                if (batch.isEmpty()) {
                                        // The listing ended.
                    pipeline.forEach { it.second.cancel() }
                    pipeline.clear()
                    break
                }
                                // The next page begins where this batch ended.
                val boundary = pageOffset + batch.size
                val speculative = pipeline.firstOrNull()
                if (speculative != null && speculative.first != boundary) {
                                        // A short batch moved the boundary: the speculative page is aimed at a gap.
                    pipeline.forEach { it.second.cancel() }
                    pipeline.clear()
                    pipeline.addLast(boundary to async { fetchPage(boundary) })
                }
                                // A speculative page already aimed at the boundary is not asked for twice.
                if (pipeline.size < 2) {
                    val offset = pipeline.last().first + limit
                    pipeline.addLast(offset to async { fetchPage(offset) })
                }
            }
            accumulated
        }

    override suspend fun quota(): QuotaInfo = api.getQuota()

        // For a profile signed in before user ids were kept (AccountOwner).
    override suspend fun currentAccountId(): String? = authService.currentUserUuid()

    private val foldersScanned =
        java.util.concurrent.atomic
            .AtomicInteger(0)

        // Subtrees skipped on 500/503 during a tree walk, read at its end to refuse partial gathers.
    private val foldersSkipped =
        java.util.concurrent.atomic
            .AtomicInteger(0)

        // Until when a full gather skips the account-wide listings and walks straight away.
    private val heavyListingsUnavailableUntil =
        java.util.concurrent.atomic
            .AtomicReference(java.time.Instant.MIN)

        // Since when the incremental listing has answered unavailable; null while it answers.
    private val incrementalUnavailableSince =
        java.util.concurrent.atomic
            .AtomicReference<java.time.Instant?>(null)

        // Test seam.
    internal var clock: () -> java.time.Instant = { java.time.Instant.now() }

    private suspend fun resolveFolder(path: String): String {
        val creds = authService.getValidCredentials()
        val segments = pathSegments(path)
        var currentUuid = creds.rootFolderId

        for ((index, segment) in segments.withIndex()) {
                        // A folder just created does not show in the listing yet; the cache holds it.
            val cached = folderCache.get(currentUuid, segment)?.takeUnless(api.trashedFolders::contains) // never one we trashed
            if (cached != null) {
                                // A folder renamed, moved or trashed elsewhere leaves the cache when a change feed names it
                                // (assembleFullDelta); folderStateById drops one it finds gone.
                currentUuid = cached
                continue
            }
            val subfolders = api.getChildFoldersPaged(currentUuid) // folders only: never the 30 MB combined body
                        // Fail closed on two live same-named folders: a first-match pick would be cached and pin every operation under
                        // the path to an arbitrary twin. A trashed twin is neither picked nor makes a live folder ambiguous.
            val children = subfolders.filter { it.isLive() && !api.trashedFolders.contains(it.uuid) && sanitizeName(it.plainName ?: it.name ?: "") == segment }
            val child =
                when (children.size) {
                    0 -> throw FolderNotFoundException(segment, path, "/" + segments.take(index + 1).joinToString("/"))
                    1 -> children[0]
                    else -> throwAmbiguous(children.size, segment, path)
                }
            folderCache.put(currentUuid, segment, child.uuid)
                        // Walked from the root by name: the folder, and every live subfolder of the listing, hangs below the root.
            insideDriveFolders.add(child.uuid)
            subfolders.filter { it.isLive() }.forEach { insideDriveFolders.add(it.uuid) }
            currentUuid = child.uuid
        }
        return currentUuid
    }

    private suspend fun InternxtFile.toCloudItem(parentPath: String): CloudItem =
        fileToCloudItem(this, parentPath, mnemonicOrNull()).also { listedParents.remember(uuid, folderUuid, false) }

    private suspend fun InternxtFolder.toCloudItem(parentPath: String): CloudItem =
        folderToCloudItem(this, parentPath, mnemonicOrNull()).also { listedParents.remember(uuid, parentUuid, true) }

        /**
     * For the legacy-name decryption fallback (`decryptName` needs `<mnemonic>-<parentUuid>`); null without
     * credentials, and the converters then keep their fallback.
     */
    private suspend fun mnemonicOrNull(): String? =
        try {
            authService.getValidCredentials().mnemonic
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.debug("No mnemonic available; keeping the fallback", e)
            null
        }

    private suspend fun InternxtFile.toDeltaCloudItem(
        folderMap: MutableMap<String, InternxtFolder>,
        rootUuid: String,
        unfetchable: MutableSet<String>,
        fetchFolder: suspend (String) -> InternxtFolder?,
        ancestors: Map<String, InternxtFolder> = emptyMap(),
        mnemonic: String? = null,
    ): CloudItem? {
        listedParents.remember(uuid, folderUuid, false)
        val parentPath =
            when (val fUuid = folderUuid) {
                null -> ""
                else ->
                    buildFolderPathFetching(fUuid, folderMap, rootUuid, unfetchable, fetchFolder, ancestors)
                        ?: return null
            }
        return fileToDeltaCloudItem(this, parentPath, mnemonic)
    }

    private suspend fun InternxtFolder.toDeltaCloudItem(
        folderMap: MutableMap<String, InternxtFolder>,
        rootUuid: String,
        unfetchable: MutableSet<String>,
        fetchFolder: suspend (String) -> InternxtFolder?,
        ancestors: Map<String, InternxtFolder> = emptyMap(),
        mnemonic: String? = null,
    ): CloudItem? {
        listedParents.remember(uuid, parentUuid, true)
        val parentPath =
            when (val pUuid = parentUuid) {
                null -> ""
                else ->
                    buildFolderPathFetching(pUuid, folderMap, rootUuid, unfetchable, fetchFolder, ancestors)
                        ?: return null
            }
        return folderToDeltaCloudItem(this, parentPath, mnemonic)
    }

    companion object {
        /** How many parent folders one poll verifies against their contents (see [reapLaggedDeletions]). */
        internal const val MAX_LAGGED_DELETION_PARENTS = 25

                // The server's cap per page of the paginated trash listing.
        internal const val TRASH_PAGE_SIZE = 50

                // Bound of shardHashReported.
        private const val MAX_SHARD_HASH_REPORTS = 4096

                // Above this a create collision is not downloaded to compare; both are kept.
        internal const val COLLISION_COMPARE_MAX_BYTES: Long = 256L * 1024 * 1024

                /** Statuses by which the server refuses an upload request as such; another attempt is refused again. */
        internal val PERMANENT_UPLOAD_STATUS = setOf(400, 413, 415, 422)

                // Payment Required, the plan's refusal of an upload.
        internal const val PLAN_LIMIT_STATUS = 402

        private val SERVER_MESSAGE = Regex("\"message\"\\s*:\\s*\"((?:[^\"\\\\]|\\\\.)*)\"")

                // The `message` of the JSON body an API error quotes, else null.
        internal fun serverSentence(errorMessage: String?): String? =
            errorMessage?.let { SERVER_MESSAGE.find(it)?.groupValues?.get(1) }?.replace("\\\"", "\"")?.takeIf { it.isNotBlank() }

                // Per-folder requests in flight when paths are resolved, the same number as the tree walk's default.
        internal const val PER_FOLDER_REQUESTS_IN_FLIGHT: Int = 4

                // Statuses that start the folder-tree walk, or skip a folder within it. Narrower than TRANSIENT_STATUSES: 429
                // and 502/504 honour Retry-After and retry the same call.
        private val SERVER_UNAVAILABLE_STATUSES = setOf(500, 503)

                // Gone for good: the items below are unreachable rather than the pass incomplete. This client never synthesises
                // 404 or 410 (a failed connection is 0, a cut one 503), so they are the server's.
        private val PERMANENT_ABSENCE_STATUSES = setOf(404, 410)

                // Whether the tree walk, the one listing that still finishes on a large drive, takes over from a failed cursor
                // listing. The whole 5xx family: the gateway's 524 hits the same deep page on every run. Status 0 (no connection)
                // stays out: the enumeration already waited its outage window, a walk meets the same dead network and would drop
                // the cursors. 429 stays out (the ladder honoured it; walking a throttled server is wrong), as do client errors,
                // which a walk cannot fix. All of those end the attempt with the marker intact.
        private fun isServerSideListingFailure(statusCode: Int): Boolean = statusCode >= 500

                // How long a full gather remembers an unavailable account-wide listing before trying once more.
        private val LISTING_UNAVAILABLE_TTL: java.time.Duration = java.time.Duration.ofMinutes(30)

                // How long the incremental listing may fail before a poll walks once: blips and short outages cost no walk (the
                // poller backs off up to 10 min), and a cursor the gateway keeps cutting does not freeze the view for good.
        internal val INCREMENTAL_WALK_AFTER: java.time.Duration = java.time.Duration.ofMinutes(30)

                // Consecutive 409s tolerated on conflict or archive names (same-second collisions).
        internal const val MAX_KEEP_OVERWRITTEN_RETRIES: Int = 5

                // Walks the tree below [folderUuid]. A 500/503 skips the subtree and counts it in [skipped]; the caller must
                // reject a partial gather. Other exceptions propagate. A child folder whose listing omits `parentUuid` gets it
                // from the recursion (seen on every child when measured, but the endpoint has been observed without it), and the
                // folders go into the caller's list, else path resolution drops most files.
        internal suspend fun collectFilesFromFoldersImpl(
            getContents: suspend (String) -> FolderContentResponse,
            folderUuid: String,
            accumulator: MutableList<InternxtFile>,
            folderAccumulator: MutableList<InternxtFolder>,
            depth: Int,
            scanned: java.util.concurrent.atomic.AtomicInteger,
            skipped: java.util.concurrent.atomic.AtomicInteger,
            log: org.slf4j.Logger,
            onProgress: (() -> Unit)? = null,
        ) {
            val content =
                try {
                    getContents(folderUuid)
                } catch (e: InternxtApiException) {
                    if (e.statusCode in SERVER_UNAVAILABLE_STATUSES) {
                        log.warn("Skipping folder {} ({})", folderUuid, e.statusCode, e)
                        skipped.incrementAndGet()
                        return
                    }
                    throw e
                }
            accumulator.addAll(content.files)
            val total = scanned.incrementAndGet()
            log.debug("Scanning: {} files, {} folders scanned", accumulator.size, total)
            onProgress?.invoke()
            for (child in content.children) {
                if (child.status == "EXISTS" && !child.removed && !child.deleted) {
                    val stamped =
                        if (child.parentUuid != null) child else child.copy(parentUuid = folderUuid)
                    folderAccumulator.add(stamped)
                    collectFilesFromFoldersImpl(
                        getContents,
                        stamped.uuid,
                        accumulator,
                        folderAccumulator,
                        depth + 1,
                        scanned,
                        skipped,
                        log,
                        onProgress,
                    )
                }
            }
        }

                // The single DeltaPage of a scoped bootstrap. Items with unresolvable ancestors are dropped and make it incomplete.
        internal fun scopedDeltaPage(
            inventory: ScopedInventory,
            rootUuid: String,
            cursor: String,
            skipped: Int,
        ): DeltaPage {
            val folderMap = inventory.folders.associateBy { it.uuid }
            val files =
                inventory.files.map { f ->
                    val parent = f.folderUuid?.let { buildFolderPath(it, folderMap, rootUuid) ?: return@map null } ?: ""
                    fileToDeltaCloudItem(f, parent)
                }
            val folders =
                inventory.folders.map { d ->
                    val parent = d.parentUuid?.let { buildFolderPath(it, folderMap, rootUuid) ?: return@map null } ?: ""
                    folderToDeltaCloudItem(d, parent)
                }
            val dropped = files.count { it == null } + folders.count { it == null }
            return DeltaPage(
                items = files.filterNotNull() + folders.filterNotNull(),
                cursor = cursor,
                hasMore = false,
                complete = skipped == 0 && dropped == 0,
            )
        }

                // Enumerates only the scope roots, so the cost is bounded by the subtree. The folders on the way to a root are
                // emitted so paths resolve. A missing root fails the gather (see [missingScopeRoot]); a 500/503 inside a subtree
                // is skipped and counted; a failure while resolving a root propagates. At most [concurrency] listings are asked
                // at once. parentUuid/folderUuid are stamped from the walk, as the endpoint has been observed without them.
                //
                // [onProgress] reports once per folder listed or skipped. A child counts as known before its holder counts as
                // done, so known - done is never zero while the walk goes on. [tracked] is state.db, for [scopeSegmentWinner].
        // flow (its complexity was in the detekt baseline under the signature before [tracked]).
        @Suppress("LongParameterList", "CyclomaticComplexMethod")
        internal suspend fun collectScopedInventoryImpl(
            getContents: suspend (String) -> FolderContentResponse,
            driveRootUuid: String,
            scopeRoots: List<String>,
            scanned: java.util.concurrent.atomic.AtomicInteger,
            skipped: java.util.concurrent.atomic.AtomicInteger,
            log: org.slf4j.Logger,
            concurrency: Int = 4,
            onProgress: ((ScanProgress) -> Unit)? = null,
            resume: TreeResume? = null,
            persist: (suspend (rows: List<org.krost.unidrive.CloudItem>, startsDone: Set<String>) -> Unit)? = null,
            tracked: ((String) -> org.krost.unidrive.CloudItem?)? = null,
            creatable: Set<String> = emptySet(),
        ): ScopedInventory {
            val files = java.util.Collections.synchronizedList(mutableListOf<InternxtFile>())
            val folders = java.util.Collections.synchronizedMap(linkedMapOf<String, InternxtFolder>())
            val permits = kotlinx.coroutines.sync.Semaphore(concurrency)
            val known = AtomicInteger(0)
            val done = AtomicInteger(0)

                        // A resumed walk starts from the stored rows: folders marked listed are done, only the rest are listed again.
            val listed: Set<String> = resume?.listedFolders.orEmpty()
            val seeded = HashSet<String>()
            val visited = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()
            val starts = LinkedHashSet<String>()
            val startsDone = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()
            val persistLock = kotlinx.coroutines.sync.Mutex()
            if (resume != null) {
                files.addAll(resume.files)
                for (f in resume.folders) {
                    folders[f.uuid] = f
                    seeded.add(f.uuid)
                }
                startsDone.addAll(resume.marker.startsDone)
                known.set(seeded.size)
                done.set(seeded.count { it in listed })
            }

            fun live(f: InternxtFolder) = f.status == "EXISTS" && !f.removed && !f.deleted

                        // done is read before known: known only grows, so done never exceeds known.
            fun report() {
                onProgress ?: return
                val foldersDone = done.get()
                val foldersKnown = known.get()
                onProgress(
                    ScanProgress(
                        items = files.size + folders.size,
                        foldersDone = foldersDone,
                        foldersKnown = foldersKnown,
                        foldersSkipped = skipped.get(),
                        listing = ScanProgress.LISTING_TREE,
                    ),
                )
            }

            suspend fun listing(uuid: String): FolderContentResponse = permits.withPermit { getContents(uuid) }

            suspend fun walk(folderUuid: String) {
                if (folderUuid in listed || !visited.add(folderUuid)) return
                val content =
                    try {
                        listing(folderUuid)
                    } catch (e: InternxtApiException) {
                        if (e.statusCode in SERVER_UNAVAILABLE_STATUSES) {
                            log.warn("Skipping folder {} ({})", folderUuid, e.statusCode, e)
                            skipped.incrementAndGet()
                            done.incrementAndGet()
                            report()
                            return
                        }
                        throw e
                    }
                val listedFiles =
                    content.files
                        .filter { it.status == "EXISTS" && !it.removed && !it.deleted }
                        .map { if (it.folderUuid != null) it else it.copy(folderUuid = folderUuid) }
                files.addAll(listedFiles)
                scanned.incrementAndGet()
                val children =
                    content.children.filter(::live).map { child ->
                        (if (child.parentUuid != null) child else child.copy(parentUuid = folderUuid)).also { folders[it.uuid] = it }
                    }
                known.addAndGet(children.size)
                                // Rows and the folder's done mark are stored together: a folder marked listed has all its children staged.
                persist?.let { store ->
                    persistLock.withLock {
                        val isStart = folderUuid in starts
                        if (isStart) startsDone.add(folderUuid)
                        val own =
                            if (isStart) {
                                emptyList()
                            } else {
                                listOfNotNull(folders[folderUuid]?.toStagedCloudItem(driveRootUuid)?.copy(hash = TREE_DONE_TAG))
                            }
                        val rows =
                            listedFiles.map { it.toStagedCloudItem(driveRootUuid).copy(hash = treeFileTag(it)) } +
                                children.map { it.toStagedCloudItem(driveRootUuid).copy(hash = TREE_STAGED_TAG) } +
                                own
                        store(rows, startsDone.toSet())
                    }
                }
                done.incrementAndGet()
                report()
                kotlinx.coroutines.coroutineScope {
                    for (child in children) launch { walk(child.uuid) }
                }
            }

            report()

            val warnedTwins = HashSet<String>()
            roots@ for (root in scopeRoots) {
                var current = driveRootUuid
                for (segment in pathSegments(root)) {
                    val matches = listing(current).children.filter { live(it) && sanitizeName(it.plainName ?: it.name ?: "") == segment }
                    val child = scopeSegmentWinner(matches, segment, current, driveRootUuid, tracked)
                    if (child == null) missingScopeRoot(root, segment, creatable, log)
                    if (child == null) continue@roots
                    if (matches.size > 1 && warnedTwins.add(child.uuid)) {
                        log.warn("sync_path '{}': {} live folders share the name of one segment ({}); walking {}, the one the gather keeps at that path", LogPath.of(root), matches.size, matches.map { it.uuid }.sorted().joinToString(", "), child.uuid)
                        log.debug("sync_path '{}': {} live folders share the name of one segment ({}); walking {}, the one the gather keeps at that path", root, matches.size, matches.map { it.uuid }.sorted().joinToString(", "), child.uuid)
                    }
                    val stamped = if (child.parentUuid != null) child else child.copy(parentUuid = current)
                    folders[stamped.uuid] = stamped
                    current = stamped.uuid
                }
                if (starts.add(current)) {
                    if (current !in seeded) known.incrementAndGet()
                    if (current in listed && current !in seeded) done.incrementAndGet()
                }
            }

            kotlinx.coroutines.coroutineScope {
                for (f in resume?.folders.orEmpty()) if (f.uuid !in listed) launch { walk(f.uuid) }
            }
            for (start in starts) walk(start)
            return ScopedInventory(files.toList(), folders.values.toList())
        }

                // A scope root the remote lacks. One the engine may create (a local folder with nothing remote-backed below it)
                // is listed as empty; any other is the typo case and fails the gather.
        private fun missingScopeRoot(
            root: String,
            segment: String,
            creatable: Set<String>,
            log: org.slf4j.Logger,
        ) {
            if (root !in creatable) throw ProviderException("sync_path '$root' not found on the remote: no folder '$segment'")
            LogPath.info(log, "sync_path '{}' is not on the remote (no folder '{}'); listing it as empty, the sync creates it", LogPath.hashed(root), LogPath.hashed(segment))
        }

                // Two live folders can share a name. The shared segment resolves as the engine's gather keeps it (RemoteGather's
                // winner rule), not as the listing orders them: the folder state.db tracks at that path wins, one it keeps under
                // another name loses, else the smallest id. Walking the other would make every row below vanish from a listing.
        internal fun scopeSegmentWinner(
            matches: List<InternxtFolder>,
            segment: String,
            parentUuid: String,
            driveRootUuid: String,
            tracked: ((String) -> org.krost.unidrive.CloudItem?)?,
        ): InternxtFolder? {
            if (matches.size < 2) return matches.firstOrNull()
            fun rank(folder: InternxtFolder): Int {
                val row = tracked?.invoke(folder.uuid)?.takeIf { !it.trashed && (it.parentId ?: driveRootUuid) == parentUuid } ?: return 1
                return if (sanitizeName(row.name) == segment) 0 else 2
            }
            return matches.minWith(compareBy<InternxtFolder> { rank(it) }.thenBy { it.uuid })
        }

                /**
         * The segments of [path], each in the form a listing shows ([sanitizeName]), so a name created under a path is
         * found under it. A segment of control characters alone keeps its raw form, or it would select the folder above.
         */
        fun pathSegments(path: String): List<String> =
            path
                .removePrefix("/")
                .split("/")
                .filter { it.isNotEmpty() }
                .map { sanitizeName(it).ifEmpty { it } }

                /**
         * Strips control characters (C0 and DEL) from the whitespace at either end of a listed name (seen: a name with
         * a leading `\n`, which broke URI construction). Spaces and other Unicode whitespace stay, as they are part of
         * the user's name: stripping them made the engine rename the file. Interior characters are untouched.
         */
        fun sanitizeName(raw: String): String {
            fun control(c: Char) = c < ' ' || c == '\u007f'
            val first = raw.indexOfFirst { !it.isWhitespace() && !control(it) }
            if (first < 0) return raw.filterNot(::control)
            val last = raw.indexOfLast { !it.isWhitespace() && !control(it) }
            return raw.substring(0, first).filterNot(::control) + raw.substring(first, last + 1) +
                raw.substring(last + 1).filterNot(::control)
        }

        internal fun internxtVersionToken(file: InternxtFile): String =
            "${file.uuid}|${file.modificationTime.orEmpty()}|${file.size}"

                /**
         * The name of a file's bytes ([CloudItem.contentId]): stored object (`fileId`) and size, which no rename or move
         * touches, unlike [internxtVersionToken]. An empty file has no object, its size names it. Null when a file with
         * bytes names no object, or no size.
         */
        internal fun internxtContentId(file: InternxtFile): String? {
            val size = file.size?.toLongOrNull() ?: return null
            val fileId = file.fileId?.takeIf { it.isNotBlank() }
            return when {
                fileId != null -> "$fileId|$size"
                size == 0L -> "|0"
                else -> null
            }
        }

                /**
         * The stored object an answer names, so a download can skip the meta call: a live row with fileId, bucket and
         * size, else null. The same shape [FileContentHints] keeps.
         */
        internal fun internxtStoredObject(file: InternxtFile): StoredObject? {
            if (file.status != "EXISTS" || file.removed || file.deleted) return null
            val id = file.fileId?.takeIf { it.isNotBlank() } ?: return null
            val fileBucket = file.bucket?.takeIf { it.isNotBlank() } ?: return null
            val size = file.size?.toLongOrNull() ?: return null
            return StoredObject(
                id = id,
                bucket = fileBucket,
                encoding = file.encryptVersion,
                size = size,
                                // The string as sent, as the version token is built from it: Instant.toString() drops a zero fraction.
                modifiedRaw = file.modificationTime,
                updatedAt = tryParseInternxtInstant(file.updatedAt),
            )
        }

        internal fun InternxtFile.isLive(): Boolean = status == "EXISTS" && !isTombstoned()

                // A page asked without the status filter holds rows of every status.
        internal fun <T> List<T>.partitionLive(
            unfiltered: Boolean,
            live: (T) -> Boolean,
        ): Pair<List<T>, List<T>> = if (unfiltered) partition(live) else Pair(this, emptyList())

        private fun describeResume(position: StreamPosition): String =
            when {
                position.done -> "done"
                position.unfiltered && position.cursor == null -> "from ${position.since} without a status filter"
                position.unfiltered -> "from its cursor, without a status filter"
                position.cursor == null -> "not started"
                else -> "from its cursor"
            }

        internal fun InternxtFolder.isLive(): Boolean = status == "EXISTS" && !isTombstoned()

                /** In the trash: its items are still there, below it. */
        internal fun InternxtFolder.isTrashed(): Boolean = status == "TRASHED"

                // A page of the folders stream: live folders go into [folders], the rest leave it, trashed ones become
                // ancestor-only records in [ancestors]. Returns the rows to stage. Only trashed folders are kept as ancestors:
                // live items hang below them (measured: 5,536 files and 266 folders), and none of the 948 folders they needed
                // was a deleted one.
        internal fun keepFolderPage(
            page: List<InternxtFolder>,
            unfiltered: Boolean,
            folders: MutableMap<String, InternxtFolder>,
            ancestors: MutableMap<String, InternxtFolder>,
            rootUuid: String,
        ): List<CloudItem> {
            val (live, gone) = page.partitionLive(unfiltered) { it.isLive() }
            for (f in gone) {
                folders.remove(f.uuid)
                ancestors.remove(f.uuid)
            }
            for (f in live) {
                folders[f.uuid] = f
                ancestors.remove(f.uuid)
            }
            val trashed = gone.filter { it.isTrashed() }
            for (f in trashed) ancestors[f.uuid] = f
            return live.map { it.toStagedCloudItem(rootUuid).copy(hash = CURSOR_STAGED_TAG) } +
                trashed.map { it.toStagedCloudItem(rootUuid).copy(hash = CURSOR_ANCESTOR_TAG) }
        }

        internal fun filterLiveContent(content: FolderContentResponse): FolderContentResponse =
            FolderContentResponse(
                children = content.children.filter { it.isLive() },
                files = content.files.filter { it.isLive() },
            )

        private fun InternxtFile.isTombstoned(): Boolean =
            status == "TRASHED" || status == "DELETED" || removed || deleted

        private fun InternxtFolder.isTombstoned(): Boolean =
            status == "TRASHED" || status == "DELETED" || removed || deleted

                // A legacy row (before plainName) has only the encrypted name: decrypt it against the parent, else keep the
                // ciphertext. Never throws.
        private val legacyNameLog = org.slf4j.LoggerFactory.getLogger(InternxtProvider::class.java)

        private fun resolvedBaseName(
            plainName: String?,
            encryptedName: String?,
            parentUuid: String?,
            mnemonic: String?,
        ): String {
            if (!plainName.isNullOrBlank() || encryptedName.isNullOrEmpty() || mnemonic.isNullOrEmpty() || parentUuid.isNullOrEmpty()) {
                return plainName ?: encryptedName ?: ""
            }
            return legacyNames.resolve(encryptedName, mnemonic, parentUuid) ?: encryptedName
        }

                // One crypto for every row, and each row derived once per process.
        private val legacyNameCrypto = InternxtCrypto()
        private val legacyNames =
            LegacyNameCache(onFailure = { legacyNameLog.debug("#314: could not decrypt a legacy name: {}", it.message) }) { encrypted, password ->
                legacyNameCrypto.decryptName(encrypted, password)
            }

        internal fun fileToCloudItem(
            file: InternxtFile,
            parentPath: String,
            mnemonic: String? = null,
        ): CloudItem {
            val baseName = sanitizeName(resolvedBaseName(file.plainName, file.name, file.folderUuid, mnemonic))
            val cleanType = file.type?.let { sanitizeName(it) }
            val name =
                if (!cleanType.isNullOrEmpty() && !baseName.endsWith(".$cleanType")) {
                    "$baseName.$cleanType"
                } else {
                    baseName
                }
            val fullPath = if (parentPath == "/") "/$name" else "$parentPath/$name"
            return CloudItem(
                id = file.uuid,
                name = name,
                path = fullPath,
                size = file.size?.toLongOrNull() ?: 0,
                isFolder = false,
                modified = file.modificationInstant,
                created = file.creationInstant,
                hash = internxtVersionToken(file),
                                // `file.type` is an extension, not a MIME type, so mimeType stays null and consumers derive it from the
                                // name (Android found no handler for MIME "heic").
                mimeType = null,
                                // Includes the `removed`/`deleted` flags beside `status`.
                deleted = file.isTombstoned(),
                                // Null only directly under the root.
                parentId = file.folderUuid,
                contentId = internxtContentId(file),
                storedObject = internxtStoredObject(file),
            )
        }

        internal fun folderToCloudItem(
            folder: InternxtFolder,
            parentPath: String,
            mnemonic: String? = null,
        ): CloudItem {
            val name = sanitizeName(resolvedBaseName(folder.plainName, folder.name, folder.parentUuid, mnemonic))
            val fullPath = if (parentPath == "/") "/$name" else "$parentPath/$name"
            return CloudItem(
                id = folder.uuid,
                name = name,
                path = fullPath,
                size = 0,
                isFolder = true,
                modified = folder.modificationInstant,
                created = folder.creationInstant,
                hash = null,
                mimeType = null,
                deleted = folder.isTombstoned(),
                parentId = folder.parentUuid,
            )
        }

                // Delta converters: parentPath already resolved by the caller.
        internal fun fileToDeltaCloudItem(
            file: InternxtFile,
            parentPath: String,
            mnemonic: String? = null,
        ): CloudItem {
            val baseName = sanitizeName(resolvedBaseName(file.plainName, file.name, file.folderUuid, mnemonic))
            val cleanType = file.type?.let { sanitizeName(it) }
            val name =
                if (!cleanType.isNullOrEmpty() && !baseName.endsWith(".$cleanType")) {
                    "$baseName.$cleanType"
                } else {
                    baseName
                }
            return CloudItem(
                id = file.uuid,
                name = name,
                path = "$parentPath/$name",
                size = file.size?.toLongOrNull() ?: 0,
                isFolder = false,
                modified = file.modificationInstant,
                created = file.creationInstant,
                hash = internxtVersionToken(file),
                                // As in [fileToCloudItem]: the extension is no MIME type.
                mimeType = null,
                deleted = file.isTombstoned(),
                parentId = file.folderUuid,
                contentId = internxtContentId(file),
                storedObject = internxtStoredObject(file),
            )
        }

        internal fun folderToDeltaCloudItem(
            folder: InternxtFolder,
            parentPath: String,
            mnemonic: String? = null,
        ): CloudItem {
            val name = sanitizeName(resolvedBaseName(folder.plainName, folder.name, folder.parentUuid, mnemonic))
            return CloudItem(
                id = folder.uuid,
                name = name,
                path = "$parentPath/$name",
                size = 0,
                isFolder = true,
                modified = folder.modificationInstant,
                created = folder.creationInstant,
                hash = null,
                mimeType = null,
                deleted = folder.isTombstoned(),
                parentId = folder.parentUuid,
            )
        }

        // ---- Resumable-scan helpers ----

                // The cursor of a delta gather (the server's "modified since"): max of the newest updatedAt seen and the request
                // cursor, so an empty gather does not jump to now and skip changes. With neither, the server's time, not "since
                // epoch". Lexicographic comparison is sound (ISO-8601, always `Z`).
        internal fun advanceCursor(
            seenMax: String?,
            requestCursor: String?,
            serverNow: Instant? = null,
        ): String =
            when {
                seenMax != null && requestCursor != null ->
                    if (seenMax > requestCursor) seenMax else requestCursor
                seenMax != null -> seenMax
                requestCursor != null -> requestCursor
                else -> (serverNow ?: Instant.now()).toString()
            }

                // `filesOffset|foldersOffset`, stored in `sync_state.scan_in_progress_marker`.
        internal fun buildMarker(
            filesOffset: Int,
            foldersOffset: Int,
        ): String = "$filesOffset|$foldersOffset"

        internal fun parseResumeOffsets(marker: String?): ResumeOffsets {
            if (marker.isNullOrEmpty()) return ResumeOffsets(0, 0)
            val parts = marker.split('|')
            if (parts.size != 2) return ResumeOffsets(0, 0)
                        // A half-corrupt marker is a fresh start, so no range is silently skipped.
            val filesOffset = parts[0].toIntOrNull() ?: return ResumeOffsets(0, 0)
            val foldersOffset = parts[1].toIntOrNull() ?: return ResumeOffsets(0, 0)
            if (filesOffset < 0 || foldersOffset < 0) return ResumeOffsets(0, 0)
            return ResumeOffsets(filesOffset, foldersOffset)
        }

        internal data class ResumeOffsets(val filesOffset: Int, val foldersOffset: Int)

                // The staged shape of a fetched file. The folder graph is incomplete mid-scan, so the path is re-resolved from
                // parentId on resume.
        internal fun InternxtFile.toStagedCloudItem(rootUuid: String): CloudItem {
            val baseName = sanitizeName(plainName ?: name ?: "")
            val cleanType = type?.let { sanitizeName(it) }
            val resolvedName =
                if (!cleanType.isNullOrEmpty() && !baseName.endsWith(".$cleanType")) {
                    "$baseName.$cleanType"
                } else {
                    baseName
                }
                        // Root-level items have parentId null, like resolved ones.
            val pid = folderUuid?.takeIf { it != rootUuid }
            return CloudItem(
                id = uuid,
                name = resolvedName,
                path = "/$resolvedName",
                size = size?.toLongOrNull() ?: 0,
                isFolder = false,
                modified = modificationInstant,
                created = creationInstant,
                hash = null,
                mimeType = null,
                parentId = pid,
                                // The stored object, so the file rebuilt from the row keeps its contentId.
                version = stagedFileId(this),
            )
        }

                // Folder equivalent.
        internal fun InternxtFolder.toStagedCloudItem(rootUuid: String): CloudItem {
            val resolvedName = sanitizeName(plainName ?: name ?: "")
            val pid = parentUuid?.takeIf { it != rootUuid }
            return CloudItem(
                id = uuid,
                name = resolvedName,
                path = "/$resolvedName",
                size = 0,
                isFolder = true,
                modified = modificationInstant,
                created = creationInstant,
                hash = null,
                mimeType = null,
                parentId = pid,
            )
        }

                // A staged row back into the model the gather consumes; updatedAt is lost. The modification time is the server's
                // string where the row carries it (the version token is built from it), the fileId the row's. The staged name is
                // the full one, split as an upload splits it ([splitLeaf]), so `a.txt.txt` or `a.` is rebuilt whole.
        internal fun CloudItem.toResumedFile(): InternxtFile {
            val raw = stagedModificationTime(hash)
            val (stem, type) = splitLeaf(name)
            return InternxtFile(
                uuid = id,
                fileId = stagedFileIdOf(this),
                plainName = stem,
                name = stem,
                type = type ?: "",
                folderUuid = parentId,
                size = size.toString(),
                modificationTime = if (raw == null) modified?.toString() else raw.takeIf { it.isNotEmpty() },
                updatedAt = null,
            )
        }

                // The staged payload's file when it names this enumeration (the gather id is its start instant): it keeps bucket,
                // encryptVersion and updatedAt. Otherwise rebuilt from the row alone, which has no bucket.
        internal fun CloudItem.resumedFile(startedAt: String): InternxtFile =
            stagedFilePayloadOf(this)?.takeIf { it.gather == startedAt }?.file ?: toResumedFile()

        internal fun CloudItem.toResumedFolder(): InternxtFolder =
            InternxtFolder(
                uuid = id,
                plainName = name,
                name = name,
                parentUuid = parentId,
                modificationTime = modified?.toString(),
                updatedAt = null,
            )

                // An ancestor-only record comes back as the trashed folder it was.
        internal fun CloudItem.toResumedAncestor(): InternxtFolder = toResumedFolder().copy(status = "TRASHED")
    }
}

internal suspend fun commitWithRetry(
    api: InternxtApiService,
    bucket: String,
    folderUuid: String,
    plainName: String,
    ext: String?,
    fileSize: Long,
    @Suppress("UNUSED_PARAMETER") encryptedSize: Long,
    indexHex: String,
    hashHex: String,
    shardUuid: String,
    startedAt: java.time.Instant,
    clock: () -> java.time.Instant = { java.time.Instant.now() },
        // The finish call, so the multipart session reuses the same lost-response / 409 reconcile.
    finishBlock: suspend () -> org.krost.unidrive.internxt.model.BucketEntry = {
                // The wire hash is RIPEMD-160(SHA-256(ciphertext)) like the official clients'; [hashHex] stays the SHA-256.
        api.finishUpload(bucket, indexHex, ShardHashWire.forFinish(hashHex), shardUuid)
    },
): org.krost.unidrive.internxt.model.BucketEntry {
    val attemptStart = clock()
    val first =
        try {
            finishBlock()
        } catch (ioe: java.io.IOException) {
                        // Only a LOST response (truncated, "server prematurely closed the connection") proves the request arrived, so
                        // the bridge may have committed an entry whose fileId we never got; the engine would record a `local:` row.
                        // A failure before commit (refused, reset, timeout) carries no such proof and must not adopt a listing entry
                        // by name and size: a coincidental remote file would be claimed as ours.
            if (!isLostResponse(ioe)) throw ioe
                        // Adopt only an entry that provably matches what was uploaded.
            finishUploadLog.warn("finishUpload response lost for {} under folder={} ({}); re-resolving parent to check for a landed commit", LogPath.of(plainName), folderUuid, ioe.javaClass.simpleName)
            finishUploadLog.debug("finishUpload response lost for {} under folder={} ({}); re-resolving parent to check for a landed commit", plainName, folderUuid, ioe.message)
            val reconciled =
                try {
                    verifyBridgeIndex(
                        api,
                        bucket,
                        indexHex,
                        reconcileLandedEntry(api, folderUuid, plainName, ext, fileSize, startedAt),
                    )
                } catch (ce: kotlinx.coroutines.CancellationException) {
                    throw ce
                } catch (listingErr: Exception) {
                    LogPath.warn(
                        finishUploadLog,
                        "finishUpload-lost-response reconcile listing failed for {}: {}: {}; propagating original failure",
                        folderUuid,
                        listingErr.nameAndStatus(),
                        LogPath.atDebug(listingErr.message),
                    )
                    throw ioe
                }
            when (reconciled) {
                is ReconcileResult.Found -> {
                    finishUploadLog.warn("finishUpload landed server-side despite the lost response for {} (fileId={}); adopting", LogPath.of(plainName), reconciled.bucketEntry.id)
                    finishUploadLog.debug("finishUpload landed server-side despite the lost response for {} (fileId={}); adopting", plainName, reconciled.bucketEntry.id)
                    return reconciled.bucketEntry
                }
                is ReconcileResult.FoundDisambiguated -> {
                    finishUploadLog.warn("finishUpload-lost-response reconcile matched multiple candidates for {} under {}; selecting youngest fileId={}, others={}", LogPath.of(plainName), folderUuid, reconciled.bucketEntry.id, reconciled.siblingFileIds)
                    finishUploadLog.debug("finishUpload-lost-response reconcile matched multiple candidates for {} under {}; selecting youngest fileId={}, others={}", plainName, folderUuid, reconciled.bucketEntry.id, reconciled.siblingFileIds)
                    return reconciled.bucketEntry
                }
                ReconcileResult.NotFoundNoNameMatch,
                ReconcileResult.NotFoundWithNameMatch,
                -> {
                    finishUploadLog.warn("no landed commit found after finishUpload lost its response for {} under {}; propagating original failure (pipeline retries with pinned indexBytes)", LogPath.of(plainName), folderUuid)
                    finishUploadLog.debug("no landed commit found after finishUpload lost its response for {} under {}; propagating original failure (pipeline retries with pinned indexBytes)", plainName, folderUuid)
                    throw ioe
                }
            }
        } catch (e: InternxtApiException) {
            if (!isMissingUploadsError(e)) throw e

            LogPath.info(finishUploadLog,
                "finishUpload returned 409 MissingUploadsError for {} under folder={}; " +
                    "treating as probable prior commit, reconciling{}",
                LogPath.hashed(plainName),
                folderUuid,
                e.requestId?.let { " requestId=$it" } ?: "",
            )

            val reconciled =
                try {
                    verifyBridgeIndex(
                        api,
                        bucket,
                        indexHex,
                        reconcileLandedEntry(api, folderUuid, plainName, ext, fileSize, startedAt),
                    )
                } catch (ce: kotlinx.coroutines.CancellationException) {
                    throw ce
                } catch (listingErr: Exception) {
                    LogPath.warn(
                        finishUploadLog,
                        "finishUpload-409 reconcile listing failed for {}: {}: {}; propagating original 409{}",
                        folderUuid,
                        listingErr.nameAndStatus(),
                        LogPath.atDebug(listingErr.message),
                        e.requestId?.let { " requestId=$it" } ?: "",
                    )
                    throw InternxtApiException(
                        "finishUpload 409 MissingUploadsError, reconcile listing failed: ${listingErr.message}",
                        statusCode = 409,
                        requestId = e.requestId,
                        cause = listingErr,
                    )
                }

            when (reconciled) {
                is ReconcileResult.Found -> {
                    val elapsedMs = (clock().toEpochMilli() - attemptStart.toEpochMilli()).coerceAtLeast(0L)
                    finishUploadLog.warn(
                        "reconciled finishUpload-409 to fileId={} after {}ms (size={}, window=5m){}",
                        reconciled.bucketEntry.id,
                        elapsedMs,
                        fileSize,
                        e.requestId?.let { " requestId=$it" } ?: "",
                    )
                    return reconciled.bucketEntry
                }
                is ReconcileResult.FoundDisambiguated -> {
                    finishUploadLog.warn("reconcile matched multiple candidates for {} under {}; selecting youngest fileId={}, others={}{}", LogPath.of(plainName), folderUuid, reconciled.bucketEntry.id, reconciled.siblingFileIds, e.requestId?.let { " requestId=$it" } ?: "")
                    finishUploadLog.debug("reconcile matched multiple candidates for {} under {}; selecting youngest fileId={}, others={}{}", plainName, folderUuid, reconciled.bucketEntry.id, reconciled.siblingFileIds, e.requestId?.let { " requestId=$it" } ?: "")
                    return reconciled.bucketEntry
                }
                ReconcileResult.NotFoundNoNameMatch,
                ReconcileResult.NotFoundWithNameMatch,
                -> {
                    finishUploadLog.warn("could not reconcile after finishUpload-409 for {} under {}; refusing exhausted upload session without another finish{}", LogPath.of(plainName), folderUuid, e.requestId?.let { " requestId=$it" } ?: "")
                    finishUploadLog.debug("could not reconcile after finishUpload-409 for {} under {}; refusing exhausted upload session without another finish{}", plainName, folderUuid, e.requestId?.let { " requestId=$it" } ?: "")
                    throw MissingUploadSessionException(
                        "finishUpload 409 MissingUploadsError after reconcile NotFound: ${e.message}",
                        cause = e,
                        requestId = e.requestId,
                    )
                }
            }
        }
    return first
}

// The folders leading to each scope root, the roots, and everything under them.
internal class ScopedInventory(
    val files: List<InternxtFile>,
    val folders: List<InternxtFolder>,
)
