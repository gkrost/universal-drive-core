package org.krost.unidrive.s3

import io.ktor.client.engine.HttpClientEngine
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CaseSensitivity
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeleteRequest
import org.krost.unidrive.DownloadReceipt
import org.krost.unidrive.deleteOneCatching
import org.krost.unidrive.ConditionalWrite
import org.krost.unidrive.WriteGuard
import org.krost.unidrive.ContentProof
import org.krost.unidrive.CredentialProof
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.HashAlgorithm
import org.krost.unidrive.PermanentDownloadFailureException
import org.krost.unidrive.PageGuard
import org.krost.unidrive.ProviderException
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.ScanContext
import org.krost.unidrive.ScanProgress
import org.krost.unidrive.io.LogPath
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.time.Instant
import java.util.HexFormat

/**
 * A bucket on Amazon S3 or an S3-compatible service.
 *
 * - **Keys and paths:** the path `/a/b.txt` is the key `a/b.txt`, and the key is the item's id. Folders are key
 *   prefixes. A folder made on its own (empty) gets a marker object (`a/`); one that gets a file in the same sync pass gets none, and one implied by keys below it is reported all the same.
 * - **Changes:** S3 has no change feed. [delta] lists the whole bucket ([deltaIsFullListing]), so the engine finds
 *   deletions by absence. Through the scan context, a listing cut off half-way resumes after the last key it kept.
 * - **Uploads:** above [S3Config.multipartThreshold], multipart, with parts streamed from the file and the open upload
 *   kept in [MultipartStore], so a second attempt sends only the parts S3 does not hold yet. `x-amz-meta-mtime` carries
 *   the file's mtime as rclone writes it.
 * - **Conditional writes:** the engine's write token is the ETag it saw. Where the vendor honours `If-Match`
 *   (AWS), the write carries it and a 412 is a conflict. Elsewhere a HEAD compares first, which leaves a short race.
 *   A create carries `If-None-Match: *`; see [createGuarded] for a vendor that refuses it.
 * - **Copies** (moves) above 5 GiB go through UploadPartCopy on every vendor.
 */
@Suppress("TooManyFunctions")
class S3Provider(
    val config: S3Config,
    engine: HttpClientEngine? = null,
    clock: () -> Instant = Instant::now,
    uploadWatchdog: org.krost.unidrive.http.UploadWatchdogLimits = org.krost.unidrive.http.UploadWatchdogLimits.DEFAULT,
) : CloudProvider, org.krost.unidrive.RequestStatusReporting {
    override val id = "s3"
    override val displayName = "S3 / S3-compatible"

    private val log = org.slf4j.LoggerFactory.getLogger(S3Provider::class.java)

    internal val api = S3Api(config, engine, clock, uploadWatchdog = uploadWatchdog)
    private val uploads = MultipartStore(config.tokenPath.resolve("s3-uploads"))

    // Parts of one multipart upload in flight at once (the daemon's --upload-concurrency); the shared request budget still caps all transfers together.
    @Volatile
    private var partConcurrency: Int = DEFAULT_PART_CONCURRENCY

    override fun multipartUploadConcurrency(): Int = partConcurrency

    override fun overrideUploadConcurrency(concurrency: Int): Boolean {
        require(concurrency in 1..S3Api.MAX_CONCURRENCY) { "upload concurrency $concurrency is out of range 1..${S3Api.MAX_CONCURRENCY}" }
        partConcurrency = concurrency
        return true
    }

    override var isAuthenticated: Boolean = false

    override val canAuthenticate: Boolean
        get() = config.bucket.isNotBlank() && config.accessKey.isNotBlank() && config.secretKey.isNotBlank()

    override val deltaIsFullListing: Boolean get() = true

    override val caseSensitivity: CaseSensitivity get() = CaseSensitivity.SENSITIVE

    override val allowsDuplicateNames: Boolean get() = false

    override fun capabilities(): Set<Capability> = setOf(Capability.Delta, Capability.Share, Capability.VerifyItem, Capability.PermanentDelete, Capability.BatchDelete, Capability.ImplicitFolders, Capability.SetModifiedTime)

    override fun hashAlgorithm(): HashAlgorithm = HashAlgorithm.Md5Hex

    // AWS checks If-Match on the PUT and the multipart complete; elsewhere the upload, and every delete, compare the token with a HEAD first.
    override val conditionalWrite: ConditionalWrite
        get() = ConditionalWrite(upload = if (config.vendor.conditionalWrites) WriteGuard.ATOMIC else WriteGuard.EMULATED, delete = WriteGuard.EMULATED)

    override fun attachRequestMetrics(sink: org.krost.unidrive.http.RequestMetricsSink?) = api.attachRequestMetrics(sink)

    override fun requestStatus(): org.krost.unidrive.http.RequestStatusSnapshot = api.requestStatus()

    override suspend fun authenticate() {
        try {
            api.list("", maxKeys = 1)
            isAuthenticated = true
        } catch (e: AuthenticationException) {
            isAuthenticated = false
            throw e
        } catch (e: S3Exception) {
            if (e.status != 403) throw e
            // Keys that may not even list the bucket are a refused sign-in, whichever 403 the store gives.
            isAuthenticated = false
            throw AuthenticationException(e.message ?: "S3 refused the keys", e, e.requestId)
        }
    }

    // The keys are the credential and [authenticate] is already one non-interactive listing: no sign-in can start from it.
    override suspend fun checkCredentials(): CredentialProof {
        authenticate()
        return CredentialProof()
    }

    override suspend fun reloadCredentials() {
        authenticate()
    }

    override fun close() = api.close()

    override suspend fun listChildren(path: String): List<CloudItem> {
        val prefix = prefixOf(path)
        val out = mutableListOf<CloudItem>()
        val pages = pageGuard("The S3 listing of '$path'")
        val skipped = DotSegmentSkips()
        var token: String? = null
        do {
            val page = api.list(prefix, delimiter = "/", token = token)
            page.objects.filter { it.key != prefix && skipped.admits(it.key) }.forEach { out += fileItem(it) }
            page.prefixes.filter(skipped::admits).filter { holdsListableKey(it, skipped) }.forEach { out += folderItem(pathOf(it)) }
            pages.follow(page.nextToken)
            token = page.nextToken
        } while (token != null)
        skipped.summarise(log)
        return out
    }

    // Whether [prefix] has a key a listing shows, at any depth: a folder whose whole subtree is dot-segment keys is not listed.
    private suspend fun holdsListableKey(
        prefix: String,
        skipped: DotSegmentSkips,
    ): Boolean {
        val pages = pageGuard("The S3 listing under '$prefix'")
        var token: String? = null
        do {
            val page = api.list(prefix, token = token, maxKeys = FOLDER_PROBE_KEYS)
            if (page.objects.any { skipped.admits(it.key) }) return true
            pages.follow(page.nextToken)
            token = page.nextToken
        } while (token != null)
        return false
    }

    override suspend fun getMetadata(path: String): CloudItem {
        val key = keyOf(path)
        if (key.isEmpty()) return folderItem("/")
        api.head(key)?.let { return fileItem(it) }
        if (api.list("$key/", maxKeys = 1).let { it.objects.isNotEmpty() || it.prefixes.isNotEmpty() }) return folderItem(pathOf(key))
        throw S3Exception("S3 has nothing at '$path'", 404, "NoSuchKey")
    }

    override suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long {
        val key = keyOf(remotePath)
        // One GET, no HEAD before it: the declared size comes from its Content-Length and "gone" from its 404.
        return try {
            api.get(key, destination)
        } catch (e: S3Exception) {
            if (e.status == 404) throw PermanentDownloadFailureException("S3 has no object at '$remotePath' any more", e, e.requestId)
            throw e
        }
    }

    // The SHA-256 is taken as the body is written, so a row that owes one (an object of several parts has no MD5) needs no second
    // read of the file. A caller that discards the digest (an MD5-named row, X-tra's ciphertext) gets the plain download.
    override suspend fun downloadWithHash(remotePath: String, destination: Path, targetMtimeMillis: Long?): DownloadReceipt =
        if (!org.krost.unidrive.plaintextDigestWanted()) {
            DownloadReceipt(download(remotePath, destination))
        } else {
            api.getHashing(keyOf(remotePath), destination, remotePath).let { DownloadReceipt(it.bytes, it.sha256, it.stagedSize, it.stagedMtimeMillis) }
        }

    override suspend fun downloadByIdWithHash(remoteId: String, remotePath: String, destination: Path, targetMtimeMillis: Long?): DownloadReceipt =
        downloadWithHash(remotePath, destination, targetMtimeMillis)

    override suspend fun verifyItemExists(remoteId: String): CapabilityResult<Boolean> {
        val exists =
            if (remoteId.endsWith("/")) {
                api.list(remoteId, maxKeys = 1).let { it.objects.isNotEmpty() || it.prefixes.isNotEmpty() }
            } else {
                api.head(remoteId) != null
            }
        return CapabilityResult.Success(exists)
    }

    // A multipart or encrypted object's ETag cannot prove plaintext bytes. A digest written with the upload can,
    // provided the object is still the same revision after reading the local file. Older objects remain unknown.
    override suspend fun contentMatchesLocal(remoteId: String, remotePath: String, local: Path): ContentProof? {
        val key = keyOf(remotePath)
        if (key.isEmpty() || remoteId != key) return null
        val before = api.head(key) ?: return null
        val expected = before.proofSha256?.takeIf { it.matches(SHA256_HEX) } ?: return null
        val etag = before.etag ?: return null
        val localBefore = localStats(local) ?: return null
        if (localBefore.second != before.size) return ContentProof(false, SHA256_PROOF)
        val actual = sha256Of(org.krost.unidrive.PathUploadSource(local))
        if (localStats(local) != localBefore) return null
        val after = api.head(key) ?: return null
        if (after.etag != etag || after.lastModified != before.lastModified) return null
        if (after.size != before.size || after.proofSha256 != expected) return null
        return ContentProof(actual.equals(expected, ignoreCase = true), SHA256_PROOF)
    }

    /** The whole bucket, folders included. With a scan context each page is persisted with its last key as the marker; a resumed listing starts after it. */
    override suspend fun delta(
        cursor: String?,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        scanContext: ScanContext?,
    ): DeltaPage {
        val files = LinkedHashMap<String, CloudItem>()
        val folders = sortedSetOf<String>()
        fun admit(item: CloudItem) {
            if (item.isFolder) folders += item.path else files[item.path] = item
            var parent = item.path.substringBeforeLast('/', "")
            while (parent.isNotEmpty() && folders.add(parent)) parent = parent.substringBeforeLast('/', "")
        }
        val skipped = DotSegmentSkips()
        val resumeAfter = scanContext?.resumeMarker
        // A staged item's path is a placeholder; its id is the key, which is the path.
        scanContext?.resumedItems?.filter { skipped.admits(it.id) }?.forEach { admit(if (it.isFolder) folderItem(pathOf(it.id)) else it.copy(path = pathOf(it.id), name = nameOf(it.id))) }
        var token: String? = null
        val pages = pageGuard("The S3 listing of the bucket")
        do {
            val page = api.list("", startAfter = resumeAfter, token = token)
            val pageItems = page.objects.filter { skipped.admits(it.key) }.map { if (it.key.endsWith("/")) folderItem(pathOf(it.key)) else fileItem(it) }
            pageItems.forEach(::admit)
            val last = page.objects.lastOrNull()?.key
            if (scanContext != null && last != null && !scanContext.readOnly) scanContext.persistPage(pageItems, last)
            val seen = files.size + folders.size
            onPageProgress?.invoke(seen)
            scanContext?.onProgress?.invoke(ScanProgress(seen, listing = ScanProgress.LISTING_ACCOUNT))
            pages.follow(page.nextToken)
            token = page.nextToken
        } while (token != null)
        skipped.summarise(log)
        val items = folders.map(::folderItem) + files.values
        return DeltaPage(items, cursor = FULL_LISTING, hasMore = false)
    }

    override suspend fun quota(): QuotaInfo = QuotaInfo(0, 0, 0)

    /**
     * Part limit times the 5 GiB part ceiling, the bound [partSizeFor] refuses beyond. AWS: 10,000 parts, 48.8 TiB
     * (https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html); Scaleway: 1,000. An S3-compatible endpoint may enforce less.
     */
    override fun maxFileSizeBytes(): Long = config.vendor.maxParts.toLong() * S3Config.MAX_PART_SIZE

    override suspend fun upload(
        source: org.krost.unidrive.UploadSource,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem {
        val key = keyOf(remotePath)
        if (key.isEmpty()) throw ProviderException("Refusing to upload to the bucket root")
        val size = source.length
        val mtime = Instant.ofEpochMilli(source.modifiedMillis)
        val sourceStats = mtime.toEpochMilli() to size
        val singlePart = size <= config.multipartThreshold
        // One read gives the SHA-256 proof, the single-part Content-MD5 or, for multipart, each part's MD5 (partSizeFor is fixed by the size).
        val digests = digestsOf(source, md5 = singlePart, partSize = if (singlePart) 0L else partSizeFor(size))
        val digest = digests.sha256
        val contentMd5 = digests.md5
        ensureSourceUnchanged(source, "'$remotePath' changed while its upload proof was prepared")
        val meta = mapOf("mtime" to S3Api.epochText(mtime), org.krost.unidrive.FrozenNames.S3_SHA256_METADATA_KEY to digest)
        if (ifMatchETag != null && !config.vendor.conditionalWrites) requireUnchanged(key, ifMatchETag)
        val ifMatch = ifMatchETag?.takeIf { config.vendor.conditionalWrites }
        // A create (nothing to replace, no token) must not replace an object that appeared after the plan.
        val create = existingRemoteId == null && ifMatchETag == null
        var put: S3PutResult? = null
        if (singlePart) {
            put =
                if (create) {
                    createGuarded(key) { api.putFrom(key, source, meta, ifNoneMatch = it, contentMd5 = contentMd5) }
                } else {
                    api.putFrom(key, source, meta, ifMatch, contentMd5 = contentMd5)
                }
        } else {
            uploadInParts(source, key, sourceStats, meta, digests.partMd5s, onProgress) { uploadId, parts ->
                if (create) {
                    createGuarded(key) { api.completeMultipart(key, uploadId, parts, ifNoneMatch = it) }
                } else {
                    api.completeMultipart(key, uploadId, parts, ifMatch)
                }
            }
        }
        // No re-read proves the stored bytes: every body carries the MD5 of its slice of the digest pass (S3 stores nothing
        // for others, BadDigest), and the size and mtime re-read after the send show the source still holds them.
        ensureSourceUnchanged(source, "'$remotePath' changed while it was uploaded")
        onProgress?.invoke(size, size)
        // The item carries the digest as `sentSha256`, so the engines need no further read; with `s3_no_head` it comes from the PUT's answer.
        if (config.noHead && put != null) return putItem(key, size, mtime, put).copy(sentSha256 = digest)
        // The HEAD stays: no PUT or CompleteMultipartUpload answer carries the object's time (`Date` is the answer's), and
        // the HEAD names the encryption kind that decides whether the ETag is an MD5 (`fileItem`).
        return fileItem(api.head(key) ?: throw ProviderException("S3 does not show '$key' right after its upload")).copy(sentSha256 = digest)
    }

    // The item for an object just PUT, without a HEAD (`s3_no_head`): `modified` is the answer's `Date` (null: the next listing supplies it).
    private fun putItem(
        key: String,
        size: Long,
        mtime: Instant,
        put: S3PutResult,
    ): CloudItem =
        fileItem(
            S3Object(
                key = key,
                etag = put.etag,
                size = size,
                lastModified = put.serverDate,
                mtime = mtime,
                sseKmsOrCustomer = put.sseKmsOrCustomer,
                encryptionKnown = put.encryptionKnown,
            ),
        )

    // A test seam: told of every read of a source file this provider makes itself (hash passes), not the transport's body read.
    internal var sourceReadObserver: ((Path) -> Unit)? = null

    private fun localStats(file: Path): Pair<Long, Long>? =
        try {
            Files.getLastModifiedTime(file).toMillis() to Files.size(file)
        } catch (_: java.io.IOException) {
            null
        }

    // The source still holds the bytes the upload read (its size and mtime, re-read; X-tra also its fingerprint).
    // Preserves the IOException (including UploadSourceChangedException) as cause so X-tra can restart under a fresh key.
    private fun ensureSourceUnchanged(
        source: org.krost.unidrive.UploadSource,
        message: String,
    ) {
        try {
            source.ensureUnchanged()
        } catch (e: java.io.IOException) {
            throw ProviderException(message, e)
        }
    }

    private suspend fun sha256Of(source: org.krost.unidrive.UploadSource): String = digestsOf(source, md5 = false).sha256

    private class Digests(
        val sha256: String,
        val md5: ByteArray?,
        val partMd5s: List<ByteArray>,
    )

    /** The SHA-256 of [source] as hex and, when [md5] is set, its MD5; with a [partSize] above 0, also the MD5 of each part. One read. */
    private suspend fun digestsOf(
        source: org.krost.unidrive.UploadSource,
        md5: Boolean,
        partSize: Long = 0L,
    ): Digests =
        withContext(Dispatchers.IO) {
            source.localPath?.let { sourceReadObserver?.invoke(it) }
            val sha = MessageDigest.getInstance("SHA-256")
            val md = if (md5) MessageDigest.getInstance("MD5") else null
            val partMd5s = mutableListOf<ByteArray>()
            val partMd = if (partSize > 0) MessageDigest.getInstance("MD5") else null
            var inPart = 0L
            source.open(0).use { input ->
                val bytes = ByteArray(64 * 1024)
                while (true) {
                    // A cancelled upload must not keep hashing a multi-gigabyte file to the end (this pass runs twice per upload).
                    ensureActive()
                    val count = input.read(bytes)
                    if (count < 0) break
                    sha.update(bytes, 0, count)
                    md?.update(bytes, 0, count)
                    var at = 0
                    while (partMd != null && at < count) {
                        val take = minOf((count - at).toLong(), partSize - inPart).toInt()
                        partMd.update(bytes, at, take)
                        at += take
                        inPart += take
                        if (inPart == partSize) {
                            partMd5s.add(partMd.digest())
                            inPart = 0
                        }
                    }
                }
            }
            if (partMd != null && inPart > 0) partMd5s.add(partMd.digest())
            Digests(HexFormat.of().formatHex(sha.digest()), md?.digest(), partMd5s)
        }

    // The racy conditional write for vendors without If-Match.
    private suspend fun requireUnchanged(
        key: String,
        etag: String,
    ) {
        val current = api.head(key)
        if (current?.etag != etag) throw RemoteConflictException("'$key' changed on S3 since it was last synced")
    }

    // Set once the vendor refused `If-None-Match` and a HEAD (or, opted in, the listing) took its place. Apart for a copy: a vendor may know the header for a PUT only.
    @Volatile
    private var createGuardRefused = false

    @Volatile
    private var copyGuardRefused = false

    /**
     * [write] as a create that a taken [key] refuses: with `If-None-Match: *` (AWS, MinIO, R2 answer 412, a conflict). A vendor
     * that does not implement the header answers 501, or a 400 whose code names it; then a HEAD ([requireAbsent]) must find the
     * key free, the write goes without the header, and once that worked the header is not sent again. The HEAD is racy and costs
     * a request per object, but a mount's direct upload has no listing to prove the key was absent. [S3Config.createFromListing]
     * drops it. A vendor that honours the header keeps its atomic guard; any other 400 is a real failure.
     */
    private suspend fun <T> createGuarded(
        key: String,
        write: suspend (ifNoneMatch: Boolean) -> T,
    ): T {
        if (!createGuardRefused) {
            try {
                return write(true)
            } catch (e: S3Exception) {
                if (!createGuardRefusal(e)) throw e
                LogPath.info(
                    log,
                    "S3 refused If-None-Match on '{}' ({} {}); {}",
                    LogPath.hashed(key),
                    e.status,
                    e.code,
                    if (config.createFromListing) "a create is backed by the sync's listing from now on (s3_create_from_listing)" else "checking that the key is free with a HEAD instead",
                )
            }
            if (!config.createFromListing) requireAbsent(key)
            return write(false).also { createGuardRefused = true }
        }
        if (!config.createFromListing) requireAbsent(key)
        return write(false)
    }

    // The refusal may retire the guard only when it names the header (or the missing feature) and the vendor does not
    // declare conditional writes; anything else leaves the guard standing.
    private fun createGuardRefusal(e: S3Exception): Boolean {
        if (config.vendor.conditionalWrites) return false
        if (e.status == 501) return true
        if (e.status != 400) return false
        val code = e.code.lowercase().replace("-", "").replace("_", "")
        return "ifnonematch" in code || code == "notimplemented"
    }

    private suspend fun requireAbsent(key: String) {
        if (api.head(key) != null) throw RemoteConflictException("'$key' is on S3 already")
    }

    private suspend fun uploadInParts(
        source: org.krost.unidrive.UploadSource,
        key: String,
        sourceStats: Pair<Long, Long>, // the file's (mtime in ms, size) as the upload read them
        meta: Map<String, String>,
        partMd5s: List<ByteArray>,
        onProgress: ((Long, Long) -> Unit)?,
        complete: suspend (uploadId: String, parts: List<Pair<Int, String>>) -> Unit,
    ) {
        val (mtimeMillis, size) = sourceStats
        val partSize = partSizeFor(size)
        val (uploadId, held) = openUpload(source.resumeKey, key, size, mtimeMillis, partSize, meta)
        val partCount = ((size + partSize - 1) / partSize).toInt()
        val etags = arrayOfNulls<String>(partCount)
        // Up to [partConcurrency] parts at once, each read from disk as its body (the MD5s came from the digest pass). A failed part
        // cancels the others; the upload stays open and recorded, so the next attempt resumes with what S3 holds.
        val permits = kotlinx.coroutines.sync.Semaphore(partConcurrency)
        val progress = Any()
        var sent = 0L
        kotlinx.coroutines.coroutineScope {
            for (index in 0 until partCount) {
                launch {
                    permits.withPermit {
                        val number = index + 1
                        val offset = index * partSize
                        val length = minOf(partSize, size - offset)
                        val md5 = partMd5s[index]
                        val md5Hex = HexFormat.of().formatHex(md5)
                        etags[index] = held[number]?.takeIf { it.size == length && it.etag == md5Hex }?.etag
                            ?: api.uploadPartFrom(key, uploadId, number, source, offset, length, md5)
                        // One report at a time and always growing, whichever part lands first.
                        synchronized(progress) {
                            sent += length
                            onProgress?.invoke(sent, size)
                        }
                    }
                }
            }
        }
        try {
            complete(uploadId, etags.mapIndexed { index, etag -> index + 1 to checkNotNull(etag) })
        } catch (e: RemoteConflictException) {
            // Refused for good (the key changed): nothing re-attempts this upload, so its parts would stay billed. Abort it.
            abortQuietly(key, uploadId)
            uploads.remove(key)
            throw e
        } catch (e: S3Exception) {
            if (e.status in 400..499 && e.status != 408 && e.status != 429) {
                abortQuietly(key, uploadId)
                uploads.remove(key)
            }
            throw e
        }
        uploads.remove(key)
    }

    // The upload to send parts to: the one this profile left open for the same unchanged file, or a new one. A source without a
    // [resumeKey] (X-tra's ciphertext) never resumes one; its upload is still recorded, so a stale one is aborted.
    private suspend fun openUpload(
        resumeKey: String?,
        key: String,
        size: Long,
        mtimeMillis: Long,
        partSize: Long,
        meta: Map<String, String>,
    ): Pair<String, Map<Int, S3Part>> {
        val proofSha256 = meta.getValue(org.krost.unidrive.FrozenNames.S3_SHA256_METADATA_KEY)
        abortStaleUploads(key)
        val pending = uploads.find(key)
        if (pending != null) {
            val same = resumeKey != null && pending.localPath == resumeKey && pending.size == size && pending.mtimeMillis == mtimeMillis &&
                pending.partSize == partSize && pending.proofSha256 == proofSha256
            val held = if (same) api.listParts(key, pending.uploadId) else null
            if (held != null) {
                uploads.save(pending) // a resumed upload is not stale: renew its record's age
                LogPath.info(log, "Resuming the multipart upload of '{}' with {} part(s) already on S3", LogPath.hashed(key), held.size)
                return pending.uploadId to held.associateBy { it.number }
            }
            abortQuietly(key, pending.uploadId)
            uploads.remove(key)
        }
        val uploadId = api.createMultipart(key, meta)
        uploads.save(MultipartStore.Pending(key, uploadId, resumeKey ?: "", size, mtimeMillis, partSize, proofSha256))
        return uploadId to emptyMap()
    }

    // The smallest part size (a whole MiB, at least the configured minimum) that fits [size] into the vendor's part limit.
    internal fun partSizeFor(size: Long): Long {
        val needed = (size + config.vendor.maxParts - 1) / config.vendor.maxParts
        val mib = 1024L * 1024
        val partSize = maxOf(config.minPartSize, (needed + mib - 1) / mib * mib)
        if (partSize > S3Config.MAX_PART_SIZE) throw ProviderException("${size / mib} MiB is more than ${config.vendor.name} can take in one object")
        return partSize
    }

    // An upload whose file is never uploaded again keeps its parts billed until a lifecycle rule ends it. A record idle for
    // [STALE_UPLOAD_DAYS] days is aborted, once per provider instance, when a multipart upload opens ([except] is the key about to
    // open); other uploads wait for the sweep. A record is dropped only when its abort went through: it is the one handle to the billed parts.
    private val staleSweep = kotlinx.coroutines.sync.Mutex()

    @Volatile
    private var staleSwept = false

    private suspend fun abortStaleUploads(except: String) {
        if (staleSwept) return
        staleSweep.withLock {
            if (staleSwept) return
            uploads.olderThan(java.time.Instant.now().minus(java.time.Duration.ofDays(STALE_UPLOAD_DAYS))).filter { it.key != except }.forEach {
                LogPath.info(log, "Aborting the multipart upload of '{}' left open for more than {} days", LogPath.hashed(it.key), STALE_UPLOAD_DAYS)
                if (abortQuietly(it.key, it.uploadId)) uploads.remove(it.key)
            }
            staleSwept = true
        }
    }

    /** A delete of a file that was never uploaded also drops the multipart upload it may have left open. */
    override suspend fun discardStagedUpload(localPath: String) {
        uploads.all().filter { it.localPath == localPath }.forEach {
            abortQuietly(it.key, it.uploadId)
            uploads.remove(it.key)
        }
    }

    @Suppress("TooGenericExceptionCaught") // best effort: S3 drops an abandoned upload by lifecycle rule or never bills more than its parts
    private suspend fun abortQuietly(
        key: String,
        uploadId: String,
    ): Boolean =
        try {
            api.abortMultipart(key, uploadId) // an upload already gone (404) counts as aborted
            true
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("Could not abort the multipart upload of '{}' ({}); its parts stay until a lifecycle rule removes them", LogPath.of(key), e.javaClass.simpleName)
            log.debug("Could not abort the multipart upload of '{}' ({}); its parts stay until a lifecycle rule removes them", key, e.message)
            false
        }

    override suspend fun delete(
        remotePath: String,
        ifMatchETag: String?,
    ) {
        val key = keyOf(remotePath)
        if (key.isEmpty()) throw ProviderException("Refusing to delete the whole bucket")
        val current = api.head(key)
        when {
            current != null -> {
                if (ifMatchETag != null && current.etag != ifMatchETag) {
                    throw RemoteConflictException("'$key' changed on S3 since it was last synced")
                }
                api.delete(key)
            }
            // A guarded delete is a file delete, and the file is gone already, which is what a delete wants. Keys under a
            // same-named prefix are another tree: never touch them.
            ifMatchETag != null -> return
            // No object: a folder (every key below it goes, as a folder delete does on the other providers), or nothing.
            else -> deleteTree("$key/")
        }
    }

    // The id says what the item is: a folder id ends in '/' (folderItem), a file id is the object's key (fileItem). A file id
    // never takes the folder path, so a file already gone is done instead of deleting the keys under a same-named prefix.
    override suspend fun deleteById(
        remoteId: String,
        remotePath: String,
    ) {
        val key = remoteId.trimEnd('/')
        if (key.isEmpty()) throw ProviderException("Refusing to delete the whole bucket")
        if (remoteId.endsWith('/')) {
            deleteTree("$key/")
        } else {
            api.delete(key)
        }
    }

    // S3 has no trash; delete already deletes the object (or the tree below a folder key) for good.
    override suspend fun deletePermanently(remotePath: String): CapabilityResult<Unit> = CapabilityResult.Success(delete(remotePath, null))

    override suspend fun deleteMany(items: List<DeleteRequest>): List<Throwable?> =
        deleteFileKeys(api, items, log) { item -> deleteOneCatching(item) }

    // The default goes by the path (delete without a guard), which would take the folder path for a gone file: go by the id.
    override suspend fun deletePermanentlyById(
        remoteId: String,
        remotePath: String,
    ): CapabilityResult<Unit> = CapabilityResult.Success(deleteById(remoteId, remotePath))

    private suspend fun deleteTree(prefix: String) = deleteKeys(allKeys(prefix), prefix)

    // Every key of [keys] (all under [prefix]) or an exception: a delete that leaves some behind is not a success.
    private suspend fun deleteKeys(
        keys: List<String>,
        prefix: String,
    ) {
        var failed = 0
        for (batch in keys.chunked(S3Api.MAX_BATCH_DELETE)) {
            val (inBody, alone) = batch.partition(S3Keys::isXmlSafe)
            // A key XML cannot carry goes through a single DELETE.
            alone.forEach { api.delete(it) }
            if (inBody.isEmpty()) continue
            failed +=
                try {
                    api.deleteMany(inBody).size
                } catch (e: S3Exception) {
                    // A vendor without DeleteObjects: one call per key.
                    log.info("Batch delete refused ({}); deleting {} key(s) one by one", e.code, inBody.size)
                    inBody.forEach { api.delete(it) }
                    0
                }
        }
        if (failed > 0) throw ProviderException("S3 could not delete $failed of ${keys.size} object(s) under '$prefix'")
    }

    private suspend fun allKeys(prefix: String): List<String> = allObjects(prefix).map { it.key }

    /** Every object under [prefix] as the listing reports it: key, size and ETag, no HEAD per key. */
    private suspend fun allObjects(prefix: String): List<S3Object> {
        val objects = mutableListOf<S3Object>()
        val pages = pageGuard("The S3 listing under '$prefix'")
        val skipped = DotSegmentSkips()
        var token: String? = null
        do {
            val page = api.list(prefix, token = token)
            objects += page.objects.filter { skipped.admits(it.key) }
            pages.follow(page.nextToken)
            token = page.nextToken
        } while (token != null)
        skipped.summarise(log)
        return objects
    }

    /** Every key under [prefix] with its ETag: what a move's destination already holds. */
    private suspend fun keysWithEtags(prefix: String): Map<String, String?> {
        val keys = linkedMapOf<String, String?>()
        val pages = pageGuard("The S3 listing under '$prefix'")
        var token: String? = null
        do {
            val page = api.list(prefix, token = token)
            page.objects.forEach { keys[it.key] = it.etag }
            pages.follow(page.nextToken)
            token = page.nextToken
        } while (token != null)
        return keys
    }

    // A folder that holds an object needs no marker; the engine calls createFolder only when the folder is empty at the end of the pass or the user made it.
    override fun implicitFolder(path: String): CapabilityResult<CloudItem> = CapabilityResult.Success(folderItem(path))

    override suspend fun createFolder(path: String): CloudItem {
        val key = keyOf(path)
        if (key.isEmpty()) return folderItem("/")
        api.put("$key/", null)
        return folderItem(pathOf(key))
    }

    /** Copy, then delete the source: S3 has no rename. A guarded move ([ifMatchETag]) is a file's, and copies only that version. A folder moves key by key; a taken destination key is refused ([RemoteConflictException]) before the first copy. */
    override suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem {
        val from = keyOf(fromPath)
        val to = keyOf(toPath)
        val source = api.head(from)
        if (source != null) {
            val copied = copyObject(source, to, ifMatchETag, free = destinationIsFree(source, to))
            api.delete(from)
            val there = api.head(to) ?: throw ProviderException("S3 does not show '$to' right after the copy")
            // Another device's write since the copy: the item names the copy's version, so the next poll reads theirs.
            return fileItem(if (copied == null || copied == there.etag) there else source.copy(key = to, etag = copied, encryptionKnown = false))
        }
        if (ifMatchETag != null) throw nothingAt(fromPath)
        // Only an object above the single-copy limit is HEADed, for the mtime its multipart copy writes again.
        val listed = allObjects("$from/")
        if (listed.isEmpty()) throw nothingAt(fromPath)
        val keys = listed.map { it.key }
        val sources = listed.map { it.key to it }
        val leftovers = refuseTakenFolderDestination(sources, from, to)
        copyAll(sources.map { (key, obj) -> obj to "$to/" + key.removePrefix("$from/") }, leftovers)
        // As a folder delete: a key the store refuses, or a vendor without DeleteObjects, must not leave the source beside its copy under a success.
        deleteKeys(keys, "$from/")
        return folderItem(pathOf(to))
    }

    private fun nothingAt(path: String) = S3Exception("S3 has nothing at '$path'", 404, "NoSuchKey")

    // A move refuses a key it would write when the key holds other bytes. The check is per key the move writes: a folder move beside foreign keys merges,
    // and a key holding exactly the source's bytes (the ETag a CopyObject leaves behind) is an interrupted attempt's leftover the copy may go over again. On
    // the retry of a partly failed folder move the deleted source keys are gone, so only per-key checks converge. ETags that cannot be compared hold other bytes, the safe side.
    private suspend fun destinationIsFree(
        source: S3Object,
        to: String,
    ): Boolean {
        val there = api.head(to) ?: return true
        if (sameBytes(source.etag, there.etag)) return false
        throw RemoteConflictException("'$to' is on S3 already; the move would replace its bytes")
    }

    private suspend fun refuseTakenFolderDestination(
        sources: List<Pair<String, S3Object>>,
        from: String,
        to: String,
    ): Set<String> {
        val there = keysWithEtags("$to/")
        for ((key, obj) in sources) {
            val target = "$to/" + key.removePrefix("$from/")
            // containsKey, not a null-safe get: an object without an ETag is present, with unknown bytes.
            if (!there.containsKey(target)) continue
            if (!sameBytes(obj.etag, there[target])) {
                throw RemoteConflictException("'$target' is on S3 already; the move would replace its bytes")
            }
        }
        return there.keys
    }

    // Equal only when both ETags are known: an unknown one cannot prove a leftover and holds other bytes, the safe side.
    private fun sameBytes(
        left: String?,
        right: String?,
    ): Boolean = left != null && right != null && left == right

    // The copies of a folder move, [MOVE_COPY_CONCURRENCY] at a time. A source key gone since the listing is skipped; the
    // first other failure cancels the copies still running and is thrown, with the source untouched.
    private suspend fun copyAll(
        copies: List<Pair<S3Object, String>>,
        leftovers: Set<String>,
    ) {
        val permits = kotlinx.coroutines.sync.Semaphore(MOVE_COPY_CONCURRENCY)
        kotlinx.coroutines.coroutineScope {
            for ((listed, target) in copies) {
                launch {
                    permits.withPermit {
                        val source = if (listed.size > S3Config.MAX_SINGLE_COPY) api.head(listed.key) ?: return@withPermit else listed
                        try {
                            copyObject(source, target, free = target !in leftovers)
                        } catch (e: S3Exception) {
                            if (e.status != 404 || e.code != "NoSuchKey") throw e
                            LogPath.info(log, "'{}' is gone since the listing; the move copies the rest", LogPath.hashed(listed.key))
                        }
                    }
                }
            }
        }
    }

    // One CopyObject up to 5 GiB; above, a multipart upload of server-side part copies (every vendor). Answers the new ETag.
    @Suppress("TooGenericExceptionCaught") // the half-made copy is aborted, then the failure is rethrown unchanged
    private suspend fun copyObject(
        source: S3Object,
        to: String,
        ifMatch: String? = null,
        free: Boolean,
    ): String? {
        if (source.size <= S3Config.MAX_SINGLE_COPY) {
            return if (free && !copyGuardRefused) copyToFreeKey(source, to, ifMatch) else api.copy(source.key, to, ifMatch)
        }
        val partSize = maxOf(partSizeFor(source.size), COPY_PART_SIZE)
        val meta = source.mtime?.let { mapOf("mtime" to S3Api.epochText(it)) } ?: emptyMap()
        val uploadId = api.createMultipart(to, meta)
        try {
            val parts = mutableListOf<Pair<Int, String>>()
            var offset = 0L
            var number = 1
            while (offset < source.size) {
                val end = minOf(offset + partSize, source.size) - 1
                parts += number to api.uploadPartCopy(to, uploadId, number, source.key, offset..end, ifMatch)
                offset = end + 1
                number++
            }
            if (!free) return api.completeMultipart(to, uploadId, parts)
            return createGuarded(to) { api.completeMultipart(to, uploadId, parts, ifNoneMatch = it) }
        } catch (e: Exception) {
            abortQuietly(to, uploadId)
            throw e
        }
    }

    // A copy that a key taken since the check refuses (412). The source's own bytes there are this copy, sent twice.
    private suspend fun copyToFreeKey(
        source: S3Object,
        to: String,
        ifMatch: String?,
    ): String? =
        try {
            api.copy(source.key, to, ifMatch, ifNoneMatch = true)
        } catch (e: RemoteConflictException) {
            val there = api.head(to)?.etag
            if ((ifMatch != null && ifMatch != source.etag) || !sameBytes(source.etag, there)) throw e
            there
        } catch (e: S3Exception) {
            if (!createGuardRefusal(e)) throw e
            log.info("S3 refused If-None-Match on a copy ({} {}); a move relies on its look at the new key from now on", e.status, e.code)
            copyGuardRefused = true
            api.copy(source.key, to, ifMatch)
        }

    // A listing carries the service's Last-Modified, not the writable `x-amz-meta-mtime`; setObjectTime compares that one itself.
    override val listsSettableTime: Boolean get() = false

    // A copy of the object onto itself with the new `x-amz-meta-mtime` (S3SetTimes.kt); the item is the next listing's.
    override suspend fun setModifiedTime(remoteId: String, remotePath: String, modified: Instant, ifMatch: String?): CapabilityResult<CloudItem> =
        when (val set = api.setObjectTime(keyOf(remotePath), remotePath, modified, ifMatch)) {
            is S3TimeSet.Done -> CapabilityResult.Success(fileItem(set.obj))
            is S3TimeSet.Refused -> CapabilityResult.Unsupported(Capability.SetModifiedTime, "S3 cannot change this object's time in place: ${set.why}")
        }

    /** A presigned GET. S3 caps it at seven days and cannot put a password on it. */
    override suspend fun share(
        path: String,
        expiryHours: Int,
        password: String?,
    ): CapabilityResult<String> {
        if (password != null) throw ProviderException("An S3 link cannot carry a password")
        val seconds = if (expiryHours <= 0) MAX_PRESIGN_SECONDS else minOf(expiryHours * 3600L, MAX_PRESIGN_SECONDS)
        return CapabilityResult.Success(api.presign(keyOf(path), seconds))
    }

    private fun fileItem(obj: S3Object): CloudItem =
        CloudItem(
            id = obj.key,
            name = nameOf(obj.key),
            path = pathOf(obj.key),
            size = obj.size,
            isFolder = false,
            modified = obj.lastModified,
            created = null,
            // Listings do not say whether the object uses KMS or SSE-C; their ETags are opaque write tokens.
            // A HEAD can identify a plain single-part MD5, which can additionally verify the content.
            hash = obj.etag?.takeIf { obj.encryptionKnown && !obj.sseKmsOrCustomer && it.matches(MD5_ETAG) },
            mimeType = null,
            version = obj.etag,
        )

    private fun folderItem(path: String): CloudItem {
        val key = keyOf(path)
        return CloudItem(
            id = if (key.isEmpty()) "" else "$key/",
            name = nameOf(key),
            path = if (key.isEmpty()) "/" else "/$key",
            size = 0,
            isFolder = true,
            modified = null,
            created = null,
            hash = null,
            mimeType = null,
        )
    }

    companion object {
        private const val FULL_LISTING = "full-listing"
        private const val FOLDER_PROBE_KEYS = 100
        private const val STALE_UPLOAD_DAYS = 14L

        // Parts of one upload in flight at once unless the daemon says otherwise; each streams from disk, none is buffered.
        const val DEFAULT_PART_CONCURRENCY = 4
        private const val MAX_PRESIGN_SECONDS = 7L * 24 * 3600
        private const val COPY_PART_SIZE = 512L * 1024 * 1024
        private const val MOVE_COPY_CONCURRENCY = 8
        private val MD5_ETAG = Regex("[0-9a-fA-F]{32}")
        private val SHA256_HEX = Regex("[0-9a-fA-F]{64}")
        private const val SHA256_PROOF = "s3_sha256_metadata"

        // Exactly one leading slash comes off: an object whose key starts with one (another tool's `/a.txt`, listed
        // at `//a.txt`) must be addressed at that same key. Trailing slashes are folder addressing, never part of a file key.
        fun keyOf(path: String): String = path.removePrefix("/").trimEnd('/')

        private fun prefixOf(path: String): String = keyOf(path).let { if (it.isEmpty()) "" else "$it/" }

        fun pathOf(key: String): String = "/" + key.trimEnd('/')

        private fun nameOf(key: String): String = key.trimEnd('/').substringAfterLast('/')
    }
}

// Every loop follows the token of a continuation only (page one is fetched first, without one), so the cap admits 10001 requests, not 10000.
private fun pageGuard(what: String) =
    PageGuard(
        "$what answered a page token it was already asked for; the listing stopped incomplete",
        "$what was still paging after 10000 pages; the listing stopped incomplete",
    )
