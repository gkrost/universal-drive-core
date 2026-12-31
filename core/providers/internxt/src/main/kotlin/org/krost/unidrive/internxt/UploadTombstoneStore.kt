package org.krost.unidrive.internxt

import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.krost.unidrive.UnidriveJson
import org.krost.unidrive.io.OwnerOnlyAtomicWrite
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.HexFormat

/**
 * Stands in for Internxt's missing resumable upload: a JSON sidecar per upload plus the staged ciphertext, under
 * `${tokenPath}/upload-tombstones/<sha256(localPath)>.{json,enc}`, so a killed upload resumes with the same
 * indexBytes, iv, fileKey, ciphertext and hash: no re-encrypt, no orphan shard commits.
 *
 * The sidecar is written atomically ([OwnerOnlyAtomicWrite]). The ciphertext is overwritten in place and not forced;
 * a resume compares its size and hash with the record ([vouchesFor]) and rotates the tombstone when a crash left
 * other bytes. Staleness is the caller's call; the TTLs are [InternxtConfig.RESUME_TTL_MS] and
 * [InternxtConfig.URL_TTL_MS].
 */
internal class UploadTombstoneStore(
    private val tombstoneDir: Path,
) {
        // Test seam: the failure [write] injects, to hold a sidecar write back.
    @Volatile
    internal var writeFailure: (UploadTombstone) -> java.io.IOException? = { null }

        // Test seams: how many sweeps ran, and which sidecar a sweep read.
    internal val sweepCount = java.util.concurrent.atomic.AtomicInteger()

    @Volatile
    internal var sidecarReadObserver: (String) -> Unit = {}

        // Test seam: runs just before a caller claims the sweep flag.
    @Volatile
    internal var beforeSweepClaim: () -> Unit = {}

    private val sweeping = java.util.concurrent.atomic.AtomicBoolean(false)
    private val lastSweepAtMs = java.util.concurrent.atomic.AtomicLong(Long.MIN_VALUE)

        /**
     * [gc] gated for the per-upload call: it sweeps once per [intervalMs] and never twice at once (one sweep per
     * upload made a queue pass O(n^2)).
     */
    fun gcIfDue(
        maxAgeMs: Long,
        inFlightPathHashes: Set<String> = emptySet(),
        intervalMs: Long = InternxtConfig.TOMBSTONE_GC_INTERVAL_MS,
        nowMs: () -> Long = { System.nanoTime() / 1_000_000L }, // monotonic: a wall-clock step back must not stall sweeps
    ) {
        beforeSweepClaim()
        if (!sweeping.compareAndSet(false, true)) return
        try {
                        // Read only while holding the flag, so a claimant after another's sweep sees that sweep's start.
            val now = nowMs()
            val last = lastSweepAtMs.get()
            if (last != Long.MIN_VALUE && now - last < intervalMs) return
            lastSweepAtMs.set(now)
            sweepCount.incrementAndGet()
            gc(maxAgeMs, inFlightPathHashes)
        } finally {
            sweeping.set(false)
        }
    }
        /** Null when the sidecar is absent, malformed, unreadable right now or of another schema; see [readTombstone]. */
    fun read(pathHash: String): UploadTombstone? =
        when (val read = readTombstone(pathHash)) {
            is TombstoneRead.Parsed -> read.tombstone
            else -> null
        }

        /** The typed read behind [read]: only a malformed sidecar is garbage, an unreadable one may be being rewritten. */
    fun readTombstone(pathHash: String): TombstoneRead {
        val jsonPath = tombstoneDir.resolve("$pathHash.json")
        if (!Files.exists(jsonPath)) return TombstoneRead.Absent
        val raw =
            try {
                sidecarReadObserver(pathHash)
                Files.readString(jsonPath)
            } catch (e: java.io.IOException) {
                return TombstoneRead.Unreadable(e)
            } catch (e: SecurityException) {
                return TombstoneRead.Unreadable(e)
            }
        return try {
            val parsed = json.decodeFromString(UploadTombstone.serializer(), raw)
            if (parsed.schema != UploadTombstone.CURRENT_SCHEMA) TombstoneRead.ForeignSchema else TombstoneRead.Parsed(parsed)
        } catch (_: Exception) {
            TombstoneRead.Malformed
        }
    }

        /**
     * Atomic write of the sidecar; the caller refreshes [UploadTombstone.tombstoneWrittenAtMillis]. The replace forces
     * the temp file to disk before the move (an empty tombstone after a power loss forced a re-encrypt) and retries
     * while a reader holds the target (Windows: AccessDeniedException, brief).
     */
    fun write(
        pathHash: String,
        tombstone: UploadTombstone,
    ) {
        writeFailure(tombstone)?.let { throw it }
        ensureDir()
        val finalPath = tombstoneDir.resolve("$pathHash.json")
        OwnerOnlyAtomicWrite.replace(
            finalPath,
            json.encodeToString(UploadTombstone.serializer(), tombstone).toByteArray(),
        )
    }

        /** Drops the sidecar and the ciphertext of [pathHash]; missing files are ignored. */
    fun discard(pathHash: String) {
        Files.deleteIfExists(tombstoneDir.resolve("$pathHash.json"))
        Files.deleteIfExists(tombstoneDir.resolve("$pathHash.json.tmp"))
        Files.deleteIfExists(ciphertextPath(pathHash))
    }

        /** Drops everything in the store (sign-out); a file that cannot be removed is skipped. */
    fun discardAll() {
        if (!Files.isDirectory(tombstoneDir)) return
        val entries =
            try {
                Files.list(tombstoneDir).use { it.toList() }
            } catch (_: Exception) {
                return
            }
        for (path in entries) {
            try {
                Files.deleteIfExists(path)
            } catch (_: Exception) {
                                // The next sign-in's bucket check keeps a leftover from being resumed anyway.
            }
        }
    }

        /** The deterministic ciphertext file of [pathHash]. */
    fun ciphertextPath(pathHash: String): Path = tombstoneDir.resolve("$pathHash.enc")

        /**
     * Sweeps tombstones whose local file is gone or which are older than [maxAgeMs]. It deletes only on proof: uploads
     * in [inFlightPathHashes] are skipped, a sidecar whose file mtime is younger than [graceMs] is left (it may be
     * mid-rewrite), and an unreadable one is left alone. A garbage one past the grace period goes.
     */
    fun gc(
        maxAgeMs: Long,
        inFlightPathHashes: Set<String> = emptySet(),
        graceMs: Long = InternxtConfig.TOMBSTONE_GC_GRACE_MS,
    ) {
        if (!Files.isDirectory(tombstoneDir)) return
        val nowMillis = System.currentTimeMillis()
        val entries =
            try {
                Files.list(tombstoneDir).use { stream ->
                    stream.toList()
                }
            } catch (_: Exception) {
                return
            }
        for (path in entries) {
                        // A delete that loses a race with a holder of the file must not fail the upload this runs under.
            runCatching {
                val name = path.fileName.toString()
                if (!name.endsWith(".json")) return@runCatching
                val pathHash = name.removeSuffix(".json")
                if (pathHash in inFlightPathHashes) return@runCatching
                val fileAgeMs =
                    runCatching { nowMillis - Files.getLastModifiedTime(path).toMillis() }
                        .getOrDefault(Long.MAX_VALUE)
                if (fileAgeMs < graceMs) return@runCatching
                when (val read = readTombstone(pathHash)) {
                    is TombstoneRead.Unreadable -> return@runCatching
                    is TombstoneRead.Malformed, is TombstoneRead.ForeignSchema -> {
                                                // Not a tombstone at all.
                        discard(pathHash)
                    }
                    is TombstoneRead.Parsed -> {
                        val tomb = read.tombstone
                        val ageMs = nowMillis - tomb.tombstoneWrittenAtMillis
                        val localStillExists =
                            try {
                                Files.exists(java.nio.file.Paths.get(tomb.localPath))
                            } catch (_: Exception) {
                                false
                            }
                        if (ageMs > maxAgeMs || !localStillExists) {
                            discard(pathHash)
                        }
                    }
                    else -> {}
                }
            }
        }
    }

    private fun ensureDir() {
        if (Files.isDirectory(tombstoneDir)) return
        Files.createDirectories(tombstoneDir)
        tryRestrictPermissions(tombstoneDir)
    }

    private fun tryRestrictPermissions(path: Path) {
                // POSIX only; on Windows the parent profile dir carries the ACLs.
        try {
            val view = Files.getFileAttributeView(path, java.nio.file.attribute.PosixFileAttributeView::class.java)
            if (view != null) {
                val perms =
                    if (Files.isDirectory(path)) {
                        java.nio.file.attribute.PosixFilePermissions.fromString("rwx------")
                    } else {
                        java.nio.file.attribute.PosixFilePermissions.fromString("rw-------")
                    }
                view.setPermissions(perms)
            }
        } catch (_: Exception) {
                        // The parent profile dir already restricts access.
        }
    }

    companion object {
        private val json: Json = UnidriveJson

                // Read buffer of contentFingerprint.
        private const val FINGERPRINT_BUFFER_BYTES: Int = 64 * 1024

                // Not hex, so it never equals a hashed fingerprint.
        private const val NO_RESUME_FINGERPRINT: String = "no-resume"

                /** The per-upload key: SHA-256 of the path string as given; the caller normalises. */
        fun pathHash(localPathString: String): String {
            val digest = MessageDigest.getInstance("SHA-256")
            val bytes = digest.digest(localPathString.toByteArray(Charsets.UTF_8))
            return HexFormat.of().formatHex(bytes)
        }

                /**
         * SHA-256 over the whole file. mtime and size do not prove content identity (writers can restore mtime), so the
         * tombstone pins this and the provider compares it before reusing `indexBytes`. Head and tail alone let a
         * same-size rewrite in the middle resume onto the old ciphertext. A read error throws, so nothing resumes on a
         * partial value.
         */
        fun contentFingerprint(localPath: Path): String = Files.newInputStream(localPath).use(::sha256Hex)

                /**
         * The fingerprint of an [org.krost.unidrive.UploadSource]. One without a resume key is not read: its tombstone
         * is one-off, so nothing compares it.
         */
        fun contentFingerprint(source: org.krost.unidrive.UploadSource): String {
            source.localPath?.let { return contentFingerprint(it) }
            if (source.resumeKey == null) return NO_RESUME_FINGERPRINT
            return source.open(0).use(::sha256Hex)
        }

        private fun sha256Hex(input: java.io.InputStream): String {
            val digest = MessageDigest.getInstance("SHA-256")
            val buffer = ByteArray(FINGERPRINT_BUFFER_BYTES)
            while (true) {
                val read = input.read(buffer)
                if (read < 0) break
                digest.update(buffer, 0, read)
            }
            return HexFormat.of().formatHex(digest.digest())
        }
    }
}

// Whether [staged] holds the ciphertext this record pins. Once the finish answered nothing reads it again, so it is not
// hashed. [hash] false asks the size alone: a resume at PUT_DONE hashes where a lost session PUTs the shard again.
internal fun UploadTombstone.vouchesFor(
    staged: Path,
    hash: Boolean = true,
): Boolean {
    val finished = stage == UploadTombstone.Stage.FINISH_DONE && (bridgeFileId != null || multipart?.bucketEntryId != null)
    val sizeMatches = hashHex != null && Files.exists(staged) && Files.size(staged) == encryptedSize
    return sizeMatches && (finished || !hash || UploadTombstoneStore.contentFingerprint(staged) == hashHex)
}

/** A resume at PUT_DONE found other bytes than the record's where the shard is PUT again. The record is gone. */
internal class StagedCiphertextUnusable : RuntimeException("the staged ciphertext is not the record's where it is read again")

// Runs [staged] once more, from a cold start, after [StagedCiphertextUnusable]: the record is discarded before it is
// thrown, so the second run encrypts under fresh index bytes.
@Suppress("SwallowedException") // the exception says only what the line above does; the second run is the answer
internal suspend fun <T> restartingColdOnce(staged: suspend () -> T): T =
    try {
        staged()
    } catch (e: StagedCiphertextUnusable) {
        staged()
    }

/**
 * What reading a sidecar found. Only "malformed" is garbage a cleanup may delete; an "unreadable" one may belong to
 * an upload that is rewriting it.
 */
internal sealed interface TombstoneRead {
        /** No sidecar on disk. */
    data object Absent : TombstoneRead

        /** Reading threw (an IO error, on Windows a sharing violation). */
    data class Unreadable(val cause: Exception) : TombstoneRead

        /** The bytes do not parse. */
    data object Malformed : TombstoneRead

        /** Parses, but not the current schema. */
    data object ForeignSchema : TombstoneRead

        /** A current-shape tombstone. */
    data class Parsed(val tombstone: UploadTombstone) : TombstoneRead
}

/**
 * The record of an in-flight upload. [tombstoneWrittenAtMillis] refreshes on each write, so a presigned PUT URL older
 * than [InternxtConfig.URL_TTL_MS] is not reused. It stores `indexBytesHex` (with the mnemonic it derives key and IV;
 * it is no key itself), never the fileKey, the mnemonic or the IV: without the mnemonic a leaked tombstone decrypts
 * nothing.
 */
@Serializable
internal data class UploadTombstone(
    val schema: Int = CURRENT_SCHEMA,
    val localPath: String,
    val localMtimeMillis: Long,
    val localSize: Long,
    val bucket: String,
    val folderUuid: String,
    val plainName: String,
    val ext: String?,
    val indexBytesHex: String,
    val shardUuid: String? = null,
    val bridgePutUrl: String? = null,
    val encryptedSize: Long? = null,
    val hashHex: String? = null,
    val existingRemoteId: String? = null,
        /**
     * Whole-file SHA-256 from cold start, or `no-resume`. Missing or mismatched forces a fresh upload with new index
     * bytes.
     */
    val contentFingerprintHex: String? = null,
    val stage: Stage,
    val startedAtMillis: Long,
    val tombstoneWrittenAtMillis: Long,
        /**
     * Multipart session state, only when the upload went out in parts. A resume within the URL TTL PUTs only the missing
     * parts; past it the part records are dropped and all parts are PUT again from the staged `.enc`, never re-encrypted.
     */
    val multipart: MultipartResume? = null,
        /**
     * The Bridge's file id once `finishUpload` answered ([Stage.FINISH_DONE]): a resume goes on to createFile instead of
     * finishing the exhausted session again (409, and a refusal when no entry is listed yet). Null in an older sidecar.
     */
    val bridgeFileId: String? = null,
        /**
     * The [existingRemoteId] the keep_overwritten rename already archived. If the create after it fails, the retry
     * neither renames again nor checks the write token (the rename changed the modification time).
     */
    val archivedPriorId: String? = null,
) {
    enum class Stage {
        ENCRYPTING,
        PUT_PENDING,
        PUT_DONE,
        FINISH_DONE,
    }

    companion object {
                // Schema 1 has no content fingerprint, so such a tombstone is discarded, never resumed.
        const val CURRENT_SCHEMA: Int = 2
    }
}

/** One completed part: its 0-based index and the server's ETag. */
@Serializable
internal data class MultipartPartRecord(
    val index: Int,
    val etag: String,
)

/**
 * What a multipart upload persists between attempts. [bucketEntryId] is set as soon as the finish answers, so a crash
 * before the Drive registration resumes without finishing again.
 */
@Serializable
internal data class MultipartResume(
    val chunkSize: Long,
    val numParts: Int,
    val uploadId: String,
    val sessionUuid: String,
    val urls: List<String>,
    val parts: List<MultipartPartRecord> = emptyList(),
    val bucketEntryId: String? = null,
        // When the URLs were minted. Their expiry is absolute, so a session's age runs from here, never from the last
        // sidecar write. 0 (an older sidecar) reads as expired.
    val issuedAtMillis: Long = 0,
)
