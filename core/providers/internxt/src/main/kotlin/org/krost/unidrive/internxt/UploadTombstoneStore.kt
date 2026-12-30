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
 * Compensates for Internxt's missing resumable-upload protocol by recording
 * per-upload progress to a JSON sidecar + a co-located encrypted-ciphertext
 * temp file. A daemon kill between encrypt and finishUpload can resume the
 * exact same `indexBytes` / iv / fileKey / ciphertext / hash on the next
 * `upload()` call for the same local path — no re-encrypt, no orphan shard
 * commits.
 *
 * Storage layout: `${tokenPath}/upload-tombstones/<sha256(localPath)>.json`
 * + `${tokenPath}/upload-tombstones/<sha256(localPath)>.enc`. POSIX 0600
 * where the platform supports it (Internxt creds live next door on the
 * same mode). The directory is created lazily on first write.
 *
 * Atomicity: the JSON sidecar goes through [OwnerOnlyAtomicWrite.replace] — a `.tmp` sibling that is owner-only
 * before its first byte and forced to disk, then an atomic rename where the file system can (a plain replace
 * where it cannot), so a crash mid-write never leaves a half-parsed or empty tombstone visible. The ciphertext temp
 * file is overwritten in place and not forced; a resume compares its size and hash with the record
 * ([vouchesFor]) and rotates the tombstone when a crash left other bytes.
 *
 * Staleness is the caller's call. The store hands back what's on disk and
 * exposes [discard] for the caller to drop a tombstone whose preconditions
 * no longer match. The 7-day / 10-minute thresholds live on
 * [InternxtConfig.RESUME_TTL_MS] / [InternxtConfig.URL_TTL_MS].
 */
internal class UploadTombstoneStore(
    private val tombstoneDir: Path,
) {
    // Test seam (gkrost/unidrive-cli#456): the failure [write] injects, so a test can hold a sidecar write back
    // without controlling the rename (which OwnerOnlyAtomicWrite owns now). Production never sets it.
    @Volatile
    internal var writeFailure: (UploadTombstone) -> java.io.IOException? = { null }

    // Test seams (gkrost/unidrive-cli#1079): how many sweeps ran, and which sidecar a sweep read.
    internal val sweepCount = java.util.concurrent.atomic.AtomicInteger()

    @Volatile
    internal var sidecarReadObserver: (String) -> Unit = {}

    // Test seam (gkrost/unidrive-cli#1079): runs just before a caller claims the sweep flag.
    @Volatile
    internal var beforeSweepClaim: () -> Unit = {}

    private val sweeping = java.util.concurrent.atomic.AtomicBoolean(false)
    private val lastSweepAtMs = java.util.concurrent.atomic.AtomicLong(Long.MIN_VALUE)

    /**
     * [gc] gated for the per-upload call site (gkrost/unidrive-cli#1079): the first call sweeps, later ones only
     * once [intervalMs] has passed since the last sweep started, and never two at once — a caller that finds a
     * sweep running or not yet due returns at once. Every sidecar is read O(n) per sweep, so one per upload made
     * a queue pass O(n^2).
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
            // Read the clock and the last start only while holding the flag, so a caller that claims it after
            // another's sweep finished sees that sweep's start and does not scan again (#1079 review).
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
    /**
     * Read the tombstone at [pathHash] if present. Returns null when the
     * sidecar is absent, malformed, unreadable right now, or its schema
     * discriminator doesn't match the current shape (a future schema bump
     * will route the old shape into discard rather than try to parse it).
     * Callers that must tell "not readable at the moment" apart from "not a
     * tombstone at all" read [readTombstone].
     */
    fun read(pathHash: String): UploadTombstone? =
        when (val read = readTombstone(pathHash)) {
            is TombstoneRead.Parsed -> read.tombstone
            else -> null
        }

    /**
     * The typed read behind [read]. "Unreadable" — the file is there but the
     * read threw (an IO error, on Windows a sharing violation while another
     * writer holds it) — stays apart from "malformed" — the bytes are there
     * but not a tombstone. Only a malformed one is garbage the cleanup pass
     * may discard; an unreadable one may belong to an upload that is
     * rewriting it this instant.
     */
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
     * Atomic write of [tombstone] to its `.json` sidecar. Caller is
     * responsible for refreshing [UploadTombstone.tombstoneWrittenAtMillis]
     * to `Instant.now().toEpochMilli()` on every transition — the store
     * just persists what's handed in.
     *
     * gkrost/unidrive-cli#456: the one local replace does the whole dance the store used to keep by hand — the bytes
     * land on an owner-only temp file that is forced to disk before the move (a power loss never leaves an empty
     * tombstone behind, which used to force a re-encrypt), and the move is retried while a reader holds the target
     * (archive#1203: on Windows the rename over an existing sidecar fails with AccessDeniedException while another
     * handle holds it without delete sharing; that is brief).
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

    /**
     * Drop the JSON sidecar AND any co-located ciphertext file for
     * [pathHash]. Idempotent — missing files are ignored. Called both on
     * upload success (cleanup) and on stale-tombstone detection (discard).
     */
    fun discard(pathHash: String) {
        Files.deleteIfExists(tombstoneDir.resolve("$pathHash.json"))
        Files.deleteIfExists(tombstoneDir.resolve("$pathHash.json.tmp"))
        Files.deleteIfExists(ciphertextPath(pathHash))
    }

    /**
     * Drop every tombstone, ciphertext file and leftover temp file of the store (a sign-out: all of them
     * belong to the account that is leaving). Idempotent; a file that cannot be removed is skipped.
     */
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
                // Best effort: the next sign-in's bucket check keeps a leftover from being resumed anyway.
            }
        }
    }

    /**
     * Deterministic ciphertext temp-file location for [pathHash]. The
     * resume path writes here on stage 3 and the in-flight path reads
     * from here on stages 5-7; success-path cleanup runs through
     * [discard].
     */
    fun ciphertextPath(pathHash: String): Path = tombstoneDir.resolve("$pathHash.enc")

    /**
     * Sweep tombstones whose underlying `local_path` no longer exists OR
     * whose `tombstone_written_at_millis` is older than [maxAgeMs]. `upload()`
     * reaches it through [gcIfDue] (once per interval, single-flight), so
     * stale tombstones from old kills don't accumulate. One pass reads every
     * sidecar once: O(entries).
     *
     * The pass deletes only what it has proof to delete: the sidecar of
     * [inFlightPathHashes] (the uploads this process is running) is skipped,
     * one younger than [graceMs] — counted from the sidecar file's mtime, so
     * it covers unparseable sidecars too — is left for a later pass (it may
     * be mid-rewrite), and one that cannot be read right now is left alone.
     * A sidecar that parsed as garbage past the grace period is still
     * discarded, as before.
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
            // A delete that loses a race with a process holding the file must not fail the
            // upload this pass runs under; the entry is judged again on the next pass.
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
                        // Not a tombstone at all — kill the pair.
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
        // POSIX-only; no-op on Windows where the parent profile dir already
        // carries the appropriate ACLs.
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
            // Best-effort; the parent profile dir already restricts access.
        }
    }

    companion object {
        private val json: Json = UnidriveJson

        // Read buffer of contentFingerprint.
        private const val FINGERPRINT_BUFFER_BYTES: Int = 64 * 1024

        // The fingerprint of a source that never resumes: not hex, so it never equals a hashed one.
        private const val NO_RESUME_FINGERPRINT: String = "no-resume"

        /**
         * `sha256(localPath.absolute().toString())` as lowercase hex.
         * Used as the stable per-upload key so concurrent `upload()` calls
         * for different paths can't collide. Path normalisation is left
         * to the caller — the same path string in always produces the
         * same hash out.
         */
        fun pathHash(localPathString: String): String {
            val digest = MessageDigest.getInstance("SHA-256")
            val bytes = digest.digest(localPathString.toByteArray(Charsets.UTF_8))
            return HexFormat.of().formatHex(bytes)
        }

        /**
         * Content-identity fingerprint (archive#311): SHA-256 over the whole file, lowercase hex. mtime+size alone do not
         * prove content identity — in-place writers that restore mtime (`rsync --times`, editors that save in place) can
         * swap bytes underneath a resume — so the tombstone pins this fingerprint at cold start and the provider
         * re-derives and compares it before any reuse of the pinned `indexBytes`.
         *
         * #1046 item 13: it covered only the first and last 64 KiB, so a same-size rewrite in the middle resumed onto
         * the staged ciphertext of the old content. The whole file costs one more read of it per upload (measured at
         * 0.65 to 0.75 s per 2 GB, warm cache). A record pinned by the head-and-tail form still matches only where both
         * forms hashed the same bytes (a file of at most 64 KiB, or of exactly 128 KiB); any other is discarded as drift
         * and the upload starts fresh. A read error throws: no partial fingerprint is returned, so no resume follows it.
         */
        fun contentFingerprint(localPath: Path): String = Files.newInputStream(localPath).use(::sha256Hex)

        /**
         * [contentFingerprint] of an [org.krost.unidrive.UploadSource] (GHSA-2gr6 item 2): a source with a real file is
         * that file's fingerprint; one without is read whole through [org.krost.unidrive.UploadSource.open]. A source
         * without a resume key is not read: its tombstone key is one-off and dropped when the upload ends, so nothing
         * ever compares its fingerprint, and re-deriving a whole X-tra ciphertext for it would be a wasted pass.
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

// Whether [staged] holds the ciphertext this record pins (#1719). Once the finish answered nothing reads it again, so it is not hashed.
// A resume at PUT_DONE is hashed where the lost session PUTs the shard again (#1776): [hash] false asks the size alone.
internal fun UploadTombstone.vouchesFor(
    staged: Path,
    hash: Boolean = true,
): Boolean {
    val finished = stage == UploadTombstone.Stage.FINISH_DONE && (bridgeFileId != null || multipart?.bucketEntryId != null)
    val sizeMatches = hashHex != null && Files.exists(staged) && Files.size(staged) == encryptedSize
    return sizeMatches && (finished || !hash || UploadTombstoneStore.contentFingerprint(staged) == hashHex)
}

/** A resume at PUT_DONE found other bytes than the record's where the lost session PUTs the shard again. The record is gone. */
internal class StagedCiphertextUnusable : RuntimeException("the staged ciphertext is not the record's where it is read again")

// [staged] once more from a cold start when the staged bytes of a resumed record fail their check where they are read again (#1776):
// the record is discarded before [StagedCiphertextUnusable] is thrown, so the second run encrypts under fresh index bytes.
@Suppress("SwallowedException") // the exception says only what the line above does; the second run is the answer
internal suspend fun <T> restartingColdOnce(staged: suspend () -> T): T =
    try {
        staged()
    } catch (e: StagedCiphertextUnusable) {
        staged()
    }

/**
 * What a read of a tombstone sidecar found. "Unreadable" — the file is there
 * but could not be read right now — stays apart from "malformed" — the bytes
 * are there but not a tombstone of any shape: only the malformed one is
 * garbage a cleanup pass may delete, while the unreadable one may belong to
 * an upload that is rewriting it this instant.
 */
internal sealed interface TombstoneRead {
    /** No sidecar on disk. */
    data object Absent : TombstoneRead

    /** The sidecar is on disk but reading it threw (an IO error, on Windows a sharing violation). */
    data class Unreadable(val cause: Exception) : TombstoneRead

    /** The sidecar's bytes do not parse as a tombstone. */
    data object Malformed : TombstoneRead

    /** The sidecar parses, but its schema discriminator is not the current shape. */
    data object ForeignSchema : TombstoneRead

    /** A current-shape tombstone. */
    data class Parsed(val tombstone: UploadTombstone) : TombstoneRead
}

/**
 * Crash-recoverable record for an in-flight Internxt upload. Persisted as
 * a JSON sidecar by [UploadTombstoneStore]. Every field except
 * [tombstoneWrittenAtMillis] is set once on first write; the
 * write-timestamp refreshes on each [UploadTombstoneStore.write] so the
 * URL-TTL freshness check can fence off a presigned PUT URL handed out
 * more than [InternxtConfig.URL_TTL_MS] ago.
 *
 * Fields are wire-named with snake_case to match the rest of unidrive's
 * sidecar JSON conventions and to keep a future hex-editor / `jq`
 * inspection readable. Secrets policy: stores `index_bytes_hex` (32-byte
 * server-stored salt that derives the IV via the mnemonic but is itself
 * not a key); does NOT store the derived `fileKey`, the mnemonic, or
 * the IV. A leaked tombstone without the mnemonic is not sufficient to
 * decrypt the ciphertext.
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
     * Whole-file SHA-256 from cold start (#1046 item 13), or `no-resume` for a source without a resume key, whose
     * record is never compared. A missing or mismatched fingerprint forces a fresh upload with new index bytes.
     */
    val contentFingerprintHex: String? = null,
    val stage: Stage,
    val startedAtMillis: Long,
    val tombstoneWrittenAtMillis: Long,
    /**
     * archive#578: multipart session state, present only when this upload went out in parts.
     * The staged `.enc` is the source of truth for the ciphertext, so a resume re-PUTs
     * only the parts missing from [MultipartResume.parts] — within the presigned-URL
     * TTL. Past it the session's URLs are dead and the part records are dropped (the
     * `.enc`, hash and index stay pinned), so the next attempt re-PUTs every part from
     * disk rather than re-encrypting anything.
     */
    val multipart: MultipartResume? = null,
    /**
     * archive#1203: the Bridge's file id once `finishUpload` answered, written with [Stage.FINISH_DONE]. A retry or a resume at that stage
     * goes on to the Drive's createFile with it instead of finishing the exhausted session again (which answers 409 and, with no
     * listed entry yet, ends as a refusal). Null in a sidecar from before, which keeps the old finish-again path.
     */
    val bridgeFileId: String? = null,
    /**
     * #747 finding 4: the file ([existingRemoteId]) the keep_overwritten rename of this upload already archived. The create
     * that follows can fail; the retry then neither renames the archive again nor reads the write token (the rename changed
     * the file's modification time, so the token no longer matches) but goes on to the create.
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
        // v2 (archive#311): adds content_fingerprint_hex. Schema-1 tombstones have no
        // content binding, so they are routed to discard (read() returns null
        // → gc sweeps them) rather than trusted for a resume.
        const val CURRENT_SCHEMA: Int = 2
    }
}

/** One completed part of a archive#578 multipart session: its 0-based index and the server's ETag. */
@Serializable
internal data class MultipartPartRecord(
    val index: Int,
    val etag: String,
)

/**
 * archive#578: what a multipart upload persists between attempts — the part plan (chunk size,
 * part count) and the session identity (upload id, session uuid, presigned part URLs),
 * plus the parts that already landed. [bucketEntryId] is pinned the moment the finish
 * call answers, so a crash between finish-OK and the Drive registration resumes without
 * re-finishing (the single-part pipeline laments not having exactly this; multipart can
 * afford it because the part-list writes already rewrite the sidecar).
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
    // When the bridge minted this session's presigned URLs. Their expiry is absolute, so the
    // age of a session runs from here, never from the last sidecar write (every landed part
    // rewrites the sidecar and would keep calling a dead session fresh). 0 in a sidecar from
    // before this field existed reads as long-expired: the session is dropped and re-put.
    val issuedAtMillis: Long = 0,
)
