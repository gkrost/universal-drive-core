package org.krost.unidrive.sync.model

import org.krost.unidrive.StoredObject
import java.time.Instant

data class SyncEntry(
    val path: String,
    // Canonical remote path when local [path] differs (e.g. locale alias); null means it equals [path].
    val remotePath: String? = null,
    val remoteId: String?,
    val remoteHash: String?,
    val remoteSize: Long,
    val remoteModified: Instant?,
    val localMtime: Long?,
    val localSize: Long?,
    val isFolder: Boolean,
    val isPinned: Boolean,
    val isHydrated: Boolean,
    val lastSynced: Instant,
    // Parent's provider UUID; not written by gather.
    val parentUuid: String? = null,
    val status: EntryStatus = EntryStatus.EXISTS,
    // Set after a stable 404 download failure; cleared when a delta re-reports a changed item.
    val downloadQuarantined: Boolean = false,
    val lastErrorAt: Instant? = null,
    // SHA-256 hex of local bytes for providers without a remote content hash (distinguishes touches from edits).
    val localHash: String? = null,
    // Mount only: true = baseline describes cache copy, false = not cache copy, null = unknown (mirror rows).
    val cacheBacked: Boolean? = null,
    // Mount only: writeToken when an unsynced cache edit started ("" if none); guards reads, dehydrate, and reap.
    val editBase: String? = null,
    // Provider's write token (e.g. eTag), distinct from content hash [remoteHash].
    val remoteVersion: String? = null,
    // Provider's content identity where [remoteHash] is not a content hash.
    val remoteContentId: String? = null,
    // Cached provider object reference for skipping metadata lookups after restart; read via [downloadHint].
    val storedObject: StoredObject? = null,
    // `remote` or `local`, paired with [changedAtMs] (epoch ms); null if unknown.
    val changedBy: String? = null,
    val changedAtMs: Long? = null,
    // Plaintext SHA-256 uploaded by this machine, paired with the resulting remote version key.
    val uploadDigest: UploadDigest? = null,
) {
    val remoteVersionKey: String
        get() = UploadDigest.keyOf(remoteId, remoteHash, remoteVersion, remoteSize, remoteModified)

    /** Retains [before]'s upload digest only while it names the same remote version as this row. */
    fun keepingUploadDigestOf(before: SyncEntry?): SyncEntry =
        copy(uploadDigest = before?.uploadDigest?.takeIf { it.versionKey == remoteVersionKey })

    /** [storedObject] for seeding downloads; null for tombstones and folders. */
    val downloadHint: StoredObject?
        get() = storedObject?.takeIf { status == EntryStatus.EXISTS && !isFolder }

    fun stampedLocal(): SyncEntry = copy(changedBy = "local", changedAtMs = Instant.now().toEpochMilli())

    fun stampedRemote(): SyncEntry = copy(changedBy = "remote", changedAtMs = Instant.now().toEpochMilli())

    /** Stamps `remote` when item id, size, hash, or version differs from [before] (learning a null field does not count). */
    fun stampedRemoteIfVersionMovedFrom(before: SyncEntry): SyncEntry = if (recordsOtherVersionThan(before)) stampedRemote() else this

    private fun recordsOtherVersionThan(before: SyncEntry): Boolean {
        if (remoteId != before.remoteId || remoteSize != before.remoteSize) return true
        return differs(remoteHash, before.remoteHash) || differs(remoteVersion, before.remoteVersion)
    }

    fun stampedLocalIf(changed: Boolean): SyncEntry = if (changed) stampedLocal() else this

    private fun differs(
        now: String?,
        was: String?,
    ): Boolean = now != null && was != null && now != was

    /** Token a write is based on: [remoteVersion] when present, else [remoteHash]. */
    val writeToken: String?
        get() = remoteVersion ?: remoteHash

    /** `ifMatchETag` for cloud moves: [remoteVersion] only, never [remoteHash]; null for folders. */
    val moveToken: String?
        get() = remoteVersion.takeUnless { isFolder }

    /** True when [base] matches [writeToken], or [remoteHash] when [remoteVersion] is set. */
    fun isBasedOn(base: String): Boolean = base == writeToken || (remoteVersion != null && base == remoteHash)

    /** Token to pass as `ifMatchETag`, or null for an unconditional write. */
    fun ifMatchFor(
        base: String?,
        providerReportsVersions: Boolean,
    ): String? =
        when {
            base == null -> null
            remoteVersion != null && base == remoteVersion -> base
            providerReportsVersions -> null
            else -> base
        }

    // Computed so it does not participate in equals/copy; testing only one half is wrong.
    val isPendingUpload: Boolean
        get() = remoteId == null && isHydrated
}

/** Pending remote change from an incremental delta, stored separately from [SyncEntry]. */
object PendingLocal {
    const val DELETE = "delete"
    const val MKDIR = "mkdir"
    const val MOVE_PREFIX = "move\t"

    const val MAX_ATTEMPTS = 8

    private const val ATTEMPT_SEPARATOR = "\t#"
    private val ATTEMPTS = Regex("\t#(\\d+)$")

    fun move(fromPath: String): String = MOVE_PREFIX + fromPath

    fun planned(fromPath: String): String = untried(move(fromPath))

    fun untried(mark: String): String = mark + ATTEMPT_SEPARATOR + 0

    fun isPlanned(mark: String): Boolean = moveFrom(mark) != null && attempts(mark) == 0

    fun base(mark: String): String = ATTEMPTS.replace(mark, "")

    /** 1 for a mark without a count, 0 for [untried]. */
    fun attempts(mark: String): Int = ATTEMPTS.find(mark)?.groupValues?.get(1)?.toIntOrNull() ?: 1

    fun withAttempts(
        mark: String,
        attempt: Int,
    ): String = if (attempt <= 1) base(mark) else base(mark) + ATTEMPT_SEPARATOR + attempt

    fun moveFrom(mark: String): String? =
        base(mark).let { b -> b.removePrefix(MOVE_PREFIX).takeIf { b.startsWith(MOVE_PREFIX) && it.isNotEmpty() } }
}

/** Lifecycle state of a [SyncEntry]; only EXISTS rows are alive. */
enum class EntryStatus { EXISTS, TRASHED, DELETED }
