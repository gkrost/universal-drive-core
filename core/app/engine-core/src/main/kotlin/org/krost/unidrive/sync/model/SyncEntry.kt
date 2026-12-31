package org.krost.unidrive.sync.model

import org.krost.unidrive.StoredObject
import java.time.Instant

data class SyncEntry(
    val path: String,
    // The canonical REMOTE path of a row whose local [path] is an XDG locale alias (/Bilder/x.jpg for /Pictures/x.jpg),
    // or whose item the drive holds under another name. Null = it equals [path], so the effective remote path is
    // `remotePath ?: path`. [path] stays the real local name, which LocalScanner keys by; remote deltas are matched by
    // the effective remote path.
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
    // Parent's provider UUID. The gather does not write it. Null = drive root, unknown, or a pending upload.
    val parentUuid: String? = null,
    val status: EntryStatus = EntryStatus.EXISTS,
    // True after a download of this row's remote_id returned a stable 404. The Reconciler's recovery loops skip the row;
    // a delta that re-reports a changed item clears the flag (updateRemoteEntries).
    val downloadQuarantined: Boolean = false,
    // When the last failed download (quarantine) or upload was recorded. A set value delays or blocks some retries.
    val lastErrorAt: Instant? = null,
    // SHA-256 (lowercase hex) of the local bytes as the engine last wrote or sent them, only for providers without a
    // remote content hash, where it tells a touched file (mtime bumped by an indexer, antivirus...) from a real edit.
    // Null = unknown: mtime and size decide.
    val localHash: String? = null,
    // Which file the local baseline (localMtime, localSize, localHash) describes; written by the mount only.
    // true  = the hydration cache copy.
    // false = not the cache copy: the cache sweep found a copy that is not the baseline (MountEngine.evictCacheCopy), or
    //         a legacy hybrid row whose baseline was the sync-root file.
    // null  = unknown (every mirror row): the sweep treats the cache copy as the baseline only while its mtime and size
    //         match the row (MountEngine.cacheDisposition).
    // Only meaningful while [isHydrated]; stored as null otherwise. The mirror's Reconciler does not read it: there a
    // missing sync-root file is a local delete whatever this holds.
    val cacheBacked: Boolean? = null,
    // Set while the mount's cache copy of this cloud file holds an edit the cloud has not seen: the version token the
    // edit started from ([writeToken] then, "" without one). The row's token moves with polls, so only this says which
    // version the bytes derive from. The start-up replay sends the edit with it, and while set, reads, dehydrate and
    // reap treat the cache copy as the copy of record. Cleared by the upload that lands or a download that replaces the
    // copy. Null = none known; the mtime/size baseline test still catches an edit of a hydrated row.
    val editBase: String? = null,
    // The provider's write token of the recorded version ([org.krost.unidrive.CloudItem.version]; OneDrive: the Graph
    // eTag), apart from [remoteHash], the content hash. Written by a delivery and a landed upload. Null = the provider
    // has none (then remoteHash is the token: Internxt) or none is known yet.
    val remoteVersion: String? = null,
    // The provider's name for the bytes of the recorded version ([org.krost.unidrive.CloudItem.contentId]; Internxt: the
    // stored object and size), where [remoteHash] is no content hash. Written with [remoteHash]. Null = none named or
    // not yet known.
    val remoteContentId: String? = null,
    // The stored object of the recorded version ([org.krost.unidrive.CloudItem.storedObject]), so a download after a
    // daemon restart seeds the provider's hint instead of repeating the metadata call. Written wherever the row takes an
    // item's version. Read it through [downloadHint].
    val storedObject: StoredObject? = null,
    // Who last changed the row, `remote` (a delivery) or `local` (an upload the engine sent), and when the engine saw it
    // ([changedAtMs], epoch ms). Only the writer that IS the change sets it; the others carry it through copy(). Null =
    // unknown, and `hydration.list` then sends neither field.
    val changedBy: String? = null,
    val changedAtMs: Long? = null,
    // The SHA-256 of the plaintext this machine uploaded, with the key of the remote version that upload produced. Unlike
    // [localHash] a download does not overwrite it and it stays while the row is not hydrated: only an upload that sent
    // bytes writes it ([org.krost.unidrive.engine.Transfers.withSentHash]), and a download of that version whose
    // plaintext differs is refused.
    val uploadDigest: UploadDigest? = null,
) {
    /** The key of the remote version this row records ([UploadDigest.keyOf]). A computed property, like [writeToken]. */
    val remoteVersionKey: String
        get() = UploadDigest.keyOf(remoteId, remoteHash, remoteVersion, remoteSize, remoteModified)

    /**
     * This row with the upload digest [before] carried, while it names the version this row records: a download of the
     * version this machine uploaded is still that upload's, and a download of another version has no upload digest.
     */
    fun keepingUploadDigestOf(before: SyncEntry?): SyncEntry =
        copy(uploadDigest = before?.uploadDigest?.takeIf { it.versionKey == remoteVersionKey })

    /**
     * [storedObject] for seeding a download ([org.krost.unidrive.CloudProvider.seedStoredObject]), only while the row is
     * alive: a tombstone keeps its columns but seeds nothing.
     */
    val downloadHint: StoredObject?
        get() = storedObject?.takeIf { status == EntryStatus.EXISTS && !isFolder }

    /** The row as the engine's own change, seen now: [changedBy] `local`. */
    fun stampedLocal(): SyncEntry = copy(changedBy = "local", changedAtMs = Instant.now().toEpochMilli())

    /** The row as a change the cloud reported, seen now: [changedBy] `remote`. */
    fun stampedRemote(): SyncEntry = copy(changedBy = "remote", changedAtMs = Instant.now().toEpochMilli())

    /**
     * This row as a download wrote it: stamped `remote` when it records another version (item, size, hash or token) than
     * [before], else unchanged. A hash or token the row did not know before is learned, not changed.
     */
    fun stampedRemoteIfVersionMovedFrom(before: SyncEntry): SyncEntry = if (recordsOtherVersionThan(before)) stampedRemote() else this

    private fun recordsOtherVersionThan(before: SyncEntry): Boolean {
        if (remoteId != before.remoteId || remoteSize != before.remoteSize) return true
        return differs(remoteHash, before.remoteHash) || differs(remoteVersion, before.remoteVersion)
    }

    /** [stampedLocal] when [changed], the row as it is otherwise: a writer that sent nothing changed nothing. */
    fun stampedLocalIf(changed: Boolean): SyncEntry = if (changed) stampedLocal() else this

    private fun differs(
        now: String?,
        was: String?,
    ): Boolean = now != null && was != null && now != was

    /**
     * The token a write of this row's file is based on, the one rule for the whole engine: the provider's own
     * [remoteVersion] when the row has one, else [remoteHash]. `hydration.list` hands it out as `etag`, the edit
     * mark ([editBase]) records it, and the base-token guard compares with it. A computed property, like
     * [isPendingUpload].
     */
    val writeToken: String?
        get() = remoteVersion ?: remoteHash

    /** The `ifMatchETag` of a cloud move of this row's file: its [remoteVersion], never its [remoteHash]; a folder has none. */
    val moveToken: String?
        get() = remoteVersion.takeUnless { isFolder }

    /**
     * True when a write based on [base] starts from the version this row records: [base] is the row's [writeToken],
     * or (for a row that has a [remoteVersion]) its [remoteHash], the token handed out before the row had a version.
     * The content hash only matches while the content is the same; it says nothing about a metadata change.
     */
    fun isBasedOn(base: String): Boolean = base == writeToken || (remoteVersion != null && base == remoteHash)

    /**
     * The token a conditional write based on [base] may hand to the provider as `ifMatchETag`, or null for an
     * unconditional write (the provider then checks what it can itself). The row's [remoteVersion] passes; a
     * [remoteHash] passes only for a provider without versions of its own ([providerReportsVersions] false), whose
     * remoteHash is its token. Null when [base] is null.
     */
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

    // The pending-upload predicate, in ONE place: a file whose only copy is the local bytes and which never reached the
    // cloud. Testing one half is wrong (a sparse partial-download row has no remote id and no bytes to upload). A mirror
    // profile's pending rows have their bytes in the sync root, a mount's in the hydration cache; a converted legacy
    // profile can hold scanner rows whose bytes were quarantined, which the replay skips (HydrationImpl.replayable).
    // Computed, so it takes no part in equals/copy.
    val isPendingUpload: Boolean
        get() = remoteId == null && isHydrated
}

/**
 * A remote change an incremental delta delivers once, still not applied on disk.
 * Stored on the row, not on [SyncEntry], so it takes no part in equality.
 */
object PendingLocal {
    const val DELETE = "delete"
    const val MKDIR = "mkdir"
    const val MOVE_PREFIX = "move\t"

    /** A mark that failed this many times is no longer retried: a poison action must not fail every cycle for ever. */
    const val MAX_ATTEMPTS = 8

    private const val ATTEMPT_SEPARATOR = "\t#"
    private val ATTEMPTS = Regex("\t#(\\d+)$")

    fun move(fromPath: String): String = MOVE_PREFIX + fromPath

    fun planned(fromPath: String): String = untried(move(fromPath))

    fun untried(mark: String): String = mark + ATTEMPT_SEPARATOR + 0

    fun isPlanned(mark: String): Boolean = moveFrom(mark) != null && attempts(mark) == 0

    /** The mark without its failure count; a mark written by the first failure carries none. */
    fun base(mark: String): String = ATTEMPTS.replace(mark, "")

    /** How many times the action failed: 1 for a mark without a count, 0 for a change no pass has tried yet ([untried]). */
    fun attempts(mark: String): Int = ATTEMPTS.find(mark)?.groupValues?.get(1)?.toIntOrNull() ?: 1

    /** [mark] as written by its [attempt]-th failure. */
    fun withAttempts(
        mark: String,
        attempt: Int,
    ): String = if (attempt <= 1) base(mark) else base(mark) + ATTEMPT_SEPARATOR + attempt

    fun moveFrom(mark: String): String? =
        base(mark).let { b -> b.removePrefix(MOVE_PREFIX).takeIf { b.startsWith(MOVE_PREFIX) && it.isNotEmpty() } }
}

/**
 * Lifecycle state of a [SyncEntry]. EXISTS rows are the only ones the sync
 * loop reads (via the alive-only view); TRASHED and DELETED are tombstones
 * preserved for recovery and for the un-trash-on-scan branch.
 */
enum class EntryStatus { EXISTS, TRASHED, DELETED }
