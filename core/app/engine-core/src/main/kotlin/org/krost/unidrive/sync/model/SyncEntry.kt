package org.krost.unidrive.sync.model

import org.krost.unidrive.StoredObject
import java.time.Instant

data class SyncEntry(
    val path: String,
    // archive#115: canonical REMOTE path for a row whose local [path] is an XDG
    // locale alias (e.g. path=/Bilder/x.jpg, remotePath=/Pictures/x.jpg).
    // When null the remote path EQUALS [path] — the universal, non-aliased
    // case, so a null here is byte-identical to pre-archive#115 behaviour. The
    // effective remote path of any row is therefore `remotePath ?: path`.
    // [path] always stays the REAL local sync_root-relative path so
    // LocalScanner (which keys/scans by the on-disk name) keeps finding the
    // row; the reconciler's remote-delta match uses the effective remote
    // path so an uploaded-to-canonical row is found by its canonical delta
    // key without re-uploading or planning a spurious local move.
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
    // Parent's provider UUID. Internxt populates from folderUuid/parentUuid so
    // alive children of a folder are reachable via the (parent_uuid, status)
    // composite index. Null = drive root, OR provider doesn't track parent
    // identity (OneDrive in v1), OR row is a pending-upload placeholder whose
    // cloud parent isn't known yet.
    val parentUuid: String? = null,
    val status: EntryStatus = EntryStatus.EXISTS,
    // Permanent-failure quarantine flag. True when a download against this
    // row's remote_id returned a stable 404 ("object is gone, retry won't
    // recover it"). The recovery loops in Reconciler skip quarantined rows
    // so the engine doesn't burn cycles retrying the same dead identifier;
    // the next delta event that re-reports the same remote_id clears the
    // flag (handled in updateRemoteEntries).
    val downloadQuarantined: Boolean = false,
    // Timestamp of the last permanent failure that set [downloadQuarantined].
    // Recorded for operator audit; not currently used as input to any
    // policy decision.
    val lastErrorAt: Instant? = null,
    // archive#396: SHA-256 (lowercase hex) of the local file's bytes as the engine last wrote
    // (download) or sent (upload) them. Recorded only for providers with no remote content
    // hash (hashAlgorithm() == null), where it is the only way LocalScanner can tell a
    // touched-but-unchanged file (mtime bumped by a shell handler, indexer, antivirus...)
    // from a real edit. Null = unknown, which keeps the plain mtime+size behaviour.
    val localHash: String? = null,
    // archive#449: which file the local baseline (localMtime, localSize, localHash) describes. Written by the
    // mount (MountEngine); the mirror engine never sets it.
    // true  = the hydration cache copy: the bytes were written or downloaded into the cache.
    // false = not the cache copy: the mount's cache sweep found a cache copy that is not the baseline
    //         (MountEngine.evictCacheCopy), or a legacy hybrid row whose baseline was the sync-root file.
    // null  = unknown: rows written before the column, and every row the mirror engine writes. The
    //         mount's cache sweep treats the cache copy as the baseline only while its mtime and size
    //         match the row (MountEngine.cacheDisposition).
    // Only meaningful while [isHydrated]; the database stores null for a row without local bytes.
    // The mirror's Reconciler does not read it (archive#680): in a mirror profile a missing sync-root file is
    // a local delete whatever this column holds.
    val cacheBacked: Boolean? = null,
    // archive#1070/#1069: set while the mount's cache copy of this cloud-backed file holds an edit the cloud has not seen:
    // the cloud version token the edit started from (the row's [writeToken] then; "" when it had none). The row's
    // own token moves with every poll, so only this says which version the bytes derive from. Written when the
    // copy is first made dirty (open_write_begin, open_write); the start-up replay sends the edit with this token,
    // and a read, dehydrate or reap treats the cache copy as the copy of record while it is set. Cleared by the
    // upload that lands and by a download that replaces the copy. Null = no unsynced edit is known (every row the
    // mirror engine writes); the mount's older mtime/size baseline test still catches an edit of a hydrated row.
    val editBase: String? = null,
    // The provider's write token of the version the row records ([org.krost.unidrive.CloudItem.version]; OneDrive:
    // the Graph eTag), kept apart from [remoteHash], which stays the content hash for change detection. Written by
    // a delivery and by an upload that lands. Null = the provider has none (its remoteHash is the token: Internxt),
    // or none is known yet (every row from before the column, until its item is delivered or uploaded again).
    val remoteVersion: String? = null,
    // gkrost/unidrive-cli#164: the provider's name for the bytes of the version the row records
    // ([org.krost.unidrive.CloudItem.contentId]; Internxt: the stored object and the size), for a provider whose [remoteHash] is no
    // content hash. Written with [remoteHash] wherever the row takes an item's version. Null = the provider names none, or none is
    // known yet (every row from before the column, until its item is delivered, read or uploaded again).
    val remoteContentId: String? = null,
    // gkrost/unidrive-cli#414: the stored object of the version the row records ([org.krost.unidrive.CloudItem.storedObject];
    // Internxt: the bridge fileId, bucket, encryptVersion and the two timestamps), so a download of the row seeds the
    // provider's in-memory hint from it after a daemon restart instead of paying the metadata call again. Written wherever
    // the row takes an item's version. Null = none known (every row from before the columns, until its item is delivered
    // or uploaded again). Read through [downloadHint], which an alive row only answers.
    val storedObject: StoredObject? = null,
    // gkrost/unidrive-cli#849: who last changed the row — `remote` (a delivery: a delta item or an enumeration) or
    // `local` (an upload the engine itself sent) — and with [changedAtMs] (epoch ms) when the engine saw that change.
    // Written only by the writer that IS the change; every other writer carries both along through its copy(), so a
    // row's stamp is the last real change's, not the last housekeeping write's. Null = unknown, which is every row
    // from before the columns and every row whose change predates them: `hydration.list` sends neither field then,
    // never a wrong one.
    val changedBy: String? = null,
    val changedAtMs: Long? = null,
    // gkrost/unidrive-cli#1018 item 16: the SHA-256 of the plaintext this machine sent in an upload, with the key of the remote
    // version that upload produced. Kept apart from [localHash], which a download overwrites and a row without local bytes
    // drops: this one only an upload that sent bytes writes ([org.krost.unidrive.engine.Transfers.withSentHash]), it stays
    // while the row is not hydrated, and a download of that version is refused when its plaintext differs. Null = no upload of
    // this machine is known for the row (every row from before the column).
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
     * The stored object a download of this row may be seeded with ([org.krost.unidrive.CloudProvider.seedStoredObject]):
     * [storedObject], but only while the row is alive. A trashed or deleted row leaves a fence — its columns stay, but
     * nothing seeds a download from them, and the download's metadata call decides as before. A computed property, like
     * [isPendingUpload].
     */
    val downloadHint: StoredObject?
        get() = storedObject?.takeIf { status == EntryStatus.EXISTS && !isFolder }

    /** The row as the engine's own change, seen now (gkrost/unidrive-cli#849): [changedBy] `local`. */
    fun stampedLocal(): SyncEntry = copy(changedBy = "local", changedAtMs = Instant.now().toEpochMilli())

    /** The row as a change the cloud told the engine of, seen now (gkrost/unidrive-cli#849): [changedBy] `remote`. */
    fun stampedRemote(): SyncEntry = copy(changedBy = "remote", changedAtMs = Instant.now().toEpochMilli())

    /**
     * This row as a download wrote it: stamped `remote` (gkrost/unidrive-cli#849) when it records another version than
     * [before] did — another item, size, hash or token, the cloud having moved on since the row was listed — and as it
     * is otherwise: a download of the version the row already recorded changes nothing, and a hash or token the row
     * did not know yet (null before) is learned, not changed.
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

    // UD-901 / archive#136: the pending-upload predicate, assembled in ONE place. A pending
    // upload is a file whose only copy is the local bytes and which has never
    // reached the cloud. Consumers used to re-assemble the predicate from halves
    // (`remoteId == null` here, `isHydrated` there), and rows in the gap — a sparse
    // partial-download row (remoteId == null, isHydrated == false) has no real bytes
    // to upload — were counted or re-uploaded by whichever half the consumer checked.
    // Where the local bytes are follows from the profile's mode (archive#560): a mirror
    // profile's pending rows are LocalScanner's (bytes in the sync root, uploaded by
    // the next sync), a mount profile's are the mount's (bytes in the hydration cache,
    // replayed by the daemon). A legacy profile converted to a mount can still hold
    // scanner rows whose bytes were quarantined; the replay skips a row without a cache
    // copy (HydrationImpl.replayable).
    // Deliberately a computed property: derived from two stored columns, so it takes
    // no part in equals/copy.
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
