package org.krost.unidrive.tracking

/**
 * Pure per-path reconciliation; the engine owns IO and persistence.
 *
 * A `Pending*` row means the previous run started but did not finish a path. The action is re-derived from the
 * current observations and the snapshot, never from the pending intent: a crashed first sync leaves
 * pending-download rows, and the next pass sees local-absent + remote-present and downloads again instead of
 * propagating a remote delete. A "both gone" path returns NoOp; the engine removes the row.
 */
class TrackingReconciler(
    val autoMatch: AutoMatchMode = AutoMatchMode.OFF,
    /** Applies at untracked content-mismatch and tracked both-changed; delete-meets-edit is a collision under every policy. */
    val conflictPolicy: TsConflictPolicy = TsConflictPolicy.REPORT,
    // Compares the local file with the remote's hash in the provider's own format (the engine passes
    // HashVerifier.matches): a provider hash (QuickXor, Dropbox content_hash, S3 MD5) never equals the local
    // SHA-256, so a raw string comparison flagged every identical file as a collision. Null: string equality.
    private val remoteHashMatches: ((path: String, remoteHash: String) -> Boolean)? = null,
) {
    /** The action for [path] given the live observations and the tracking record (null = untracked). */
    fun reconcile(
        path: String,
        local: LocalObservation,
        remote: RemoteObservation,
        track: TrackingRecord?,
    ): ReconcileAction {
        // INVARIANT: untracked files never produce a delete on either side.
        if (track == null) {
            // Both sides exist: adopt iff content matches, else a loud collision (no silent auto-rename).
            if (local.exists && remote.exists) {
                if (contentMatches(path, local, remote)) {
                    // Adoption is state-only: the engine consults the same tuple (see shouldAdopt).
                    return ReconcileAction.NoOp(path)
                }
                return when (conflictPolicy) {
                    TsConflictPolicy.REPORT -> ReconcileAction.ReportCollision(path, collisionReason(local, remote))
                    TsConflictPolicy.KEEP_BOTH -> ReconcileAction.ResolveKeepBoth(path, collisionReason(local, remote))
                }
            }

            // Pure-local untracked: first upload. Untracked paths still never produce a delete.
            if (local.exists && !remote.exists) return ReconcileAction.UploadLocal(path)

            // Pure-remote untracked: how a first sync from a populated remote downloads.
            if (!local.exists && remote.exists) return ReconcileAction.DownloadRemote(path)

            return ReconcileAction.NoOp(path)
        }

        // Pending* rows (crash recovery) re-derive from live observations, so the case analysis below is
        // correct whatever the lingering intent; this is what makes the engine crash-safe (.safe/* regression test).
        //
        // "Gone" must mean "we used to have it AND now we don't". A Pending* row may carry null for the side it
        // never finished establishing, and reading that as Gone is the bug class the legacy engine hit with
        // .safe/: localGone gates on a non-null local hash, remoteGone on remoteSideEstablished.
        //
        // With no etag or hash on either side (Internxt) the change token cannot tell "unchanged" from "changed
        // to the same null", so size decides; a same-size content edit stays undetectable.
        val remoteEtagDiffers = remote.etag != track.remoteEtag
        val remoteEtagComparable = remote.etag != null || track.remoteEtag != null
        val remoteChanged = remote.exists &&
            (remoteEtagDiffers || (!remoteEtagComparable && remote.size != track.remoteSize))

        // Symmetric for the local hash, which is null on some configurations.
        val localHashDiffers = local.hash != track.localHash
        val localHashComparable = local.hash != null || track.localHash != null
        val localChanged = local.exists &&
            (localHashDiffers || (!localHashComparable && local.size != track.localSize))
        val localGone = !local.exists && track.localHash != null
        val remoteGone = !remote.exists && remoteSideEstablished(track)

        // These recoveries show up under neither changed signal (the sides match their nullable snapshots).
        if (track.state == TrackState.PendingDownload && !local.exists && remote.exists) {
            return ReconcileAction.DownloadRemote(path)
        }
        if (track.state == TrackState.PendingUpload && local.exists && !remote.exists) {
            return ReconcileAction.UploadLocal(path)
        }

        return when {
            !localChanged && !remoteChanged && !localGone && !remoteGone ->
                ReconcileAction.NoOp(path)

            localGone && remoteGone ->
                ReconcileAction.NoOp(path)

            // A local delete over a remote edit would trash a version this side never saw: no silent winner.
            localGone && remoteChanged ->
                ReconcileAction.ReportCollision(
                    path,
                    "tracked path deleted locally but changed remotely since last sync",
                )

            localGone ->
                ReconcileAction.PropagateLocalDelete(path)

            remoteGone ->
                ReconcileAction.PropagateRemoteDelete(path)

            // Both diverged: no silent winner; delete-meets-edit above is deliberately outside the policy.
            localChanged && remoteChanged ->
                when (conflictPolicy) {
                    TsConflictPolicy.REPORT ->
                        ReconcileAction.ReportCollision(
                            path,
                            "tracked path diverged on both sides since last sync",
                        )
                    TsConflictPolicy.KEEP_BOTH ->
                        ReconcileAction.ResolveKeepBoth(
                            path,
                            "tracked path diverged on both sides since last sync",
                        )
                }

            localChanged -> ReconcileAction.UploadLocal(path)
            remoteChanged -> ReconcileAction.DownloadRemote(path)

            // Unreachable.
            else -> ReconcileAction.NoOp(path)
        }
    }

    // A provider with no hash or etag (Internxt, LocalFs, xtra) leaves remoteEtag null on every synced row, so
    // the id proves the remote side existed. A row with neither (a PendingUpload that did not finish) is not
    // remote-gone; it re-derives its upload.
    private fun remoteSideEstablished(track: TrackingRecord): Boolean = track.remoteEtag != null || track.remoteFileId != null

    /** Untracked, both sides exist, content matches: the engine adopts the path at first scan. */
    fun shouldAdopt(
        path: String,
        local: LocalObservation,
        remote: RemoteObservation,
        track: TrackingRecord?,
    ): Boolean = track == null && local.exists && remote.exists && contentMatches(path, local, remote)

    // The reason must not claim a difference the engine never observed: without hashes it names the size
    // comparison and the missing hash; differing sizes are an observed difference and are named with numbers.
    private fun collisionReason(
        local: LocalObservation,
        remote: RemoteObservation,
    ): String {
        if (local.hash != null && remote.hash != null) {
            return "untracked path exists on both sides with different content (hash mismatch)"
        }
        val sizeNote =
            when {
                local.size != null && remote.size != null && local.size == remote.size ->
                    "same size, no content hash to compare, so sameness cannot be proven"
                local.size != null && remote.size != null ->
                    "sizes differ (${local.size} and ${remote.size}), so the content differs"
                else -> "no content hash to compare, so sameness cannot be proven"
            }
        return "untracked path exists on both sides; ${sizeNote}"
    }

    private fun contentMatches(
        path: String,
        local: LocalObservation,
        remote: RemoteObservation,
    ): Boolean {
        // Identity is proven only when BOTH sides supply a comparable hash. Adopting on size equality would hide
        // divergence behind a coincidence; false → loud, recoverable ReportCollision.
        val lh = local.hash
        val rh = remote.hash
        if (lh != null && rh != null) return remoteHashMatches?.invoke(path, rh) ?: (lh == rh)

        // Both hashes null: only the operator's autoMatch opt-in can adopt.
        return when (autoMatch) {
            AutoMatchMode.OFF -> false
            AutoMatchMode.SIZE -> local.size != null && local.size == remote.size
            // NAME adopts regardless of size: the operator opted in to name-only matching.
            AutoMatchMode.NAME -> true
        }
    }
}
