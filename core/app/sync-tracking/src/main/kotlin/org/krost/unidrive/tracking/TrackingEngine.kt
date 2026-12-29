package org.krost.unidrive.tracking

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaCursorExpiredException
import org.krost.unidrive.ProviderException
import org.krost.unidrive.foldersBeforeUpload
import org.krost.unidrive.io.LinkedEntries
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.engineKey
import org.krost.unidrive.io.fileSha256Hex
import org.krost.unidrive.nameAndStatus
import org.krost.unidrive.sync.ConflictLog
import org.krost.unidrive.sync.HashVerifier
import org.krost.unidrive.sync.Reconciler
import org.krost.unidrive.sync.TrashManager
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.time.Instant
import java.util.UUID

/**
 * Orchestrator for the tracking-set engine; one single-threaded pass is [syncOnce].
 *
 * The pass walks the local tree and enumerates the remote, then reconciles the union of both and the tracked
 * paths (so "remote vanished AND local already deleted" stays observable). [BatchGuard] inspects the
 * whole plan: if it trips, all deletes are dropped. Each applied action persists a `Pending*` row before the
 * IO, so a kill mid-action leaves a row the next pass reads without producing a delete.
 *
 * Adoption: on a first scan with a non-empty `sync_root`, only exact content matches are adopted; anything
 * else is a `ReportCollision` the user settles with `unidrive ts claim <path>`.
 */
// One parameter per engine dependency — each is optional with a safe default,
// and grouping them would invent a config object no second consumer shares.
@Suppress("LongParameterList")
class TrackingEngine(
    private val provider: CloudProvider,
    private val trackingSet: TrackingSet,
    private val syncRoot: Path,
    reconciler: TrackingReconciler? = null,
    private val batchGuard: BatchGuard = BatchGuard(),
    private val dryRun: Boolean = false,
    private val excludePatterns: List<String> = emptyList(),
    autoMatch: AutoMatchMode = AutoMatchMode.OFF,
    conflictPolicy: TsConflictPolicy = TsConflictPolicy.REPORT,
    /**
     * The conflict journal for both conflict-recording sites (race-preservation backups, keep-both audit trail);
     * the CLI places it where `unidrive conflicts` reads it. Null (e.g. a claim-only construction): a conflict
     * leaves the user's file in place but nothing is backed up or journalled.
     */
    private val conflictLog: ConflictLog? = null,
    /** Hashes a local file's bytes (a seam: tests count the reads). */
    private val localHasher: (Path) -> String = ::fileSha256Hex,
) {
    private val reconciler: TrackingReconciler =
        reconciler
            ?: TrackingReconciler(
                autoMatch,
                conflictPolicy,
                remoteHashMatches = { path, remoteHash ->
                    HashVerifier.matches(
                        syncRoot.resolve(stripLeadingSlash(path)),
                        remoteHash,
                        provider.hashAlgorithm(),
                    )
                },
            )
    private val log = LoggerFactory.getLogger(TrackingEngine::class.java)

    /** Single sync pass; the report carries the plan and the apply result. */
    fun syncOnce(): PassReport =
        runBlocking {
            val scan = scanLocal()
            val localObs = scan.observations
            val remoteEnum = enumerateRemote()
            val remoteObs = remoteEnum.observations
            val tracked = trackingSet.paths()
            val universe = (localObs.keys + remoteObs.keys + tracked).toSortedSet()

            val plan = mutableListOf<ReconcileAction>()
            val collisions = mutableListOf<ReconcileAction.ReportCollision>()
            val adopted = mutableListOf<String>()
            val cleanedUp = mutableListOf<String>()

            for (path in universe) {
                // Excluded junk is skipped whole, not just its local observation, so an already-tracked path
                // that becomes excluded stays inert instead of reading as locally gone.
                if (isExcluded(path)) continue
                // A subtree the scan did not see (behind a junction or link, or unreadable) says nothing about its
                // files: absence there is not a local deletion, and its rows stay as they are.
                if (scan.isUnobserved(path)) continue
                val l = localObs[path] ?: LocalObservation(exists = false, hash = null, size = null, mtime = null, inode = null)
                val known = trackingSet.lookup(path)
                val r = remoteObs[path] ?: absentRemoteObservation(remoteEnum.incremental, known)
                // The scan-time version of unchanged bytes becomes the row's: the guard of a replace this pass plans.
                val t = withScanVersion(known, r)

                // Adopt before reconcile, or the same pass would emit a spurious DownloadRemote.
                if (reconciler.shouldAdopt(path, l, r, t)) {
                    if (!dryRun) {
                        trackingSet.adopt(path, provider.id, l, r)
                    }
                    adopted += path
                    continue
                }

                val action = reconciler.reconcile(path, l, r, t)
                if (action is ReconcileAction.NoOp) {
                    // Tracked row seen on neither side. Needs a complete listing: an incomplete one's absence is
                    // "not seen", not "gone".
                    val bothGone = t != null && !l.exists && !r.exists
                    if (bothGone && remoteEnum.complete) {
                        if (!dryRun) trackingSet.remove(path)
                        cleanedUp += path
                    }
                    continue
                }
                if (action is ReconcileAction.ReportCollision) collisions += action
                plan += action
            }

            val verdict = batchGuard.inspect(plan, trackedTotal = tracked.size)
            val effectivePlan =
                when {
                    !remoteEnum.complete -> {
                        // An incomplete enumeration (provider error, a DeltaPage with complete=false, no Delta
                        // capability) makes unseen tracked paths look remote-absent: suppress every delete.
                        log.warn(
                            "Remote enumeration incomplete; suppressing delete actions for this pass " +
                                "(tracked rows that we didn't see are kept, not deleted).",
                        )
                        plan.filterNot {
                            it is ReconcileAction.PropagateLocalDelete ||
                                it is ReconcileAction.PropagateRemoteDelete
                        }
                    }
                    verdict is BatchGuard.Verdict.Deny -> {
                        log.warn("{}", verdict.describe())
                        plan.filterNot {
                            it is ReconcileAction.PropagateLocalDelete ||
                                it is ReconcileAction.PropagateRemoteDelete
                        }
                    }
                    else -> plan
                }

            val applied = if (dryRun) emptyList() else applyActions(effectivePlan)

            if (!dryRun) commitDeltaCursor(remoteEnum, applied, verdict)

            // Reap remote directories the deletes emptied (and retry deferred ones): only files are tracked, so a
            // locally deleted folder would leave an empty remote shell. Dry-run reaps and retries nothing.
            val reapedDirs =
                if (dryRun) {
                    emptyList()
                } else {
                    // PropagateLocalDelete deletes the remote counterpart, which can empty a remote directory.
                    val deletedFilePaths =
                        applied
                            .filter {
                                it.outcome == ApplyOutcome.SUCCESS &&
                                    it.action is ReconcileAction.PropagateLocalDelete
                            }
                            .map { it.action.path }
                    reapEmptyDirs(deletedFilePaths)
                }

            PassReport(
                plan = plan,
                effectivePlan = effectivePlan,
                applied = applied,
                adopted = adopted,
                collisions = collisions,
                guardVerdict = verdict,
                remoteEnumerationComplete = remoteEnum.complete,
                cleanedUp = cleanedUp,
                reapedDirs = reapedDirs,
            )
        }

    /**
     * Resolves a [ReconcileAction.ReportCollision] by declaring the local copy authoritative. The row is left
     * `PendingUpload` with the local snapshot fields null: recording hash(local) beside etag(remote) would read
     * as "both sides match", so the claimed copy would never upload and a later remote edit would download over
     * it. The next pass re-emits the upload; a remote change after the claim is a both-changed collision again.
     */
    fun claim(path: String) {
        runBlocking {
            val l = observeLocal(path)
            val r = observeRemote(path)
            trackingSet.upsert(
                TrackingRecord(
                    path = path,
                    providerId = provider.id,
                    remoteFileId = r.remoteFileId,
                    state = TrackState.PendingUpload,
                    localHash = null,
                    localSize = null,
                    remoteEtag = r.etag,
                    remoteSize = r.size,
                    lastSynced = Instant.now(),
                    remoteVersion = r.version,
                ),
            )
        }
    }

    fun unclaim(path: String) {
        trackingSet.remove(path)
    }

    // The cursor moves only after the plan ran, never on a dry run: saved earlier it would drop a remote edit
    // whose download failed and the tombstones of deletes the guard held back. Holding it replays them; the pass
    // stays idempotent because every action re-derives from observations.
    private fun commitDeltaCursor(
        remoteEnum: RemoteEnumResult,
        applied: List<AppliedAction>,
        verdict: BatchGuard.Verdict,
    ) {
        if (!remoteEnum.complete) return
        when {
            applied.any { it.outcome == ApplyOutcome.FAILED } ->
                log.warn("Holding the delta cursor: an action failed, so the next pass replays the delta.")
            applied.any { it.outcome == ApplyOutcome.SKIPPED && it.action !is ReconcileAction.NoOp } ->
                log.warn(
                    "Holding the delta cursor: an action was skipped with its remote observation unresolved " +
                        "(a collision, or a change that landed mid-apply), so the next pass replays the delta; " +
                        "advancing past an unresolved collision would let the next pass upload over the other " +
                        "editor's bytes.",
                )
            verdict is BatchGuard.Verdict.Deny ->
                log.warn("Holding the delta cursor: the batch guard held deletes back, so the next pass replays them.")
            else -> trackingSet.saveDeltaCursor(remoteEnum.endCursor)
        }
    }

    private suspend fun applyActions(plan: List<ReconcileAction>): List<AppliedAction> {
        val out = mutableListOf<AppliedAction>()
        for (action in plan) {
            val applied =
                try {
                    when (action) {
                        is ReconcileAction.NoOp -> AppliedAction(action, ApplyOutcome.SKIPPED, null)
                        is ReconcileAction.ReportCollision -> AppliedAction(action, ApplyOutcome.SKIPPED, action.reason)
                        is ReconcileAction.DownloadRemote -> applyDownload(action)
                        is ReconcileAction.UploadLocal -> applyUpload(action)
                        is ReconcileAction.PropagateLocalDelete -> applyPropagateLocalDelete(action)
                        is ReconcileAction.PropagateRemoteDelete -> applyPropagateRemoteDelete(action)
                        is ReconcileAction.ResolveKeepBoth -> applyKeepBoth(action)
                    }
                } catch (e: CancellationException) {
                    // A stop is not a failure of this action: no failure count, log line or failure-log entry.
                    throw e
                } catch (e: Exception) {
                    log.warn("Apply failed for {}: {}", LogPath.of(action.path), e.javaClass.simpleName)
                    log.debug("Apply failed for {}: {}", action.path, e.message)
                    AppliedAction(action, ApplyOutcome.FAILED, e.message)
                }
            out += applied
        }
        return out
    }

    private suspend fun applyDownload(action: ReconcileAction.DownloadRemote): AppliedAction {
        val path = action.path
        val dest = syncRoot.resolve(stripLeadingSlash(path))
        // Persist PendingDownload before the network call: if we die here, local-absent + remote-present +
        // PendingDownload still reconciles to DownloadRemote, not a delete.
        val existing = trackingSet.lookup(path)
        val pending =
            TrackingRecord(
                path = path,
                providerId = provider.id,
                remoteFileId = existing?.remoteFileId,
                state = TrackState.PendingDownload,
                localHash = existing?.localHash,
                localSize = existing?.localSize,
                remoteEtag = existing?.remoteEtag,
                remoteSize = existing?.remoteSize,
                lastSynced = Instant.now(),
                remoteVersion = existing?.remoteVersion,
            )
        trackingSet.upsert(pending)

        Files.createDirectories(dest.parent ?: syncRoot)
        val staged = dest.resolveSibling(".${dest.fileName}${org.krost.unidrive.FrozenNames.DOWNLOAD_STAGING_INFIX}${UUID.randomUUID()}")
        // Read the identity BEFORE the bytes: the row must record the etag of the version actually downloaded,
        // and verification below binds the staged bytes to this metadata.
        val meta = provider.getMetadata(path)
        try {
            val written = provider.download(path, staged)
            val current = observeLocal(path)
            if (!matchesTrackedLocalSnapshot(existing, current)) {
                preserveConflict(path, dest, "remote download would overwrite local changes")
                if (existing == null) trackingSet.remove(path) else trackingSet.upsert(existing)
                return AppliedAction(action, ApplyOutcome.SKIPPED, "local changed after scan; preserved conflict copy")
            }
            if (!HashVerifier.verify(staged, meta.hash, provider.hashAlgorithm())) {
                throw ProviderException(
                    "download of $path does not match the remote hash reported before the transfer (${meta.hash})",
                )
            }
            if (written != meta.size) {
                throw ProviderException("download of $path wrote $written bytes, the remote item has ${meta.size}")
            }
            Files.move(staged, dest, StandardCopyOption.REPLACE_EXISTING)
        } finally {
            Files.deleteIfExists(staged)
        }

        val l = observeLocal(path)
        // Adopt the metadata read before the transfer, never a fresh probe: a remote change after the download
        // must stay visible as a remote change on the next pass.
        trackingSet.adopt(path, provider.id, l, meta.observed(exists = true))
        return AppliedAction(action, ApplyOutcome.SUCCESS, null)
    }

    private suspend fun applyUpload(action: ReconcileAction.UploadLocal): AppliedAction {
        val path = action.path
        val src = syncRoot.resolve(stripLeadingSlash(path))
        val existing = trackingSet.lookup(path)
        val pending =
            TrackingRecord(
                path = path,
                providerId = provider.id,
                remoteFileId = existing?.remoteFileId,
                state = TrackState.PendingUpload,
                localHash = existing?.localHash,
                localSize = existing?.localSize,
                remoteEtag = existing?.remoteEtag,
                remoteSize = existing?.remoteSize,
                lastSynced = Instant.now(),
                remoteVersion = existing?.remoteVersion,
            )
        trackingSet.upsert(pending)

        // Create missing remote parents one at a time, shallowest first: a batch call may try /a/b before /a
        // commits. createFolder tolerates an existing folder, so this is idempotent.
        if (existing?.remoteFileId == null) {
            for (dir in provider.foldersBeforeUpload(ancestorDirsToRoot(path)).reversed()) { // shallowest-first
                try {
                    provider.createFolder(dir)
                } catch (e: Exception) {
                    log.debug("createFolder {} raised (likely already exists): {}", dir, e.message)
                }
            }
        }

        // Snapshot BEFORE the upload: an edit saved while the bytes are in flight must still read as a local change.
        val l = observeLocal(path)
        // A replace carries the scan-time token like a delete does, so a version saved in the cloud after the scan is
        // refused instead of overwritten (see TrackingRecord.writeGuard).
        val ifMatch = existing?.takeIf { it.remoteFileId != null }?.writeGuard(provider.reportsItemVersions)
        val uploaded =
            try {
                provider.upload(src, path, existingRemoteId = existing?.remoteFileId, ifMatchETag = ifMatch)
            } catch (e: ProviderException) {
                if (!e.isStaleTokenRefusal()) throw e
                if (existing != null) trackingSet.upsert(existing)
                return AppliedAction(action, ApplyOutcome.SKIPPED, "remote changed after scan; upload refused, left as a collision")
            }
        if (uploaded.keptBoth && existing != null) {
            // The provider refused the replace and kept both (OneDrive): the newer cloud version stays here, the
            // local bytes landed as uploaded.path. The row keeps its version with the sent bytes as its local side,
            // so the next pass downloads the newer version here and the copy beside it; the copy is never this row's.
            trackingSet.upsert(existing.copy(state = TrackState.TrackedSynced, localHash = l.hash, localSize = l.size, localMtime = l.mtime))
            return AppliedAction(action, ApplyOutcome.SUCCESS, "remote changed after scan; kept both, the local edit is ${uploaded.path}")
        }
        val r = observeRemote(path).copy(remoteFileId = uploaded.id, etag = uploaded.hash, hash = uploaded.hash, size = uploaded.size, version = uploaded.version)
        trackingSet.adopt(path, provider.id, l, r)
        return AppliedAction(action, ApplyOutcome.SUCCESS, null)
    }

    // Parent first, sync root excluded: `/a/b/c.txt` -> ["/a/b", "/a"]; a root-level file -> [].
    private fun ancestorDirsToRoot(filePath: String): List<String> {
        val out = mutableListOf<String>()
        var current = filePath
        while (true) {
            val slash = current.lastIndexOf('/')
            if (slash <= 0) break
            current = current.substring(0, slash)
            out += current
        }
        return out
    }

    /**
     * Keep-both resolution: the local bytes are preserved and uploaded as a conflict copy next to the canonical
     * path, so the next pass does not rediscover the copy as an untracked both-exist collision. Then:
     *  - untracked create-collision: the pre-existing remote is adopted as-is. The canonical row records the
     *    UNCHANGED remote's id/etag, never the copy's, or the next pass would read the path as remotely changed
     *    and download the old remote over the local bytes.
     *  - tracked both-changed: the remote is downloaded onto the canonical path (metadata read before the
     *    bytes, hash/size verified) and the row records the remote actually written.
     *
     * Crash-safe through the Pending* rows (the copy's PendingUpload before any IO, PendingDownload before the
     * canonical transfer): an interrupted resolution re-derives into a collision at worst, never a delete.
     */
    private suspend fun applyKeepBoth(action: ReconcileAction.ResolveKeepBoth): AppliedAction {
        val path = action.path
        val local = observeLocal(path)
        if (!local.exists) return AppliedAction(action, ApplyOutcome.SKIPPED, "local copy vanished before the resolution")
        val remote = observeRemote(path)
        if (!remote.exists) return AppliedAction(action, ApplyOutcome.SKIPPED, "remote copy vanished before the resolution")

        // A name is taken when occupied locally, remotely or in the tracking set: the next pass must not collide on it.
        val copyPath =
            conflictCopyPath(path) { candidate ->
                Files.exists(syncRoot.resolve(stripLeadingSlash(candidate))) ||
                    trackingSet.lookup(candidate) != null ||
                    observeRemote(candidate).exists
            }

        // The copy's PendingUpload row goes down before any IO.
        trackingSet.upsert(
            TrackingRecord(
                path = copyPath,
                providerId = provider.id,
                remoteFileId = null,
                state = TrackState.PendingUpload,
                localHash = null,
                localSize = null,
                remoteEtag = null,
                remoteSize = null,
                lastSynced = Instant.now(),
            ),
        )

        val copyLocal = syncRoot.resolve(stripLeadingSlash(copyPath))
        Files.createDirectories(copyLocal.parent ?: syncRoot)
        // No REPLACE_EXISTING: if the taken-name check raced, failing leaves a resumable PendingUpload row, never a clobber.
        Files.copy(syncRoot.resolve(stripLeadingSlash(path)), copyLocal)

        // The local snapshot is read BEFORE the transfer (an edit in flight stays a local change), and the
        // landing is verified: a provider that auto-renames or merges must not leave a row for a path the bytes never reached.
        for (dir in provider.foldersBeforeUpload(ancestorDirsToRoot(copyPath)).reversed()) { // shallowest-first
            try {
                provider.createFolder(dir)
            } catch (e: Exception) {
                log.debug("createFolder {} raised (likely already exists): {}", dir, e.message)
            }
        }
        val localCopyObs = observeLocal(copyPath)
        provider.upload(copyLocal, copyPath, existingRemoteId = null)
        val remoteCopyObs = observeRemote(copyPath)
        if (!remoteCopyObs.exists) {
            throw ProviderException("conflict copy upload of $path did not land at $copyPath")
        }
        trackingSet.adopt(copyPath, provider.id, localCopyObs, remoteCopyObs)

        val existing = trackingSet.lookup(path)
        if (existing == null) {
            // Untracked create-collision: adopt the unchanged remote with the local bytes the path holds.
            trackingSet.adopt(path, provider.id, local, remote)
        } else {
            // Tracked both-changed: the local edit is already preserved at the copy, so this overwrite is the resolution.
            trackingSet.upsert(existing.copy(state = TrackState.PendingDownload, lastSynced = Instant.now()))
            val dest = syncRoot.resolve(stripLeadingSlash(path))
            // Metadata before the bytes, as in applyDownload.
            val meta = provider.getMetadata(path)
            val staged = dest.resolveSibling(".${dest.fileName}${org.krost.unidrive.FrozenNames.DOWNLOAD_STAGING_INFIX}${UUID.randomUUID()}")
            try {
                val written = provider.download(path, staged)
                val matchesMetadata =
                    HashVerifier.verify(staged, meta.hash, provider.hashAlgorithm()) && written == meta.size
                if (!matchesMetadata) {
                    throw ProviderException(
                        "conflict resolution download of $path does not match the metadata read before the " +
                            "transfer (hash ${meta.hash}, size ${meta.size}); wrote $written bytes",
                    )
                }
                Files.move(staged, dest, StandardCopyOption.REPLACE_EXISTING)
            } finally {
                Files.deleteIfExists(staged)
            }
            val l = observeLocal(path)
            trackingSet.adopt(path, provider.id, l, meta.observed(exists = true))
        }

        // The copy itself is the preserved version, so the journal entry needs no backup.
        conflictLog?.record(path, "kept-as-conflict-copy", "kept-canonical", "KEEP_BOTH", null)

        return AppliedAction(action, ApplyOutcome.SUCCESS, "kept both: local edit preserved at $copyPath")
    }

    private suspend fun applyPropagateLocalDelete(action: ReconcileAction.PropagateLocalDelete): AppliedAction {
        val path = action.path
        val existing = trackingSet.lookup(path) ?: return AppliedAction(action, ApplyOutcome.SKIPPED, "untracked")
        val pending = existing.copy(state = TrackState.PendingDeleteRemote, lastSynced = Instant.now())
        trackingSet.upsert(pending)
        // The row's etag is a content hash, which a provider with its own write token (OneDrive) would refuse; a
        // row from before the version column sends no guard rather than failing the delete.
        val ifMatch = existing.writeGuard(provider.reportsItemVersions)
        try {
            provider.delete(path, ifMatchETag = ifMatch)
        } catch (e: ProviderException) {
            if (!e.isStaleTokenRefusal()) throw e
            trackingSet.upsert(existing)
            return AppliedAction(action, ApplyOutcome.SKIPPED, "remote changed after scan; delete refused, left as a collision")
        }
        trackingSet.remove(path)
        return AppliedAction(action, ApplyOutcome.SUCCESS, null)
    }

    private suspend fun applyPropagateRemoteDelete(action: ReconcileAction.PropagateRemoteDelete): AppliedAction {
        val path = action.path
        val existing = trackingSet.lookup(path) ?: return AppliedAction(action, ApplyOutcome.SKIPPED, "untracked")
        val local = syncRoot.resolve(stripLeadingSlash(path))
        val current = observeLocal(path)
        if (!matchesTrackedLocalSnapshot(existing, current)) {
            preserveConflict(path, local, "remote deletion would discard local changes")
            return AppliedAction(action, ApplyOutcome.SKIPPED, "local changed after scan; preserved conflict copy")
        }
        val pending = existing.copy(state = TrackState.PendingDeleteLocal, lastSynced = Instant.now())
        trackingSet.upsert(pending)
        val trashed = TrashManager(syncRoot).trash(path)
        if (Files.exists(trashed) && !matchesTrackedLocalSnapshot(existing, makeLocalObs(trashed))) {
            // The move into trash closes the check/delete race: bytes that changed since the check are restored
            // and the path stays tracked for the next collision pass.
            if (!Files.exists(local)) Files.move(trashed, local)
            preserveConflict(path, if (Files.exists(local)) local else trashed, "remote deletion raced with local edit")
            trackingSet.upsert(existing)
            return AppliedAction(action, ApplyOutcome.SKIPPED, "local changed during delete; restored and preserved conflict copy")
        }
        trackingSet.remove(path)
        return AppliedAction(action, ApplyOutcome.SUCCESS, null)
    }

    // Design: docs/dev/specs/tracking-engine-dir-reap.md. Never issues a delete before confirming the directory is
    // empty, because some providers (Internxt) cascade a folder delete over untracked children.
    private suspend fun reapEmptyDirs(deletedFilePaths: List<String>): List<String> {
        val thisPassCandidates = deletedFilePaths.flatMap { ancestorDirsToRoot(it) }
        val candidates =
            (thisPassCandidates + trackingSet.pendingReaps())
                .distinct()
                // Deepest first: children are reaped before their parents.
                .sortedByDescending { it.count { ch -> ch == '/' } }
        if (candidates.isEmpty()) return emptyList()

        val trackedPaths = trackingSet.paths()
        val reaped = mutableListOf<String>()
        for (dir in candidates) {
            try {
                val children = provider.listChildren(dir)
                val stillPopulated = children.any { !it.deleted }
                if (stillPopulated) {
                    // A tracked file below means legitimately populated: retire. Otherwise the listing is lagging: retry.
                    val prefix = "$dir/"
                    val hasTrackedChild = trackedPaths.any { it.startsWith(prefix) }
                    if (hasTrackedChild) {
                        trackingSet.removePendingReap(dir)
                    } else {
                        trackingSet.addPendingReap(dir)
                    }
                    continue
                }
                // Confirm an empty listing against the provider: localfs answers an absent path with an empty list.
                if (!observeRemote(dir).exists) {
                    log.debug("Remote directory {} already gone, nothing to reap", dir)
                    trackingSet.removePendingReap(dir)
                    continue
                }
                provider.delete(dir)
                trackingSet.removePendingReap(dir)
                reaped += dir
            } catch (e: org.krost.unidrive.FolderNotEmptyException) {
                // Not all providers raise this (Internxt cascades), hence the listChildren gate above.
                log.debug("Skipped reaping non-empty directory {}: {}", dir, e.message)
                trackingSet.addPendingReap(dir)
            } catch (e: Exception) {
                if (org.krost.unidrive.engine.RemoteErrors.isNotFound(e)) {
                    // Already gone (trashed elsewhere, or an ancestor's reap cascaded): clear a persisted retry.
                    log.debug("Remote directory {} already gone, nothing to reap", dir)
                    trackingSet.removePendingReap(dir)
                } else {
                    log.warn("Failed to reap empty directory {}: {}", LogPath.of(dir), e.javaClass.simpleName)
                    log.debug("Failed to reap empty directory {}: {}", dir, e.message)
                    trackingSet.addPendingReap(dir)
                }
            }
        }
        return reaped
    }

    // ---- observation helpers ----

    // The observation for a path ABSENT from this pass's remote map. On a full enumeration absence is authoritative
    // (exists = false). On an incremental pass the delta lists only changed and deleted items, so a tracked path
    // missing from it is unchanged-present and is synthesized from its row; explicit deletions arrive as `deleted`
    // items that enumerateRemote maps to exists = false. An untracked path is absent either way.
    //
    // Exception, PendingDeleteLocal: the remote tombstone was consumed by an earlier delta page before a crash
    // interrupted the local delete, so synthesizing exists = true would mask remoteGone and leave the stale local
    // file to be resurrected by the next edit. Remote-absence is kept so the reconciler retries the local delete or
    // cleans up. PendingDeleteRemote is driven by localGone and self-heals; forcing its absence could remove the row
    // without deleting a remote that may not be deleted yet.
    private fun absentRemoteObservation(
        incremental: Boolean,
        track: TrackingRecord?,
    ): RemoteObservation =
        if (incremental && track != null && track.state != TrackState.PendingDeleteLocal) {
            RemoteObservation(
                exists = true,
                remoteFileId = track.remoteFileId,
                etag = track.remoteEtag,
                size = track.remoteSize,
                hash = track.remoteEtag,
                serverMtime = null,
                version = track.remoteVersion,
            )
        } else {
            RemoteObservation(
                exists = false,
                remoteFileId = null,
                etag = null,
                size = null,
                hash = null,
                serverMtime = null,
            )
        }

    private fun scanLocal(): LocalScan {
        if (!Files.isDirectory(syncRoot)) return LocalScan(emptyMap(), emptySet())
        val out = mutableMapOf<String, LocalObservation>()
        val unobserved = mutableSetOf<String>()
        // A junction leads out of the sync root: its content is not observed (the walk does not enter it), and
        // neither is an entry that cannot be read. Both are reported as unobserved, never as absent.
        LinkedEntries.forEachEntry(
            syncRoot,
            onUnobserved = { p ->
                val rel = relativeOf(p)
                log.warn("Not observing {}: it leads out of the sync root or cannot be read; its tracked files are left as they are", LogPath.of(rel))
                log.debug("Not observing {}: it leads out of the sync root or cannot be read; its tracked files are left as they are", rel)
                unobserved += rel
            },
        ) { p, attrs ->
            if (attrs.isDirectory || Files.isDirectory(p)) return@forEachEntry
            val rel = relativeOf(p)
            // Perf guard: excluded junk is not hashed (syncOnce skips these paths too, which is the correctness guard).
            if (isExcluded(rel)) return@forEachEntry
            out[rel] = makeLocalObs(p, trackingSet.lookup(rel))
        }
        return LocalScan(out, unobserved)
    }

    private fun relativeOf(p: Path): String = engineKey(syncRoot.relativize(p))

    private fun isExcluded(path: String): Boolean =
        path.startsWith("/${org.krost.unidrive.FrozenNames.TRASH_DIR_NAME}/") || excludePatterns.any { Reconciler.matchesGlob(path, it) }

    private fun makeLocalObs(p: Path, track: TrackingRecord? = null): LocalObservation {
        val attrs = Files.readAttributes(p, java.nio.file.attribute.BasicFileAttributes::class.java)
        val size = attrs.size()
        val mtime = attrs.lastModifiedTime().toInstant()
        // Only the scan passes the row and reuses its hash while size and mtime hold; apply steps that delete or
        // overwrite local bytes hash in full.
        val hash = track?.localHash?.takeIf { track.localSize == size && track.localMtime == mtime } ?: localHasher(p)
        return LocalObservation(
            exists = true,
            hash = hash,
            size = size,
            mtime = mtime,
            inode = attrs.fileKey()?.toString(),
        )
    }

    private fun observeLocal(path: String): LocalObservation {
        val p = syncRoot.resolve(stripLeadingSlash(path))
        return if (Files.exists(p) && !Files.isDirectory(p)) {
            makeLocalObs(p)
        } else {
            LocalObservation(exists = false, hash = null, size = null, mtime = null, inode = null)
        }
    }

    private suspend fun enumerateRemote(): RemoteEnumResult {
        if (!provider.capabilities().contains(Capability.Delta)) {
            log.warn(
                "Provider {} does not support Delta; tracking-set engine will see " +
                    "an empty remote view. EXPERIMENTAL — Delta integration has not " +
                    "been verified end-to-end against real providers.",
                provider.id,
            )
            // No remote view is incomplete, never a universal-delete signal.
            return RemoteEnumResult(emptyMap(), complete = false, incremental = false)
        }
        // The cursor is opaque. Non-null it is an incremental delta (changed + deleted items only), unless the
        // provider re-lists everything ([CloudProvider.deltaIsFullListing]), where absence is a deletion.
        val resumeCursor: String? = trackingSet.loadDeltaCursor()
        val incremental = resumeCursor != null && !provider.deltaIsFullListing
        return try {
            walkDelta(resumeCursor, incremental)
        } catch (e: DeltaCursorExpiredException) {
            // The cursor aged out or the drive re-keyed (Graph 410): deletions in the gap will never arrive
            // incrementally. Clear it and re-enumerate in full so they are reaped and unchanged paths are not; a
            // failing full pass is incomplete (deletes suppressed), never an exception out of here.
            LogPath.warn(
                log,
                "Delta cursor expired ({}: {}); clearing it and re-enumerating the full inventory.",
                e.nameAndStatus(),
                LogPath.atDebug(e.message),
            )
            if (!dryRun) trackingSet.saveDeltaCursor(null)
            try {
                walkDelta(cursor = null, incremental = false)
            } catch (e2: ProviderException) {
                LogPath.warn(
                    log,
                    "Full re-enumeration after cursor expiry failed; marking pass incomplete: {}: {}",
                    e2.nameAndStatus(),
                    LogPath.atDebug(e2.message),
                )
                RemoteEnumResult(emptyMap(), complete = false, incremental = false)
            }
        }
    }

    /**
     * Walks the provider delta from [cursor]; [RemoteEnumResult.endCursor] is persisted by [syncOnce] only after
     * the plan applied. A [ProviderException] mid-loop marks the pass incomplete and leaves the stored cursor
     * untouched; [DeltaCursorExpiredException] propagates to [enumerateRemote]'s full-resync recovery.
     */
    private suspend fun walkDelta(
        cursor: String?,
        incremental: Boolean,
    ): RemoteEnumResult {
        val out = mutableMapOf<String, RemoteObservation>()
        val livePathById = mutableMapOf<String, String>()
        val trackedPaths = lazy { trackingSet.paths() }
        val absence = DeltaAbsence(trackingSet, provider.id)
        var nextCursor: String? = cursor
        var complete = true
        try {
            do {
                val page = provider.delta(nextCursor)
                if (!page.complete) {
                    complete = false
                }
                for (item in page.items) {
                    // A tombstone: the tracked paths holding its id.
                    val idPaths =
                        if (item.deleted && item.id.isNotEmpty()) {
                            trackingSet.pathsByRemoteId(provider.id, item.id)
                        } else {
                            emptyList()
                        }
                    if (incremental && absence.coversSubtree(item, idPaths)) {
                        absence.markSubtreeAbsent(item.path, out, trackedPaths)
                    }
                    if (item.isFolder) continue
                    if (item.deleted) {
                        absence.markTombstoned(item, idPaths, out)
                        continue
                    }
                    // Two live remote items on one path cannot both live in the path-keyed tracking set. Marking the
                    // pass incomplete suppresses deletes, so no wrong twin is reaped on a name the provider resolves arbitrarily.
                    val prior = out[item.path]?.takeIf { it.exists }
                    if (prior != null && prior.remoteFileId != item.id) {
                        val collision = "#401: two live remote items share the path {} (ids {} and {}); marking this pass incomplete so deletes stay suppressed. Resolve the duplicate in the cloud."
                        log.warn(collision, LogPath.of(item.path), prior.remoteFileId, item.id)
                        log.debug(collision, item.path, prior.remoteFileId, item.id)
                        complete = false
                        continue
                    }
                    out[item.path] = item.observed(exists = true)
                    if (incremental && item.id.isNotEmpty()) absence.markMovedAbsent(item, out, livePathById)
                }
                nextCursor = page.cursor
            } while (page.hasMore)
        } catch (e: DeltaCursorExpiredException) {
            throw e
        } catch (e: ProviderException) {
            LogPath.warn(
                log,
                "Remote enumeration failed mid-loop; marking pass incomplete: {}: {}",
                e.nameAndStatus(),
                LogPath.atDebug(e.message),
            )
            complete = false
        }
        // An incomplete pass never advances the cursor (syncOnce saves it only for a complete one).
        return RemoteEnumResult(out, complete, incremental, nextCursor)
    }

    // Stores the version the scan saw for unchanged bytes ([TrackingRecord.withScanVersion]).
    private fun withScanVersion(
        track: TrackingRecord?,
        remote: RemoteObservation,
    ): TrackingRecord? {
        val refreshed = track?.withScanVersion(remote) ?: return null
        if (refreshed !== track && !dryRun) trackingSet.upsert(refreshed)
        return refreshed
    }

    /** A missing snapshot is not evidence that an extant file is unchanged. */
    private fun matchesTrackedLocalSnapshot(record: TrackingRecord?, current: LocalObservation): Boolean {
        if (record == null) return !current.exists
        if (!current.exists) return record.localHash == null && record.localSize == null
        return record.localHash != null && record.localSize != null &&
            record.localHash == current.hash && record.localSize == current.size
    }

    private fun preserveConflict(path: String, local: Path, reason: String) {
        if (!Files.isRegularFile(local)) return
        val journal = conflictLog
        if (journal == null) {
            log.debug("No conflict journal supplied; the conflict at {} is not backed up or journalled", path)
        } else if (!journal.isAlreadyBackedUp(path, "local-changed", reason, local)) {
            journal.record(path, "local-changed", "remote-action-pending", reason, local)
        }
    }

    private suspend fun observeRemote(path: String): RemoteObservation =
        try {
            provider.getMetadata(path).observed()
        } catch (e: Exception) {
            // Only a proven absence is "not there": a throttle, dropped connection or expired token recorded as
            // absence would make the adopt below treat a live remote file as gone.
            if (!org.krost.unidrive.engine.RemoteErrors.isNotFound(e)) throw e
            RemoteObservation(
                exists = false,
                remoteFileId = null,
                etag = null,
                size = null,
                hash = null,
                serverMtime = null,
            )
        }

    private fun stripLeadingSlash(p: String): String = if (p.startsWith("/")) p.substring(1) else p
}

enum class ApplyOutcome { SUCCESS, FAILED, SKIPPED }

data class AppliedAction(
    val action: ReconcileAction,
    val outcome: ApplyOutcome,
    val note: String?,
)

/**
 * What the local walk saw: observed files, and the paths whose content it did not see (a junction or link leading
 * out of the sync root, an unreadable entry). [isUnobserved] holds for such a path and everything below it.
 */
internal class LocalScan(
    val observations: Map<String, LocalObservation>,
    private val unobserved: Set<String>,
) {
    fun isUnobserved(path: String): Boolean {
        if (unobserved.isEmpty()) return false
        var prefix = path
        while (prefix.isNotEmpty()) {
            if (prefix in unobserved) return true
            prefix = prefix.substringBeforeLast('/', "")
        }
        return false
    }
}

/** Per-pass summary for `ts sync` / `ts status` rendering. */
data class PassReport(
    /** The full action list before guard / incomplete-enumeration suppression. */
    val plan: List<ReconcileAction>,
    /** What the engine attempted: [plan] minus deletes when the guard tripped or enumeration was incomplete. */
    val effectivePlan: List<ReconcileAction>,
    /** Per-action outcomes (empty in dry-run). */
    val applied: List<AppliedAction>,
    /** Paths adopted on this pass (both sides existed with matching content). */
    val adopted: List<String>,
    val collisions: List<ReconcileAction.ReportCollision>,
    val guardVerdict: BatchGuard.Verdict,
    /** False when enumeration did not see the full inventory; deletes are then suppressed. */
    val remoteEnumerationComplete: Boolean = true,
    /** Tracked paths removed because both local and remote vanished. */
    val cleanedUp: List<String> = emptyList(),
    /** Remote directories deleted because this pass's file deletions emptied them (apply-only), deepest first. */
    val reapedDirs: List<String> = emptyList(),
) {
    fun deleteCount(): Int =
        plan.count {
            it is ReconcileAction.PropagateLocalDelete || it is ReconcileAction.PropagateRemoteDelete
        }
}

private data class RemoteEnumResult(
    val observations: Map<String, RemoteObservation>,
    val complete: Boolean,
    // True iff the pass resumed from a persisted cursor, so the delta carries only changed + deleted items.
    // Independent of [complete]: a pass can be incremental yet incomplete, or full yet complete.
    val incremental: Boolean,
    /** The cursor the walk ended on; saved by [TrackingEngine.syncOnce] once the plan was applied. */
    val endCursor: String? = null,
)
