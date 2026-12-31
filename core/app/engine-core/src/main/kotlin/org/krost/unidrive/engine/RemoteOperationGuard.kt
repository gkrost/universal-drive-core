package org.krost.unidrive.engine

import kotlinx.coroutines.asContextElement
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import org.krost.unidrive.currentTransferMeter
import org.krost.unidrive.sync.BandwidthPacers
import org.krost.unidrive.sync.PacedDirection
import org.krost.unidrive.sync.SyncScope

/**
 * The checks every remote operation of one profile passes, whether the mirror engine's sync pass or the mount's write
 * verbs start it.
 *
 * - **Scope**: the tracked remote paths, the standing scope plus any per-run `--sync-path`, and the folders leading to
 *   them. Empty = the whole drive.
 * - **Excludes**: the keep-local rule, from the profile's `exclude_patterns` and, where the host passes them, the
 *   ignore rules ([ignore]). An excluded path is never uploaded.
 * - **Transfer budget**: one per-provider cap shared by the sync pass and the hydration uploads; hydration downloads
 *   have their own, size-aware one ([downloadBudget]).
 * - **Byte-rate caps**: the token buckets ([bandwidth]) every paced transfer draws from ([paced]).
 * - **Read-only namespaces** ([isReadOnlyPath]): the trash ([TrashNamespace]), the backup devices ([BackupsNamespace])
 *   and the views that list items living elsewhere in the drive, such as Recents ([ViewNamespaces]).
 *
 * Built once per engine: the mirror engine and the mount operations of one process must share the instance, which holds
 * the transfer semaphore.
 */
@Suppress("LongParameterList") // the guard is the engine's whole remote-operation config; each parameter names one knob
class RemoteOperationGuard(
    standingScope: List<String>,
    syncPaths: List<String>,
    // The effective exclude patterns (configured excludes union the defaults),
    // already validated by the caller.
    private val excludePatterns: List<String>,
    // The provider's transfer concurrency cap (ProviderMetadata.maxConcurrentTransfers).
    val maxConcurrentTransfers: Int,
    // The glob matcher of the exclude patterns, injected because it (with its pattern cache) stays in :app:sync.
    private val matchesGlob: (path: String, pattern: String) -> Boolean,
    // The ignore rules (rule files, account rules, overridable content defaults), or null where the host has none.
    // Upload-side only: nothing here hides a remote item or holds a download back.
    private val ignore: UploadIgnoreCheck? = null,
    // The trash namespace (name from the profile key trash_folder_name). One per guard, so the sync pass, the mount
    // verbs and the provider decorator ask the same one.
    val trash: TrashNamespace = TrashNamespace(),
    // The backups namespace, off unless the host shows the backups (BackupsNamespace.enabled).
    val backups: BackupsNamespace = BackupsNamespace(),
    // The views of the profile, none unless the host passes some.
    val views: ViewNamespaces = ViewNamespaces.NONE,
    // How many small hydration downloads run at once; large ones run at [maxConcurrentLargeDownloads]. See
    // [downloadBudget].
    val maxConcurrentSmallDownloads: Int = maxConcurrentTransfers,
    // Not [maxConcurrentTransfers]: that is the uploads' cap, and a provider can need it for the uploads alone.
    val maxConcurrentLargeDownloads: Int = maxConcurrentTransfers,
    bandwidth: BandwidthPacers = BandwidthPacers(null, null),
) {
    /** The engine's byte-rate buckets, shared by both front-ends. A property so a test can swap in pacers on its own clock. */
    @Volatile
    var bandwidth: BandwidthPacers = bandwidth

    /**
     * Runs [block] holding a reservation of [expectedBytes] on [direction]'s bucket of [bandwidth] (see
     * [BandwidthPacer.paced]), or just runs it without a cap. Called before a permit of [transferBudget] or
     * [downloadBudget] is taken, so the wait holds no concurrency slot.
     */
    suspend fun <T> paced(
        expectedBytes: Long,
        direction: PacedDirection,
        block: suspend () -> T,
    ): T {
        val pacer = bandwidth.of(direction) ?: return block()
        return pacer.paced(expectedBytes, block)
    }

    /** The namespaces whose items are rows placed under a root of their own: the trash, then the backups (which yield to it). */
    val placedNamespaces: List<PlacedNamespace> get() = listOf(trash, backups)

    // The tracked scope and its ancestors, one snapshot, swapped whole by `scope.set` ([ScopeSwap]).
    @Volatile
    private var tracked: Pair<List<String>, Set<String>> =
        (if (standingScope.isEmpty()) emptyList() else SyncScope.normalize(standingScope + syncPaths)).let { it to SyncScope.ancestors(it) }

    /** The normalised tracked scope; empty means the whole drive. */
    val trackScope: List<String> get() = tracked.first

    /** True when state.db tracks [remotePath]: inside the scope, or a folder leading to it. */
    fun isTracked(remotePath: String): Boolean = tracked.let { (scope, ancestors) -> SyncScope.contains(remotePath, scope) || remotePath in ancestors }

    /** Replaces the tracked scope ([scope] normalised); the next gather applies the transition. */
    internal fun swapTrackScope(scope: List<String>) {
        tracked = scope to SyncScope.ancestors(scope)
    }

    /**
     * True when [path] lies outside the tracked scope ([trackScope]). The hydration write verbs refuse such writes,
     * which would create or move cloud data the mounted view can never show.
     */
    fun isOutOfScope(path: String): Boolean = !SyncScope.contains(path, trackScope)

    /**
     * True when [path] is in the trash namespace, the backups namespace or a view. The engine never sends a write for it
     * to the cloud and ignores local changes there: the mount verbs refuse with `read_only`, the sync pass drops the
     * actions. Reading and copying out are not writes.
     */
    fun isReadOnlyPath(path: String): Boolean = trash.contains(path) || backups.contains(path) || views.contains(path)

    /**
     * True when [path] matches the exclude patterns (configured plus defaults) or an ignore rule: it is never uploaded.
     * The hydration write verbs report such a write instead of letting it look in sync. [isDir] matters to the ignore
     * rules only (a `build/` rule names folders).
     */
    fun isExcludedPath(
        path: String,
        isDir: Boolean = false,
    ): Boolean = excludePatterns.any { matchesGlob(path, it) } || ignore?.isIgnored(path, isDir) == true

    /**
     * True when no upload of [path] will ever be sent: excluded, read-only or out of scope. The one rule behind what
     * counts as a pending upload ([org.krost.unidrive.sync.PendingUploads]).
     */
    fun keepsLocal(path: String): Boolean = isExcludedPath(path) || isReadOnlyPath(path) || isOutOfScope(path)

    /** The first of the profile's exclude patterns [path] matches, or null (the ignore rules are not asked). */
    fun matchingExcludePattern(path: String): String? = excludePatterns.firstOrNull { matchesGlob(path, it) }

    /** See [UploadIgnoreCheck.generation]; 0 where there are no ignore rules. */
    val ignoreGeneration: Long get() = ignore?.generation() ?: 0L

    /** True when [path] is a rule file of the ignore rules: its cache copy is what the rules are read from. */
    fun isIgnoreRuleFile(path: String): Boolean = ignore?.isRuleFile(path) == true

    /** A rule file was written at [path]; its folder's rules are read again before the next decision. */
    fun ignoreRuleFileWritten(path: String) {
        ignore?.ruleFileWritten(path)
    }

    /**
     * The per-provider transfer budget. The sync pass hands it to its transfer
     * executors; everything else goes through [withTransferPermit].
     */
    val transferBudget: Semaphore = Semaphore(maxConcurrentTransfers)

    /**
     * The hydration downloads' own budget, by size ([DownloadBudget]): a read never waits behind the uploads. While the
     * provider throttles, downloads narrow to [maxConcurrentTransfers], its audited conservative width.
     */
    val downloadBudget: DownloadBudget =
        DownloadBudget(
            smallPermits = maxConcurrentSmallDownloads,
            largePermits = maxConcurrentLargeDownloads,
            throttledPermits = maxConcurrentTransfers,
        )

    /**
     * A hydration download of [sizeBytes]: a reservation on [bandwidth] ([paced]), then a permit of [downloadBudget].
     * However it ends, it is charged [bytesStaged] (what the staging file holds), so a provider that reports nothing
     * and a download that fails part-way are charged what came down; the rest of the forecast returns to the line.
     *
     * The wait for the line is part of the read's time: a client bounding a read by an assumed line speed times out
     * under a lower cap, so it has to compute the budget from `daemon.status` `download_limit_kib`.
     */
    suspend fun <T> pacedDownload(
        sizeBytes: Long,
        bytesStaged: () -> Long,
        block: suspend () -> T,
    ): T =
        paced(sizeBytes, PacedDirection.DOWNLOAD) {
            try {
                downloadBudget.withPermit(sizeBytes, block)
            } finally {
                currentTransferMeter()?.movedTotal(bytesStaged())
            }
        }

    /**
     * Run [block] holding one permit of the per-provider transfer budget. The
     * hydration upload path goes through this so mount writes and sync passes
     * share one cap instead of each running unbounded.
     */
    suspend fun <T> withTransferPermit(block: suspend () -> T): T =
        transferBudget.withPermit { withContext(holdsPermit.asContextElement(true)) { block() } }

    // Set on the thread while a coroutine inside [withTransferPermit] runs there: the ignore rules ask whether an
    // upload's path is ignored from inside its transfer, and a rule file downloaded then runs under that permit.
    private val holdsPermit = ThreadLocal<Boolean>()

    @Volatile
    private var pause: TransferPause? = null

    /** The daemon's pause, attached by the mount front-end; the rule-file downloads ([ruleFileTransfers]) ask it. */
    fun attachPause(pause: TransferPause) {
        this.pause = pause
    }

    /** The pause ended; a folder the ignore rules held back for it is probed again at the next question. */
    fun pauseEnded() {
        ignore?.revalidate()
    }

    /**
     * The downloads of cloud-only rule files (`CloudRuleFiles`) as transfers: none starts while the daemon is paused,
     * a running one is aborted when a pause begins, and each takes a permit of [transferBudget] unless the asking
     * thread is inside a transfer that holds one (an upload asking whether its path is ignored): waiting for a second
     * permit there could wait for itself.
     */
    val ruleFileTransfers: RuleFileTransfers =
        object : RuleFileTransfers {
            override val isPaused: Boolean get() = pause?.isPaused == true

            override fun runner(path: String): suspend (block: suspend () -> Unit) -> Unit {
                val nested = holdsPermit.get() == true
                return { block ->
                    val run: suspend () -> Unit = { if (nested) block() else withTransferPermit(block) }
                    pause?.track(path, run) ?: run()
                }
            }
        }
}

/** The daemon's pause as engine-core sees it (the mount front-end's `PauseGate`). */
interface TransferPause {
    val isPaused: Boolean

    /** Runs [block] as a transfer in flight; throws when the daemon is paused, or when a pause that began aborts it. */
    suspend fun track(
        path: String,
        block: suspend () -> Unit,
    )
}

/** See [RemoteOperationGuard.ruleFileTransfers]. */
interface RuleFileTransfers {
    /** True while the daemon is paused: no rule file is downloaded then. */
    val isPaused: Boolean

    /** How to run the download of the rule file [path], decided on the thread that asks. */
    fun runner(path: String): suspend (block: suspend () -> Unit) -> Unit

    companion object {
        /** Never paused, no permit: for a host without a transfer budget (tests, the one-shot commands). */
        val DIRECT: RuleFileTransfers =
            object : RuleFileTransfers {
                override val isPaused: Boolean get() = false

                override fun runner(path: String): suspend (block: suspend () -> Unit) -> Unit = { block -> block() }
            }
    }
}

/**
 * The ignore rules as the upload path asks them. Implemented in :app:sync (`UploadIgnore`) over the rule files of the
 * host's local copy. Paths are logical (`/a/b`).
 */
interface UploadIgnoreCheck {
    fun isIgnored(
        path: String,
        isDir: Boolean,
    ): Boolean

    fun isRuleFile(path: String): Boolean

    fun ruleFileWritten(path: String)

    /** Every rule file is probed again at the next question. */
    fun revalidate() {}

    /**
     * A number that differs from an earlier answer whenever a verdict of [isIgnored] may have changed since (a rule
     * file edited, added or removed). Probes the rule files that are due.
     */
    fun generation(): Long = 0L
}
