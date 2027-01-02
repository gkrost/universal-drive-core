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
 * Shared scope, exclude/ignore, transfer-budget, bandwidth, and read-only namespace guards
 * for both mirror sync passes and mount write verbs. Built once per engine.
 */
@Suppress("LongParameterList")
class RemoteOperationGuard(
    standingScope: List<String>,
    syncPaths: List<String>,
    private val excludePatterns: List<String>,
    val maxConcurrentTransfers: Int,
    private val matchesGlob: (path: String, pattern: String) -> Boolean,
    // Upload-side only.
    private val ignore: UploadIgnoreCheck? = null,
    val trash: TrashNamespace = TrashNamespace(),
    val backups: BackupsNamespace = BackupsNamespace(),
    val views: ViewNamespaces = ViewNamespaces.NONE,
    val maxConcurrentSmallDownloads: Int = maxConcurrentTransfers,
    val maxConcurrentLargeDownloads: Int = maxConcurrentTransfers,
    bandwidth: BandwidthPacers = BandwidthPacers(null, null),
) {
    @Volatile
    var bandwidth: BandwidthPacers = bandwidth

    /** Reserves [expectedBytes] on [direction]'s pacer before taking a transfer permit. */
    suspend fun <T> paced(
        expectedBytes: Long,
        direction: PacedDirection,
        block: suspend () -> T,
    ): T {
        val pacer = bandwidth.of(direction) ?: return block()
        return pacer.paced(expectedBytes, block)
    }

    val placedNamespaces: List<PlacedNamespace> get() = listOf(trash, backups)

    @Volatile
    private var tracked: Pair<List<String>, Set<String>> =
        (if (standingScope.isEmpty()) emptyList() else SyncScope.normalize(standingScope + syncPaths)).let { it to SyncScope.ancestors(it) }

    /** Normalized tracked scope; empty means the whole drive. */
    val trackScope: List<String> get() = tracked.first

    fun isTracked(remotePath: String): Boolean = tracked.let { (scope, ancestors) -> SyncScope.contains(remotePath, scope) || remotePath in ancestors }

    internal fun swapTrackScope(scope: List<String>) {
        tracked = scope to SyncScope.ancestors(scope)
    }

    fun isOutOfScope(path: String): Boolean = !SyncScope.contains(path, trackScope)

    fun isReadOnlyPath(path: String): Boolean = trash.contains(path) || backups.contains(path) || views.contains(path)

    /** True when [path] matches an exclude pattern or ignore rule (never uploaded). */
    fun isExcludedPath(
        path: String,
        isDir: Boolean = false,
    ): Boolean = excludePatterns.any { matchesGlob(path, it) } || ignore?.isIgnored(path, isDir) == true

    fun keepsLocal(path: String): Boolean = isExcludedPath(path) || isReadOnlyPath(path) || isOutOfScope(path)

    fun matchingExcludePattern(path: String): String? = excludePatterns.firstOrNull { matchesGlob(path, it) }

    val ignoreGeneration: Long get() = ignore?.generation() ?: 0L

    fun isIgnoreRuleFile(path: String): Boolean = ignore?.isRuleFile(path) == true

    fun ignoreRuleFileWritten(path: String) {
        ignore?.ruleFileWritten(path)
    }

    val transferBudget: Semaphore = Semaphore(maxConcurrentTransfers)

    val downloadBudget: DownloadBudget =
        DownloadBudget(
            smallPermits = maxConcurrentSmallDownloads,
            largePermits = maxConcurrentLargeDownloads,
            throttledPermits = maxConcurrentTransfers,
        )

    /** Paces a hydration download, takes a [downloadBudget] permit, and charges [bytesStaged] on exit. */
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

    suspend fun <T> withTransferPermit(block: suspend () -> T): T =
        transferBudget.withPermit { withContext(holdsPermit.asContextElement(true)) { block() } }

    // Avoids nested permit acquisition when an in-flight upload downloads a rule file.
    private val holdsPermit = ThreadLocal<Boolean>()

    @Volatile
    private var pause: TransferPause? = null

    fun attachPause(pause: TransferPause) {
        this.pause = pause
    }

    fun pauseEnded() {
        ignore?.revalidate()
    }

    /** Runs rule-file downloads under pause tracking and [transferBudget], skipping a second permit if nested. */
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

interface TransferPause {
    val isPaused: Boolean

    suspend fun track(
        path: String,
        block: suspend () -> Unit,
    )
}

interface RuleFileTransfers {
    val isPaused: Boolean

    fun runner(path: String): suspend (block: suspend () -> Unit) -> Unit

    companion object {
        val DIRECT: RuleFileTransfers =
            object : RuleFileTransfers {
                override val isPaused: Boolean get() = false

                override fun runner(path: String): suspend (block: suspend () -> Unit) -> Unit = { block -> block() }
            }
    }
}

/** Upload-side ignore check implemented over local rule files (`:app:sync`). Paths are logical (`/a/b`). */
interface UploadIgnoreCheck {
    fun isIgnored(
        path: String,
        isDir: Boolean,
    ): Boolean

    fun isRuleFile(path: String): Boolean

    fun ruleFileWritten(path: String)

    fun revalidate() {}

    fun generation(): Long = 0L
}
