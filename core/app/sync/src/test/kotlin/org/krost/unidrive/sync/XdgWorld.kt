package org.krost.unidrive.sync

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import kotlin.io.path.invariantSeparatorsPathString
import kotlin.test.assertEquals
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.sync.ignore.IgnoreSettings
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch

internal data class XdgCell(
    val folds: Boolean,
    val full: Boolean,
    val streaming: Boolean,
    val policy: ConflictPolicy,
) {
    override fun toString() =
        listOf(if (folds) "folding" else "exact", if (full) "full" else "feed", if (streaming) "streaming" else "buffered", policy.name.lowercase())
            .joinToString("/")
}

/** A sync root, its state.db and a cloud, for the tests of #1835. */
internal class XdgWorld(
    private val cell: XdgCell,
) {
    val root: Path = TestScratch.directory("xdg-pair")
    val dbFile: Path = TestScratch.directory("xdg-pair-db").resolve("state.db")
    val db = StateDatabase(dbFile).also { it.initialize() }
    val cloud = XdgTreeCloud(cell.full, cell.folds)
    val warnings = mutableListOf<String>()
    private val written = mutableSetOf<String>()
    var excluded = emptyList<String>()
    var scope = emptyList<String>()
    var direction = SyncDirection.BIDIRECTIONAL
    var ignore: IgnoreSettings? = null
    var userDirs = emptyMap<String, String>()

    /** Whether the deletion safeguards are off; a test of them turns them on. */
    var unguarded = true

    fun engine(state: StateDatabase = db) =
        SyncEngine(
            cloud,
            state,
            root,
            cell.policy,
            excludePatterns = excluded,
            reporter = object : ProgressReporter by ProgressReporter.Silent { override fun onWarning(message: String) { warnings += message } },
            syncPaths = scope,
            syncDirection = direction,
            maxDeletePercentage = if (unguarded) 0 else 50,
            maxDeletePerSubtreePercent = if (unguarded) 0 else 80,
            maxDeleteMajority = !unguarded,
            streamingReconciliation = cell.streaming,
            mirrorIgnore = ignore,
            xdgUserDirsOverridesForTest = userDirs,
            localFoldsCase = cell.folds,
        )

    suspend fun passes(n: Int) = repeat(n) { engine().syncOnce() }

    fun here(
        path: String,
        content: String,
    ) {
        val file = root.resolve(path)
        Files.createDirectories(file.parent)
        Files.writeString(file, content)
        written += content
    }

    fun there(
        path: String,
        content: String,
    ) {
        cloud.put("/$path", content)
        written += content
    }

    fun removeHere(top: String) = root.resolve(top).toFile().deleteRecursively().let { check(it) }

    fun renameHere(
        from: String,
        to: String,
    ) {
        Files.move(root.resolve(from), root.resolve(to))
    }

    fun forget(content: String) {
        written -= content
    }

    /** Every file with its content, and every folder that holds nothing. */
    fun treeHere(): Map<String, String?> =
        Files.walk(root).use { walk ->
            walk
                .filter { it != root }
                .filter { !Files.isDirectory(it) || Files.list(it).use { c -> c.findAny().isEmpty } }
                .toList()
                .associate { "/" + root.relativize(it).invariantSeparatorsPathString to if (Files.isDirectory(it)) null else Files.readString(it) }
        }

    /** Runs until quiet, then checks what every scenario must hold, and the trees it names. */
    suspend fun check(
        here: Map<String, String?>? = null,
        there: Map<String, String?>? = null,
        mayDelete: Boolean = false,
        sendsAtMost: Int? = null,
    ): List<String> {
        val wrong = mutableListOf<String>()
        passes(XDG_SETTLE)
        if (!mayDelete) cloud.calls.filter { it.startsWith("DELETE") }.let { if (it.isNotEmpty()) wrong += "deletes in the cloud: $it" }
        val twice = cloud.sent.groupingBy { it }.eachCount().filterValues { it > 1 }
        if (sendsAtMost == null && twice.isNotEmpty()) wrong += "sent more than once: $twice"
        if (sendsAtMost != null && cloud.sent.size > sendsAtMost) wrong += "sent more than once: ${cloud.sent.size} uploads, $sendsAtMost to send"
        cloud.calls.clear()
        val before = treeHere() to cloud.tree()
        passes(XDG_QUIET)
        if (cloud.calls.isNotEmpty()) wrong += "does not settle: ${cloud.calls}"
        if (before != treeHere() to cloud.tree()) wrong += "the trees still change"
        val left = (treeHere().values + cloud.tree().values).filterNotNull().toSet()
        (written - left).let { if (it.isNotEmpty()) wrong += "lost: $it" }
        if (here != null && here != treeHere()) wrong += "here: ${treeHere()}"
        if (there != null && there != cloud.tree()) wrong += "in the cloud: ${cloud.tree()}"
        return wrong
    }

    /** Puts the world where [state] left it: the files here, the cloud's items, the rows, and a cursor that has seen all of it. */
    fun restore(state: XdgStateOfMain) {
        // The cloud's items are the newer ones. Windows gives a file a finer time than Instant.now() gives a node, so a file
        // written first could look like the later one, and last_writer_wins would take it.
        for ((path, content) in state.here) {
            here(path, content)
            Files.setLastModifiedTime(root.resolve(path), FileTime.from(Instant.now().minusSeconds(1)))
        }
        for ((path, content) in state.cloud) cloud.put(path, content).also { content?.let(written::add) }
        for (row in state.rows) {
            val (path, remote, id) = row
            val size = row.size
            val hydrated = row.hydrated
            val local = root.resolve(path.drop(1))
            val node = cloud.nodes.firstOrNull { it.id == id }
            if (node == null) {
                db.upsertEntry(pendingUpload(path, local))
                continue
            }
            if (node.folder && hydrated) Files.createDirectories(local)
            val synced = hydrated && Files.exists(local) && (node.folder || Files.size(local) == size)
            db.upsertEntry(
                SyncEntry(
                    path = path,
                    remotePath = remote,
                    remoteId = id,
                    remoteHash = null,
                    remoteSize = if (node.folder) 0 else node.bytes.size.toLong(),
                    remoteModified = node.written,
                    localMtime = if (synced) Files.getLastModifiedTime(local).toMillis() else 1.takeIf { hydrated }?.toLong(),
                    localSize = (size ?: 0).takeIf { hydrated },
                    isFolder = node.folder,
                    isPinned = false,
                    isHydrated = hydrated,
                    lastSynced = Instant.now(),
                ),
            )
        }
        db.setSyncState("delta_cursor", cloud.log.size.toString())
    }

    private fun pendingUpload(
        path: String,
        local: Path,
    ) = SyncEntry(
        path = path,
        remoteId = null,
        remoteHash = null,
        remoteSize = 0,
        remoteModified = null,
        localMtime = Files.getLastModifiedTime(local).toMillis(),
        localSize = Files.size(local),
        isFolder = false,
        isPinned = false,
        isHydrated = true,
        lastSynced = Instant.now(),
    )

    fun rows(): List<String> = db.getAllEntries().map { "${it.path} -> ${it.remotePath} ${it.remoteId} ${it.localSize}/${it.remoteSize}" }.sorted()

    fun edit(path: String) {
        val file = root.resolve(path)
        here(path, Files.readString(file) + ", edited in $path")
    }
}

internal data class XdgRow(
    val path: String,
    val remote: String?,
    val id: String,
    val size: Long?,
    val hydrated: Boolean,
)

/** What a pass of the engine before #1835 left behind (written down from it: xdg-state-of-main.txt). */
internal class XdgStateOfMain(
    val name: String,
    lines: List<String>,
) {
    private val fields = lines.map { it.substringBefore(' ') to it.substringAfter(' ').split('|') }
    val rows = fields.filter { it.first == "row" }.map { (_, f) -> XdgRow(f[0], f[1].ifEmpty { null }, f[2], f[3].toLongOrNull(), f[4].isEmpty()) }
    val here = fields.filter { it.first == "here" }.associate { (_, f) -> f[0] to f[1] }
    val cloud = fields.filter { it.first == "cloud" }.map { (_, f) -> f[0].trimEnd('/') to f.getOrNull(1) }
}

internal fun statesOfMain(): List<XdgStateOfMain> =
    XdgStateOfMain::class.java.getResource("/xdg-state-of-main.txt")!!.readText().trim().split(Regex("(?m)^state ")).filter { it.isNotBlank() }.map {
        XdgStateOfMain(it.lineSequence().first(), it.trim().lines().drop(1))
    }

internal const val XDG_SETTLE = 5
internal const val XDG_QUIET = 4

/**
 * Runs [scenario] in every cell; a failure names its cells. Each cell is a runTest of its own, with its own time limit.
 * [sideBySide]: four cells at a time, for a scenario of many states that shares nothing between its cells.
 */
internal fun inEveryCell(
    foldings: List<Boolean> = listOf(true, false),
    sideBySide: Boolean = false,
    scenario: suspend XdgWorld.(XdgCell) -> List<String>,
) {
    val cells =
        foldings.flatMap { folds ->
            listOf(true, false).flatMap { full ->
                listOf(false, true).flatMap { streaming ->
                    listOf(ConflictPolicy.KEEP_BOTH, ConflictPolicy.LAST_WRITER_WINS).map { XdgCell(folds, full, streaming, it) }
                }
            }
        }
    val pool = Executors.newFixedThreadPool(if (sideBySide) 4 else 1)
    try {
        val red = cells.map { cell -> pool.submit(Callable { redIn(cell, scenario) }) }.mapNotNull { it.get() }
        assertEquals(emptyList<String>(), red, "${red.size} of ${cells.size} cells:\n" + red.joinToString("\n"))
    } finally {
        pool.shutdownNow()
    }
}

private fun redIn(
    cell: XdgCell,
    scenario: suspend XdgWorld.(XdgCell) -> List<String>,
): String? {
    val world = XdgWorld(cell)
    var wrong = emptyList<String>()
    try {
        runTest(timeout = MANY_PASSES_LIMIT) { wrong = world.scenario(cell) }
    } catch (e: Exception) {
        wrong = listOf("threw $e")
    } finally {
        world.db.close()
    }
    return if (wrong.isEmpty()) null else "$cell: ${wrong.joinToString("; ")}"
}
