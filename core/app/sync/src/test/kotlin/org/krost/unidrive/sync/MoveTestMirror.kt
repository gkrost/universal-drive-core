package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.RemoteGather
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.io.path.isDirectory
import kotlin.io.path.readText
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.minutes

internal const val EMPTY_FOLDER = "<empty folder>"

/** For the tests that run a pass again for every step at which it can die: 4 s on a quiet machine, more than `runTest`'s minute on a slow runner (#1820). */
internal val MANY_PASSES_LIMIT = 10.minutes

internal fun cloudFile(
    path: String,
    content: String,
    id: String,
    version: Long = 0,
) = CloudItem(id, path.substringAfterLast('/'), path, content.length.toLong(), false, Instant.parse("2026-03-28T12:00:00Z").plusSeconds(version), null, "hash-$content", null)

internal fun cloudFolder(
    path: String,
    id: String,
) = CloudItem(id, path.substringAfterLast('/'), path, 0, true, null, null, null, null)

internal fun gone(vararg items: CloudItem) = items.map { it.copy(deleted = true) }

/** A mirror over a fake cloud, for the tests of local moves. [cloud] holds what the cloud has, path to content. */
internal class MoveTestMirror(
    val streaming: Boolean,
) : AutoCloseable {
    val root: Path = TestScratch.directory("local-moves")
    private val dbFile = TestScratch.directory("local-moves-db").resolve("state.db")
    val db = StateDatabase(dbFile).also { it.initialize() }
    val cloud = java.util.TreeMap<String, String>()
    val sent = mutableListOf<String>()

    /** Every upload the engine asked for, also one whose file was gone. */
    val tried = mutableListOf<String>()

    /** Of these, the ones that were to replace an item the cloud has, or had. */
    val replacing = mutableListOf<String>()
    val fetched = mutableListOf<String>()
    private var passes = 0
    private var held = emptyList<CloudItem>()

    var forceDelete = false
    var reason = SyncReason.MANUAL

    /** False: the provider says that its listing skipped a part of the cloud. */
    var listsAll = true

    /** True: every delta is the whole cloud, as with localfs. */
    var listsWhole = false
    var trashes = true
    var unreachable = emptySet<String>()
    var standing = emptyList<String>()

    /** Counts the renames on disk that go through the engine's one primitive for them; [onMove] may throw before or after one. */
    var onMove: (from: String, to: String, done: Boolean) -> Unit = { _, _, _ -> }

    /** The same for the deletes of what the cloud deleted, which then do not go to the trash. */
    var onDelete: ((path: String, done: Boolean) -> Unit)? = null

    // Stands in for a process that dies: an Error passes every `catch (e: Exception)` of the engine, and the open batch is lost.
    class ProcessDied : Error("simulated process death")

    private val placeholder =
        object : PlaceholderManager(root) {
            override fun moveLocal(
                source: Path,
                target: Path,
                replaceExisting: Boolean,
            ) {
                onMove(logical(source), logical(target), false)
                super.moveLocal(source, target, replaceExisting)
                onMove(logical(source), logical(target), true)
            }

            override fun deleteLocal(remotePath: String) {
                onDelete?.invoke(remotePath, false)
                super.deleteLocal(remotePath)
                onDelete?.invoke(remotePath, true)
            }
        }

    suspend fun pass(
        vararg pages: List<CloudItem>,
        direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
        reporter: ProgressReporter = ProgressReporter.Silent,
        scope: List<String> = emptyList(),
        exclude: List<String> = emptyList(),
        dryRun: Boolean = false,
        engine: SyncEngine.() -> Unit = {},
    ) {
        val state = if (dryRun) StateDatabase.snapshotOf(dbFile) else db
        val provider = FakeCloudProvider()
        cloud.forEach { (path, content) -> provider.files[path] = content.toByteArray() }
        val cursor = "cursor-${++passes}"
        provider.refuseUpload = { path, id, _ ->
            if (id != null) replacing += path
            false
        }
        provider.deltaComplete = listsAll
        provider.deltaFullListing = listsWhole
        provider.deltaUnreachableIds = unreachable
        provider.deltaItems = pages.flatMap { it }
        provider.deltaCursor = cursor
        if (pages.size > 1) provider.deltaPages = pages.mapIndexed { i, page -> page to if (i == pages.lastIndex) cursor else "$cursor-page-$i" }
        try {
            SyncEngine(
                provider = provider,
                db = state,
                syncRoot = root,
                conflictPolicy = ConflictPolicy.KEEP_BOTH,
                reporter = reporter,
                placeholder = placeholder,
                syncDirection = direction,
                streamingReconciliation = streaming,
                syncPaths = scope,
                standingScope = standing,
                excludePatterns = exclude,
                propagateDeletes = true,
                useTrash = trashes && onDelete == null,
            ).also(engine).syncOnce(dryRun = dryRun, forceDelete = forceDelete, reason = reason)
        } finally {
            if (dryRun) state.close()
            cloud.clear()
            provider.files.forEach { (path, content) -> cloud[path] = String(content) }
            tried += provider.uploadedPaths
            fetched += provider.downloadByIdCalls.map { it.second }
            sent += provider.uploadedPaths.filter { it in provider.files }.map { "up $it" } + provider.deletedPaths.map { "del $it" } +
                provider.movedPaths.map { "mv $it" } + provider.createdFolders.map { "mk $it" }
        }
    }

    /** The first sync: [items] arrive here. */
    suspend fun sync(items: List<CloudItem>) {
        hold(items)
        pass(items)
        assertEquals(emptyList(), sent, "the first sync sends nothing")
    }

    /** The merge of [delta] is committed, and the pass dies before its first action; with [rowsFollow] false, before the rows below a renamed folder follow it. */
    suspend fun passKilledAfterTheMerge(
        delta: List<CloudItem>,
        direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
        rowsFollow: Boolean = true,
        engine: SyncEngine.() -> Unit = {},
    ) {
        val dying =
            object : ProgressReporter by ProgressReporter.Silent {
                override fun onActionCount(
                    total: Int,
                    preFilterTotal: Int,
                    filterReason: String?,
                ) = throw ProcessDied()
            }
        try {
            pass(delta, direction = direction, reporter = dying) {
                engine()
                if (!rowsFollow) mirrorMerge.afterCommit = { if (this@MoveTestMirror.db.pendingLocalMarks().isNotEmpty()) throw ProcessDied() }
            }
        } catch (_: ProcessDied) {
            return
        }
        error("the pass did not die")
    }

    /** From now on the cloud holds [items] and nothing else. */
    fun hold(items: List<CloudItem>) {
        held = items.filterNot { it.deleted }
        cloud.clear()
        items.filter { !it.isFolder && !it.deleted }.forEach { cloud[it.path] = checkNotNull(it.hash).removePrefix("hash-") }
    }

    suspend fun quietPasses(count: Int = 10) = repeat(count) { nextPass(emptyList()) }

    /** After a delete the mirror could not place (#743) it asks for the whole cloud once, not for the [delta]. */
    suspend fun nextPass(delta: List<CloudItem>) = pass(if (listsWhole || db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY) == "true") listing() else delta)

    // What the cloud was given, and what the engine sent since: the fake makes an id of the path.
    private fun listing(): List<CloudItem> {
        val given = held.filter { it.isFolder || cloud[it.path] == checkNotNull(it.hash).removePrefix("hash-") }
        val paths = given.mapTo(HashSet()) { it.path }
        val sentSince = cloud.filterKeys { it !in paths }
        val folders = sentSince.keys.flatMap { ancestors(it) }.distinct().filter { it !in paths }
        return given + folders.map { cloudFolder(it, "id-$it") } + sentSince.map { (path, content) -> cloudFile(path, content, "id-$path") }
    }

    fun write(
        path: String,
        content: String,
    ) {
        val file = root.resolve(path.drop(1))
        Files.createDirectories(file.parent)
        Files.writeString(file, content)
        Files.setLastModifiedTime(file, FileTime.from(Instant.parse("2026-04-01T12:00:00Z")))
    }

    fun failMovesTo(target: String) {
        onMove = { _, to, done -> if (!done && to == target) throw IOException("busy") }
    }

    fun local(): Map<String, String> =
        Files.walk(root).use { w ->
            w.filter { it != root && !(it.isDirectory() && Files.newDirectoryStream(it).use { d -> d.iterator().hasNext() }) }.toList()
                .associate { stamp(logical(it)) to if (it.isDirectory()) EMPTY_FOLDER else it.readText() }
        }.toSortedMap()

    fun rows(): Map<String, String> =
        db.getAllEntries().associate { stamp(it.path) to stamp(it.remoteId ?: "not sent") + if (it.isHydrated || it.isFolder) "" else ", no content" }.toSortedMap()

    fun marks(): List<String> = db.pendingLocalMarks().map { (row, mark) -> "${row.path} <- $mark" }

    fun state() = "local=${local()} rows=${rows()} sent=${sent.map(::stamp)} marks=${marks()}"

    private fun logical(path: Path) = "/" + root.relativize(path).toString().replace('\\', '/')

    private fun stamp(path: String) = path.replace(Regex("""conflict-local-\d{8}T\d{6}"""), "conflict-local")

    override fun close() = db.close()
}

/** Runs [scenario] with the buffered and with the streaming gather and reports the failures of both. */
internal suspend fun withBothGathers(scenario: suspend MoveTestMirror.() -> Unit) {
    val failures =
        listOf(false, true).mapNotNull { streaming ->
            try {
                MoveTestMirror(streaming).use { it.scenario() }
                null
            } catch (e: AssertionError) {
                "${if (streaming) "STREAMED" else "BUFFERED"}: ${e.message}"
            }
        }
    if (failures.isNotEmpty()) throw AssertionError(failures.joinToString("\n"))
}

/** Ends as the cloud: [items] and nothing else are here, in sync under their ids; [sent] went to the cloud and no move is left open. */
internal fun MoveTestMirror.assertSettled(
    items: List<CloudItem>,
    sent: List<String> = emptyList(),
    extra: Map<String, String> = emptyMap(),
    contents: Map<String, String> = emptyMap(),
    ids: Map<String, String> = emptyMap(),
) {
    val live = items.filterNot { it.deleted }
    val local =
        live.filter { item -> !item.isFolder || (live.none { it.path.startsWith(item.path + "/") } && extra.keys.none { it.startsWith(item.path + "/") }) }
            .associate { it.path to if (it.isFolder) EMPTY_FOLDER else checkNotNull(it.hash).removePrefix("hash-") } + extra + contents
    val rows = live.associate { it.path to it.id } + extra.keys.associateWith { "id-$it" } + ids
    assertEquals("local=${local.toSortedMap()} rows=${rows.toSortedMap()} sent=$sent marks=[]", state())
}
