package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.ignore.IgnoreSettings
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText

/** One computer and its cloud over several passes, for the one-way tests of #1777 and #1783. A file's id is its first path, its hash names its content. */
internal class OneWayMirror(private val streaming: Boolean, private val policy: ConflictPolicy) : AutoCloseable {
    class Pass(val sent: List<String>, val fetched: List<String>, val warnings: List<String>, val conflicts: Int, val failed: Int, val counts: Map<String, Int>)

    class How(val deletes: Boolean = false, val refresh: Boolean = false, val apply: Boolean = false, val dryRun: Boolean = false, val force: Boolean = false, val reason: SyncReason = SyncReason.MANUAL)

    private class Killed : Error("killed")

    val root: Path = TestScratch.directory("one-way")
    private val data = TestScratch.directory("one-way-data")
    val db = StateDatabase(data.resolve("state.db")).also { it.initialize() }
    /** A new one for every pass, as after a restart. */
    val log get() = ConflictLog(data.resolve("conflicts.jsonl"), data.resolve("backups"))
    val trash = TrashManager(root)
    val cloud = sortedMapOf<String, String>()
    var exclude = emptyList<String>()
    var maxAttempts = 8
    var ignore: IgnoreSettings? = null
    private var passes = 0

    fun edit(path: String, content: String, at: String = EDITED) {
        val file = root.resolve(path.removePrefix("/"))
        Files.createDirectories(file.parent)
        Files.writeString(file, content)
        Files.setLastModifiedTime(file, FileTime.from(Instant.parse(at)))
    }

    fun delete(path: String) {
        root.resolve(path.removePrefix("/")).toFile().deleteRecursively()
    }

    /** The files here by path; a conflict copy's time stamp reads "copy". */
    fun here(): Map<String, String> =
        Files.walk(root).use { w ->
            stamped(w.filter { it.isRegularFile() && TRASH !in it.toString() }.toList().associate { "/" + root.relativize(it).toString().replace('\\', '/') to it.readText() })
        }

    fun cloudFiles(): Map<String, String> = stamped(cloud)

    /** Copies made in different seconds would end up with one name: they are numbered, as copies of one second are. */
    private fun stamped(files: Map<String, String>): Map<String, String> {
        val result = sortedMapOf<String, String>()
        for ((path, content) in files.toSortedMap()) {
            val name = stamp(path)
            result[(sequenceOf(name) + generateSequence(2) { it + 1 }.map { "$name ($it)" }).first { it !in result }] = content
        }
        return result
    }

    suspend fun pass(
        direction: SyncDirection,
        vararg delta: CloudItem,
        how: How = How(),
        killedAt: String? = null,
        setUp: (FakeCloudProvider) -> Unit = {},
    ): Pass {
        val provider = FakeCloudProvider()
        for (item in delta) if (item.deleted) cloud.keys.removeIf { it == item.path } else if (!item.isFolder) cloud[item.path] = item.hash!!.removePrefix("hash-")
        cloud.forEach { (path, content) -> provider.files[path] = content.toByteArray() }
        // The live listing, which the engine asks before it removes a folder it emptied.
        cloud.keys.groupBy { it.substringBeforeLast('/') }.forEach { (dir, files) -> provider.childrenByParent[dir] = files.map { file(it, "?") } }
        provider.deltaItems = delta.toList()
        provider.deltaPages = listOf(delta.toList() to "cursor-${passes++}", emptyList<CloudItem>() to "cursor-${passes++}")
        setUp(provider)
        val warnings = ArrayList<String>()
        var result = Triple(0, 0, emptyMap<String, Int>())
        val reporter =
            object : ProgressReporter by ProgressReporter.Silent {
                override fun onWarning(message: String) { warnings += message }

                override fun onActionCount(total: Int, preFilterTotal: Int, filterReason: String?) { if (killedAt == PLAN) throw Killed() }

                override fun onSyncComplete(downloaded: Int, uploaded: Int, conflicts: Int, durationMs: Long, actionCounts: Map<String, Int>, failed: Int) { result = Triple(conflicts, failed, actionCounts) }
            }
        val engine =
            SyncEngine(
                provider = provider, db = if (how.dryRun) StateDatabase.snapshotOf(data.resolve("state.db")) else db, syncRoot = root, conflictPolicy = policy, reporter = reporter, conflictLog = log, trashManager = trash, excludePatterns = exclude,
                syncDirection = direction, propagateDeletes = how.deletes, streamingReconciliation = streaming, maxPendingAttempts = maxAttempts, mirrorIgnore = ignore,
            )
        if (killedAt == MERGE) engine.mirrorMerge.afterCommit = { throw Killed() }
        try {
            engine.syncOnce(dryRun = how.dryRun, forceDelete = how.force, reason = how.reason, skipTransfers = how.refresh, skipRemoteGather = how.apply)
        } catch (e: Killed) {
            check(killedAt != null) { e }
        }
        cloud.clear()
        provider.files.forEach { (path, bytes) -> cloud[path] = String(bytes) }
        provider.deletedPaths.forEach { path -> cloud.keys.removeIf { it == path || it.startsWith("$path/") } }
        val sent = provider.createdFolders.map { "mkdir $it" } + provider.uploadAttempts.map { "up $it" } + provider.deletedPaths.map { "del $it" } + provider.movedPaths.map { "mv $it" }
        return Pass(sent.map(::stamp), provider.downloadByIdCalls.map { it.second }, warnings, result.first, result.second, result.third)
    }

    private fun stamp(path: String) = path.replace(Regex("""conflict-local-\d{8}T\d{6}"""), "copy")

    override fun close() = db.close()

    companion object {
        const val EDITED = "2026-03-29T12:00:00Z"
        const val EDITED_LATER = "2026-05-29T12:00:00Z"
        const val MERGE = "after the merge"
        const val PLAN = "after the plan"
        private const val TRASH = ".unidrive-trash"
        val UP = SyncDirection.UPLOAD
        val DOWN = SyncDirection.DOWNLOAD
        val BOTH = SyncDirection.BIDIRECTIONAL

        /** [content] in the cloud, saved [minutes] after the first sync; local edits are a day later. */
        fun file(path: String, content: String, minutes: Long = 0, id: String = "id-$path") =
            CloudItem(id, path.substringAfterLast('/'), path, content.length.toLong(), false, Instant.parse("2026-03-28T12:00:00Z").plusSeconds(60 * minutes), null, "hash-$content", null)

        fun folder(path: String, minutes: Long = 0, id: String = "id-$path") =
            CloudItem(id, path.substringAfterLast('/'), path, 0, true, Instant.parse("2026-03-28T12:00:00Z").plusSeconds(60 * minutes), null, null, null)

        fun gone(item: CloudItem, minutes: Long? = null) = item.copy(deleted = true, modified = minutes?.let { file("/", "", it).modified })

        /** [steps] on a computer in sync with [before], once per policy, with the buffered and with the streaming listing. */
        fun each(
            vararg before: CloudItem,
            policies: List<ConflictPolicy> = listOf(ConflictPolicy.KEEP_BOTH),
            steps: suspend OneWayMirror.() -> Unit,
        ) = runTest {
            for (policy in policies) for (streaming in listOf(false, true)) {
                OneWayMirror(streaming, policy).use {
                    try {
                        if (before.isNotEmpty()) it.pass(BOTH, *before)
                        it.steps()
                    } catch (e: AssertionError) {
                        throw AssertionError("$policy, streaming=$streaming: ${e.message}", e)
                    }
                }
            }
        }
    }
}
