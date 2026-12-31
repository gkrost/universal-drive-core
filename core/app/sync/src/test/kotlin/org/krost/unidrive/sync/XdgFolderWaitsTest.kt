package org.krost.unidrive.sync

import java.nio.file.Files
import java.time.Instant
import kotlin.test.Test
import org.krost.unidrive.sync.ignore.IgnoreSettings
import org.krost.unidrive.sync.model.SyncEntry

/** #1835: an existing pair, a folder that waits beside it, passes that cannot do everything, and passes that are killed. */
class XdgFolderWaitsTest {
    private class Killed : Error("killed")

    private fun <T> MutableList<String>.expect(
        what: String,
        expected: T,
        actual: T,
    ) {
        if (expected != actual) this += "$what: $actual instead of $expected"
    }

    // The rows every version left for a user with only one of the two folders, in every listing mode and direction.
    private fun XdgWorld.pairOfBefore(
        local: String = "Bilder",
        inCloud: String = "Pictures",
        withFolderRow: Boolean = true,
    ) {
        there("$inCloud/cloud.jpg", "in-the-cloud")
        there("$inCloud/sub/deep.jpg", "deep-in-the-cloud")
        for (node in cloud.nodes) {
            val path = "/$local" + node.path.removePrefix("/$inCloud")
            val file = root.resolve(path.drop(1))
            if (node.folder) Files.createDirectories(file) else here(path.drop(1), String(node.bytes))
            if (node.path == "/$inCloud" && !withFolderRow) continue
            db.upsertEntry(
                SyncEntry(
                    path = path,
                    remotePath = node.path,
                    remoteId = node.id,
                    remoteHash = null,
                    remoteSize = node.bytes.size.toLong(),
                    remoteModified = node.written,
                    localMtime = Files.getLastModifiedTime(file).toMillis(),
                    localSize = node.bytes.size.toLong(),
                    isFolder = node.folder,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = Instant.now(),
                ),
            )
        }
        db.setSyncState("delta_cursor", cloud.log.size.toString())
    }

    // A pair of this version, settled.
    private suspend fun XdgWorld.pair() {
        there("Pictures/cloud.jpg", "in-the-cloud")
        here("Bilder/local.jpg", "added-in-Bilder")
        passes(2)
        cloud.calls.clear()
        cloud.sent.clear()
    }

    private val pairHere = mapOf("/Bilder/cloud.jpg" to "in-the-cloud", "/Bilder/local.jpg" to "added-in-Bilder")
    private val pairThere = mapOf("/Pictures/cloud.jpg" to "in-the-cloud", "/Pictures/local.jpg" to "added-in-Bilder")
    private val waitingFile = "/Pictures/cloud.jpg" to "added-in-Pictures"

    private suspend fun XdgWorld.pairWithWaiting() {
        pair()
        here("Pictures/cloud.jpg", "added-in-Pictures")
    }

    // ---- a pair from before ----

    @Test
    fun `a pair from before goes on - no listing, no request to change anything, no warning`() {
        for ((local, inCloud) in listOf("Bilder" to "Pictures", "Öffentlich" to "Public")) {
            for (way in SyncDirection.entries) {
                inEveryCell { cell ->
                    direction = way
                    pairOfBefore(local, inCloud)
                    val before = treeHere() to cloud.tree()
                    passes(3)
                    buildList {
                        expect("$local, $way: requests", emptyList(), cloud.calls.toList())
                        expect("$local, $way: root listings", 0, cloud.rootListings)
                        if (!cell.full) expect("$local, $way: listings from the start", 0, cloud.fullListings)
                        expect("$local, $way: warnings", emptyList(), warnings.toList())
                        expect("$local, $way: trees", before, treeHere() to cloud.tree())
                    }
                }
            }
        }
    }

    @Test
    fun `a pair from before keeps taking changes of both sides`() {
        for ((local, inCloud) in listOf("Bilder" to "Pictures", "Öffentlich" to "Public")) {
            inEveryCell {
                pairOfBefore(local, inCloud)
                there("$inCloud/later.jpg", "later-in-the-cloud")
                here("$local/new.jpg", "new-here")
                val all = mapOf("cloud.jpg" to "in-the-cloud", "sub/deep.jpg" to "deep-in-the-cloud", "later.jpg" to "later-in-the-cloud", "new.jpg" to "new-here")
                check(all.mapKeys { "/$local/${it.key}" }, all.mapKeys { "/$inCloud/${it.key}" })
            }
        }
    }

    @Test
    fun `file rows without the folder's own row are a pair - one root listing finds the folder, nothing is sent`() {
        for ((local, inCloud) in listOf("Bilder" to "Pictures", "Öffentlich" to "Public")) {
            inEveryCell {
                pairOfBefore(local, inCloud, withFolderRow = false)
                val before = treeHere() to cloud.tree()
                passes(3)
                buildList {
                    expect("requests", emptyList(), cloud.calls.toList())
                    expect("root listings", 1, cloud.rootListings)
                    expect("trees", before, treeHere() to cloud.tree())
                    expect("folder row", "/$inCloud", db.getEntry("/$local")?.remotePath)
                }
            }
        }
    }

    @Test
    fun `the cloud's Public is not taken for a folder here by its name - a private file is not sent there`() =
        inEveryCell {
            there("Public/cloud.txt", "shared")
            here("Öffentlich/private.txt", "private")
            here("Zzyzx/private.txt", "private too")
            userDirs = mapOf("XDG_PUBLICSHARE_DIR" to "Zzyzx")
            mapOf("/Public/cloud.txt" to "shared", "/Öffentlich/private.txt" to "private", "/Zzyzx/private.txt" to "private too").let { check(it, it) }
        }

    @Test
    fun `a name this desktop gives the folder is taken like one of the table`() =
        inEveryCell {
            there("Pictures/cloud.jpg", "in-the-cloud")
            here("Kuvat/local.jpg", "added-here")
            userDirs = mapOf("XDG_PICTURES_DIR" to "Kuvat")
            check(
                mapOf("/Kuvat/cloud.jpg" to "in-the-cloud", "/Kuvat/local.jpg" to "added-here"),
                mapOf("/Pictures/cloud.jpg" to "in-the-cloud", "/Pictures/local.jpg" to "added-here"),
            )
        }

    // ---- the folder that waits ----

    @Test
    fun `a folder that waits is left alone by one-way passes too`() {
        for (way in SyncDirection.entries) {
            inEveryCell {
                pairWithWaiting()
                direction = way
                check(pairHere + waitingFile, pairThere) + buildList { expect("rows of the waiting folder", emptyList(), db.getEntriesByPrefix("/Pictures").map { it.path }) }
            }
        }
    }

    @Test
    fun `a sync path into the waiting folder or into the pair loses no edit`() {
        for (path in listOf("/Pictures", "/Bilder")) {
            inEveryCell {
                pairWithWaiting()
                here("Bilder/cloud.jpg", "edited here, not sent yet")
                there("Pictures/local.jpg", "edited in the cloud meanwhile")
                forget("in-the-cloud")
                forget("added-in-Bilder")
                scope = listOf(path)
                passes(3)
                val left = (treeHere().values + cloud.tree().values).toSet()
                buildList {
                    for (content in listOf("edited here, not sent yet", "edited in the cloud meanwhile", "added-in-Pictures")) if (content !in left) add("$path: lost $content")
                    expect("$path: the waiting file", "added-in-Pictures", treeHere()["/Pictures/cloud.jpg"])
                    expect("$path: deletes", emptyList(), cloud.calls.filter { it.startsWith("DELETE") })
                }
            }
        }
    }

    @Test
    fun `a sync path means the folder here - into the waiting folder it changes nothing in the pair, into the pair it does`() {
        for ((path, arrives) in listOf("/Pictures" to false, "/Bilder" to true)) {
            inEveryCell {
                pairWithWaiting()
                there("Pictures/later.jpg", "later-in-the-cloud")
                scope = listOf(path)
                passes(3)
                buildList { expect("$path: the new file is here", arrives, "/Bilder/later.jpg" in treeHere()) }
            }
        }
    }

    @Test
    fun `files that wait count for no safeguard`() =
        inEveryCell {
            pair()
            repeat(30) { here("Pictures/$it.jpg", "waiting $it") }
            unguarded = false
            repeat(3) { engine().syncOnce(reason = SyncReason.WATCH_POLL) }
            buildList {
                expect("requests", emptyList(), cloud.calls.toList())
                expect("warnings", 1, warnings.size)
            }
        }

    @Test
    fun `the pair's folder is deleted here while the other waits - that delete goes up, then the other is synced`() =
        inEveryCell {
            pairWithWaiting()
            removeHere("Bilder")
            forget("in-the-cloud")
            forget("added-in-Bilder")
            mapOf(waitingFile).let { check(it, it, mayDelete = true) }
        }

    @Test
    fun `the pair's folder is deleted in the cloud while the other waits - the other is synced`() =
        inEveryCell {
            pairWithWaiting()
            cloud.drop("/Pictures")
            forget("in-the-cloud")
            forget("added-in-Bilder")
            mapOf(waitingFile).let { check(it, it) }
        }

    @Test
    fun `a file moved into the waiting folder is not deleted in the cloud`() =
        inEveryCell {
            pair()
            Files.createDirectories(root.resolve("Pictures"))
            renameHere("Bilder/cloud.jpg", "Pictures/cloud.jpg")
            check(mapOf("/Bilder/local.jpg" to "added-in-Bilder", "/Pictures/cloud.jpg" to "in-the-cloud"), pairThere)
        }

    @Test
    fun `the waiting folder is merged into the pair - its files are sent`() =
        inEveryCell {
            pair()
            here("Pictures/mine.jpg", "added-in-Pictures")
            passes(2)
            renameHere("Pictures/mine.jpg", "Bilder/mine.jpg")
            removeHere("Pictures")
            check(pairHere + ("/Bilder/mine.jpg" to "added-in-Pictures"), pairThere + ("/Pictures/mine.jpg" to "added-in-Pictures"))
        }

    @Test
    fun `the waiting folder gets another name - it is synced under it`() =
        inEveryCell {
            pairWithWaiting()
            passes(2)
            renameHere("Pictures", "Old pictures")
            val moved = "/Old pictures/cloud.jpg" to "added-in-Pictures"
            check(pairHere + moved, pairThere + moved)
        }

    @Test
    fun `the user is told once of a folder that waits, and again when one waits anew`() =
        inEveryCell {
            pair()
            Files.createDirectories(root.resolve("Pictures"))
            passes(2)
            val empty = warnings.size
            here("Pictures/cloud.jpg", "added-in-Pictures")
            passes(3)
            val first = warnings.size
            val listed = db.waitingFolders()
            removeHere("Pictures")
            forget("added-in-Pictures")
            passes(2)
            val gone = db.waitingFolders()
            here("Pictures/again.jpg", "added-again")
            passes(3)
            buildList {
                expect("warnings for an empty folder", 0, empty)
                expect("warnings in three passes", 1, first)
                expect("listed", listOf(WaitingFolder("Pictures", "Bilder")), listed)
                expect("listed after it was resolved", emptyList(), gone)
                expect("warnings after it came back", 2, warnings.size)
            }
        }

    // ---- the folder here gets the cloud's name ----

    @Test
    fun `a copy in the waiting folder is no rename - what is still here is not deleted in the cloud`() =
        inEveryCell {
            pair()
            here("Bilder/third.jpg", "third")
            passes(1)
            Files.createDirectories(root.resolve("Pictures"))
            Files.copy(root.resolve("Bilder/cloud.jpg"), root.resolve("Pictures/cloud.jpg"), java.nio.file.StandardCopyOption.COPY_ATTRIBUTES)
            removeHere("Bilder")
            forget("added-in-Bilder")
            forget("third")
            val left = mapOf("/Pictures/cloud.jpg" to "in-the-cloud")
            check(left, left, mayDelete = true) + buildList { expect("sent", emptyList(), cloud.sent.filter { it == "in-the-cloud" }) }
        }

    @Test
    fun `renamed with most files edited since - the edits are sent and nothing is deleted in the cloud`() =
        inEveryCell {
            pair()
            here("Bilder/third.jpg", "third")
            passes(1)
            renameHere("Bilder", "Pictures")
            here("Pictures/cloud.jpg", "edited after the rename")
            here("Pictures/local.jpg", "edited after the rename too")
            listOf("in-the-cloud", "added-in-Bilder").forEach { forget(it) }
            val all = mapOf("/Pictures/cloud.jpg" to "edited after the rename", "/Pictures/local.jpg" to "edited after the rename too", "/Pictures/third.jpg" to "third")
            check(all, all, sendsAtMost = 4)
        }

    // ---- a cloud folder with the name of the pair's folder here ----

    @Test
    fun `a cloud folder with the pair's name here arrives beside it and stays in step`() =
        inEveryCell {
            pair()
            there("Bilder/cloud.jpg", "in-the-cloud's-Bilder")
            passes(2)
            here("Bilder (cloud)/mine.jpg", "added-there")
            there("Bilder/later.jpg", "later-in-the-cloud's-Bilder")
            val other = mapOf("cloud.jpg" to "in-the-cloud's-Bilder", "mine.jpg" to "added-there", "later.jpg" to "later-in-the-cloud's-Bilder")
            check(pairHere + other.mapKeys { "/Bilder (cloud)/${it.key}" }, pairThere + other.mapKeys { "/Bilder/${it.key}" })
        }

    @Test
    fun `the folder beside the pair is not made by a dry run, an upload-only or a scoped pass, nor where it is excluded`() {
        val passes: Map<String, suspend XdgWorld.() -> Unit> =
            mapOf(
                "dry run" to { StateDatabase.snapshotOf(dbFile).let { copy -> engine(copy).syncOnce(dryRun = true).also { copy.close() } } },
                "upload-only" to { direction = SyncDirection.UPLOAD; passes(3) },
                "scoped" to { scope = listOf("/Work"); here("Work/a.txt", "work"); passes(3) },
                "excluded" to { excluded = listOf("/Bilder", "/Bilder/**"); passes(3) },
            )
        for ((name, run) in passes) {
            inEveryCell {
                pair()
                there("Bilder/cloud.jpg", "in-the-cloud's-Bilder")
                run()
                buildList {
                    if (Files.exists(root.resolve("Bilder (cloud)"))) add("$name made the folder")
                    expect("$name: the pair", pairHere, treeHere().filterKeys { it.startsWith("/Bilder/") })
                }
            }
        }
    }

    // ---- passes that are killed ----

    @Test
    fun `killed in any request, the next passes lose nothing and settle - old state`() =
        inEveryCell(listOf(true), sideBySide = true) { cell ->
            val interesting = statesOfMain().filter { "subfolder" !in it.name && Regex("pass [1247]$").containsMatchIn(it.name) && "upload" !in it.name && "download" !in it.name }
            interesting.flatMap { state ->
                killedAnywhere(cell) {
                    restore(state)
                    state.here.keys.forEach { edit(it) }
                    (state.here.values + state.cloud.mapNotNull { it.second }).forEach { forget(it) }
                }.map { "[${state.name}: $it]" }
            }
        }

    @Test
    fun `killed in any request, the next passes lose nothing and settle - first contact and a folder beside the pair`() =
        inEveryCell(listOf(true)) { cell ->
            killedAnywhere(cell) {
                there("Pictures/cloud.jpg", "in-the-cloud")
                here("Bilder/local.jpg", "added-in-Bilder")
            } +
                killedAnywhere(cell) {
                    pairOfBefore()
                    there("Bilder/cloud.jpg", "in-the-cloud's-Bilder")
                    here("Pictures/cloud.jpg", "added-in-Pictures")
                }
        }

    // Kills the first pass in its first request, then in its second, and so on; the passes after it have to make up for it.
    private suspend fun killedAnywhere(
        cell: XdgCell,
        start: XdgWorld.() -> Unit,
    ): List<String> {
        val wrong = mutableListOf<String>()
        var request = 0
        while (true) {
            val world = XdgWorld(cell)
            world.start()
            val killed = world.killedIn(request)
            val found = if (killed) world.check(sendsAtMost = Int.MAX_VALUE) else emptyList()
            world.db.close()
            if (!killed) return wrong
            if (found.isNotEmpty()) wrong += "killed in request $request: $found"
            request++
        }
    }

    private suspend fun XdgWorld.killedIn(request: Int): Boolean {
        var seen = 0
        cloud.onRequest = { if (seen++ == request) throw Killed() }
        val killed = runCatching { passes(1) }.exceptionOrNull()
        cloud.onRequest = {}
        if (killed != null && killed !is Killed) throw killed
        return killed != null
    }

    // ---- the repair of old state ----

    private fun XdgWorld.stage() = db.getSyncState("folder_pair_repair")

    private fun XdgWorld.oldState() = restore(statesOfMain().first { it.name == "feed, buffered, bidirectional, Bilder made after the first sync, pass 3" })

    @Test
    fun `the repair lists the drive once and is over`() =
        inEveryCell { cell ->
            oldState()
            passes(4)
            buildList {
                if (!cell.full) expect("listings from the start", 1, cloud.fullListings)
                expect("stage", "done", stage())
            }
        }

    @Test
    fun `a one-way, a scoped and an incomplete pass leave the repair open, a dry run writes nothing`() {
        val passes: Map<String, suspend XdgWorld.() -> Unit> =
            mapOf(
                "upload-only" to { direction = SyncDirection.UPLOAD; passes(2) },
                "download-only" to { direction = SyncDirection.DOWNLOAD; passes(2) },
                "scoped" to { scope = listOf("/Pictures"); passes(2) },
                "incomplete" to { cloud.incomplete = true; passes(1) },
                "refresh" to { engine().syncOnce(skipTransfers = true) },
                "apply" to { engine().syncOnce(skipRemoteGather = true) },
            )
        for ((name, run) in passes) {
            inEveryCell {
                oldState()
                run()
                val left = (treeHere().values + cloud.tree().values).toSet()
                buildList {
                    if (stage() !in setOf("listing", "listed")) add("$name: stage ${stage()}")
                    for (content in listOf("in-the-cloud", "added-in-Bilder")) if (content !in left) add("$name: lost $content")
                }
            }
        }
        inEveryCell {
            oldState()
            val before = Triple(treeHere(), rows(), stage())
            StateDatabase.snapshotOf(dbFile).let { copy -> engine(copy).syncOnce(dryRun = true).also { copy.close() } }
            buildList {
                expect("after the dry run", before, Triple(treeHere(), rows(), stage()))
                expect("requests", emptyList(), cloud.calls.toList())
            }
        }
    }

    @Test
    fun `a one-way pass before the repair is over loses nothing`() {
        for (way in listOf(SyncDirection.UPLOAD, SyncDirection.DOWNLOAD)) {
            inEveryCell(listOf(true), sideBySide = true) { cell ->
                statesOfMain().filter { "subfolder" !in it.name }.flatMap { state ->
                    val world = XdgWorld(cell)
                    try {
                        world.restore(state)
                        world.direction = way
                        world.passes(3)
                        world.direction = SyncDirection.BIDIRECTIONAL
                        world.check(sendsAtMost = Int.MAX_VALUE).map { "[$way, ${state.name}: $it]" }
                    } finally {
                        world.db.close()
                    }
                }
            }
        }
    }

    // ---- providers and feeds ----

    @Test
    fun `a provider that cannot list its root is asked for the names one by one`() =
        inEveryCell {
            cloud.rootUnlisted = true
            there("Pictures/cloud.jpg", "in-the-cloud")
            here("Bilder/local.jpg", "added-in-Bilder")
            check(pairHere, pairThere)
        }

    @Test
    fun `the cloud does not answer - the pass fails and the next one decides, nothing is guessed`() =
        inEveryCell {
            there("Pictures/cloud.jpg", "in-the-cloud")
            here("Bilder/local.jpg", "added-in-Bilder")
            cloud.onRequest = { if (it == "list /" || it.startsWith("look at")) throw java.io.IOException("no answer") }
            repeat(2) { runCatching { passes(1) } }
            val calls = cloud.calls.toList()
            cloud.onRequest = {}
            check(pairHere, pairThere) + buildList { expect("requests while the cloud did not answer", emptyList(), calls) }
        }

    @Test
    fun `pages with one item each, the folder after its files`() =
        inEveryCell {
            cloud.pageSize = 1
            there("Pictures/cloud.jpg", "in-the-cloud")
            here("Bilder/local.jpg", "added-in-Bilder")
            passes(2)
            there("Bilder/cloud.jpg", "in-the-cloud's-Bilder")
            there("Pictures/later.jpg", "later")
            check(
                pairHere + mapOf("/Bilder/later.jpg" to "later", "/Bilder (cloud)/cloud.jpg" to "in-the-cloud's-Bilder"),
                pairThere + mapOf("/Pictures/later.jpg" to "later", "/Bilder/cloud.jpg" to "in-the-cloud's-Bilder"),
            )
        }

    @Test
    fun `a feed names the renamed folder alone`() =
        inEveryCell {
            cloud.renamesFolderAlone = true
            pair()
            cloud.rename("/Pictures", "/Holiday")
            pairThere.mapKeys { it.key.replace("/Pictures", "/Holiday") }.let { check(it, it) }
        }

    @Test
    fun `the cloud renames its folder to the name it has here - the pair ends without a transfer`() =
        inEveryCell {
            pair()
            cloud.rename("/Pictures", "/Bilder")
            check(pairHere, pairHere) + buildList { expect("sent", emptyList(), cloud.sent.toList()) }
        }

    @Test
    fun `the cloud's folder has a decomposed name - it is taken and its files arrive`() =
        inEveryCell {
            val decomposed = java.text.Normalizer.normalize("Imágenes", java.text.Normalizer.Form.NFD)
            there("$decomposed/cloud.jpg", "in-the-cloud")
            Files.createDirectories(root.resolve("Bilder"))
            check(mapOf("/Bilder/cloud.jpg" to "in-the-cloud"), mapOf("/$decomposed/cloud.jpg" to "in-the-cloud"))
        }

    @Test
    fun `one engine over many passes sees each change of the folders`() =
        inEveryCell {
            there("Pictures/cloud.jpg", "in-the-cloud")
            here("Bilder/local.jpg", "added-in-Bilder")
            val engine = engine()
            suspend fun pass() = repeat(3) { engine.syncOnce(reason = SyncReason.WATCH_POLL) }
            buildList {
                pass()
                expect("pair", pairHere to pairThere, treeHere() to cloud.tree())
                here("Pictures/cloud.jpg", "added-in-Pictures")
                pass()
                expect("waiting", pairHere + waitingFile to pairThere, treeHere() to cloud.tree())
                removeHere("Pictures")
                pass()
                expect("waiting folder gone", emptyList(), db.waitingFolders())
                renameHere("Bilder", "Pictures")
                pass()
                expect("renamed", pairThere to pairThere, treeHere() to cloud.tree())
                here("Bilder/new.jpg", "a folder of its own")
                pass()
                val own = "/Bilder/new.jpg" to "a folder of its own"
                expect("two folders", pairThere + own to pairThere + own, treeHere() to cloud.tree())
                expect("deletes", emptyList(), cloud.calls.filter { it.startsWith("DELETE") })
            }
        }

    @Test
    fun `a rule file in the cloud's folder lands in the pair's folder and acts there`() =
        inEveryCell {
            ignore = IgnoreSettings()
            there("Pictures/.unidrive.ignore", "*.tmp\n")
            there("Pictures/cloud.jpg", "in-the-cloud")
            here("Bilder/junk.tmp", "junk")
            val rules = "/.unidrive.ignore" to "*.tmp\n"
            check(
                mapOf("/Bilder/cloud.jpg" to "in-the-cloud", "/Bilder/junk.tmp" to "junk", "/Bilder" + rules.first to rules.second),
                mapOf("/Pictures/cloud.jpg" to "in-the-cloud", "/Pictures" + rules.first to rules.second),
            )
        }
}
