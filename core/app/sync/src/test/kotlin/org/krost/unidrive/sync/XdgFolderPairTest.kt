package org.krost.unidrive.sync

import java.nio.file.Files
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.test.Test
import org.krost.unidrive.sync.model.ConflictPolicy

/**
 * #1835: Pictures and Bilder are two names of one user folder. Each scenario runs whole passes in every cell of
 * {folding, exact case} x {full listing, change feed} x {buffered, streaming} x {keep_both, last_writer_wins}, and a
 * failure names its cells.
 */
class XdgFolderPairTest {
    // Every state left behind, each in every cell of a folding provider (an exact one behaved alike in all of them). A file with no copy of its own in the cloud may be sent once, none else.
    private suspend fun fromEveryState(
        cell: XdgCell,
        mayDelete: Boolean = false,
        next: XdgWorld.(XdgStateOfMain) -> Int,
    ): List<String> =
        statesOfMain().flatMap { state ->
            val world = XdgWorld(cell)
            try {
                world.restore(state)
                val mayBeSent = world.next(state)
                val wrong = world.check(mayDelete = mayDelete, sendsAtMost = mayBeSent)
                if (wrong.isEmpty()) emptyList() else listOf("[${state.name}: ${wrong.joinToString("; ")}]")
            } finally {
                world.db.close()
            }
        }

    // The files that have no copy of their own in the cloud: those without a row or never synced over it, and those whose row names a cloud path
    // that another file here, without a row, has a better claim to.
    private fun XdgStateOfMain.toSend(): Int {
        val unknown = here.keys.map { "/$it" }.filter { h -> rows.none { it.path == h && it.id.isNotEmpty() && it.hydrated } }.toSet()
        return unknown.size + rows.count { it.remote != null && it.remote != it.path && it.remote in unknown }
    }

    private val adoptedHere = mapOf("/Bilder/cloud.jpg" to "in-the-cloud", "/Bilder/local.jpg" to "added-in-Bilder")
    private val adoptedThere = mapOf("/Pictures/cloud.jpg" to "in-the-cloud", "/Pictures/local.jpg" to "added-in-Bilder")

    // Bilder here, Pictures in the cloud, before the first sync.
    private fun XdgWorld.onlyBilderHere() {
        there("Pictures/cloud.jpg", "in-the-cloud")
        here("Bilder/local.jpg", "added-in-Bilder")
    }

    private val twoFolders = mapOf("/Pictures/cloud.jpg" to "in-the-cloud", "/Bilder/cloud.jpg" to "added-in-Bilder")

    // The issue's steps: the cloud's Pictures is synced, then a Bilder folder with a file of the same name is made.
    private suspend fun XdgWorld.bilderBesidePictures() {
        there("Pictures/cloud.jpg", "in-the-cloud")
        passes(2)
        here("Bilder/cloud.jpg", "added-in-Bilder")
    }

    @Test
    fun `only the localised folder here - it stands for the cloud's folder`() =
        inEveryCell {
            onlyBilderHere()
            check(adoptedHere, adoptedThere)
        }

    @Test
    fun `only the localised folder here - later changes on both sides stay in it`() =
        inEveryCell {
            onlyBilderHere()
            passes(2)
            there("Pictures/later.jpg", "later-in-the-cloud")
            here("Bilder/new/more.jpg", "more-in-a-new-folder")
            check(
                adoptedHere + mapOf("/Bilder/later.jpg" to "later-in-the-cloud", "/Bilder/new/more.jpg" to "more-in-a-new-folder"),
                adoptedThere + mapOf("/Pictures/later.jpg" to "later-in-the-cloud", "/Pictures/new/more.jpg" to "more-in-a-new-folder"),
            )
        }

    @Test
    fun `both folders here at the first sync - two folders`() =
        inEveryCell {
            there("Pictures/cloud.jpg", "in-the-cloud")
            here("Pictures/mine.jpg", "added-in-Pictures")
            here("Bilder/cloud.jpg", "added-in-Bilder")
            (twoFolders + ("/Pictures/mine.jpg" to "added-in-Pictures")).let { check(it, it) }
        }

    @Test
    fun `the localised folder appears later - two folders`() =
        inEveryCell {
            bilderBesidePictures()
            check(twoFolders, twoFolders)
        }

    @Test
    fun `an empty folder of the cloud's name appears beside the pair - the pair stays`() =
        inEveryCell {
            onlyBilderHere()
            passes(2)
            Files.createDirectories(root.resolve("Pictures"))
            there("Pictures/later.jpg", "later-in-the-cloud")
            check(
                adoptedHere + mapOf("/Bilder/later.jpg" to "later-in-the-cloud", "/Pictures" to null),
                adoptedThere + ("/Pictures/later.jpg" to "later-in-the-cloud"),
            )
        }

    @Test
    fun `a file in a folder of the cloud's name beside the pair - it waits here and the cloud's file stays`() =
        inEveryCell {
            onlyBilderHere()
            passes(2)
            here("Pictures/cloud.jpg", "added-in-Pictures")
            check(adoptedHere + ("/Pictures/cloud.jpg" to "added-in-Pictures"), adoptedThere)
        }

    @Test
    fun `the cloud's folder is deleted here - the localised folder does not take its place`() =
        inEveryCell {
            bilderBesidePictures()
            passes(XDG_SETTLE)
            removeHere("Pictures")
            forget("in-the-cloud")
            mapOf("/Bilder/cloud.jpg" to "added-in-Bilder").let { check(it, it, mayDelete = true) }
        }

    @Test
    fun `the localised folder is deleted here - the cloud's folder stays`() =
        inEveryCell {
            bilderBesidePictures()
            passes(XDG_SETTLE)
            removeHere("Bilder")
            forget("added-in-Bilder")
            mapOf("/Pictures/cloud.jpg" to "in-the-cloud").let { check(it, it, mayDelete = true) }
        }

    // The delete and the new folder fall into one pass.
    @Test
    fun `the cloud's folder is deleted here as the localised one appears - it is not its new place`() =
        inEveryCell {
            there("Pictures/cloud.jpg", "in-the-cloud")
            passes(2)
            removeHere("Pictures")
            here("Bilder/cloud.jpg", "added-in-Bilder")
            forget("in-the-cloud")
            mapOf("/Bilder/cloud.jpg" to "added-in-Bilder").let { check(it, it, mayDelete = true) }
        }

    @Test
    fun `the cloud's folder is renamed here to the localised name - the cloud follows`() =
        inEveryCell {
            there("Pictures/cloud.jpg", "in-the-cloud")
            passes(2)
            renameHere("Pictures", "Bilder")
            mapOf("/Bilder/cloud.jpg" to "in-the-cloud").let { check(it, it, mayDelete = true) }
        }

    @Test
    fun `the pair's folder is renamed here to the cloud's name - nothing moves in the cloud`() =
        inEveryCell {
            onlyBilderHere()
            passes(2)
            renameHere("Bilder", "Pictures")
            check(adoptedThere, adoptedThere)
        }

    @Test
    fun `the cloud has both folders - two folders`() =
        inEveryCell {
            there("Pictures/cloud.jpg", "in-the-cloud")
            there("Bilder/other.jpg", "in-the-cloud's-Bilder")
            here("Bilder/local.jpg", "added-in-Bilder")
            mapOf("/Pictures/cloud.jpg" to "in-the-cloud", "/Bilder/other.jpg" to "in-the-cloud's-Bilder", "/Bilder/local.jpg" to "added-in-Bilder")
                .let { check(it, it) }
        }

    @Test
    fun `the cloud gets a folder of the localised name beside the pair - nothing is lost or mixed`() =
        inEveryCell {
            onlyBilderHere()
            passes(2)
            there("Bilder/cloud.jpg", "in-the-cloud's-Bilder")
            check(there = adoptedThere + ("/Bilder/cloud.jpg" to "in-the-cloud's-Bilder"))
        }

    @Test
    fun `the cloud renames the pair's folder - the folder here follows`() =
        inEveryCell {
            onlyBilderHere()
            passes(2)
            cloud.rename("/Pictures", "/Holiday")
            mapOf("/Holiday/cloud.jpg" to "in-the-cloud", "/Holiday/local.jpg" to "added-in-Bilder").let { check(it, it) }
        }

    @Test
    fun `the cloud deletes the pair's folder - an unsent edit here survives`() =
        inEveryCell {
            onlyBilderHere()
            passes(2)
            cloud.drop("/Pictures")
            here("Bilder/local.jpg", "edited-before-the-delete-was-seen")
            // last_writer_wins compares the edit with the cloud file's time: written microseconds apart, either can be the newer one.
            Files.setLastModifiedTime(root.resolve("Bilder/local.jpg"), FileTime.from(Instant.now().plusSeconds(1)))
            forget("in-the-cloud")
            forget("added-in-Bilder")
            check()
        }

    @Test
    fun `unsent edits in both folders - each goes to its own`() =
        inEveryCell {
            bilderBesidePictures()
            passes(XDG_SETTLE)
            here("Pictures/cloud.jpg", "edited-in-Pictures")
            here("Bilder/cloud.jpg", "edited-in-Bilder-too")
            forget("in-the-cloud")
            forget("added-in-Bilder")
            mapOf("/Pictures/cloud.jpg" to "edited-in-Pictures", "/Bilder/cloud.jpg" to "edited-in-Bilder-too").let { check(it, it) }
        }

    @Test
    fun `an upload into the localised folder fails once - the next pass sends it to the same place`() =
        inEveryCell {
            onlyBilderHere()
            cloud.failUploads = 1
            passes(1)
            check(adoptedHere, adoptedThere)
        }

    @Test
    fun `the cloud's folder is excluded - the localised folder does not send into it`() =
        inEveryCell {
            onlyBilderHere()
            excluded = listOf("/Pictures", "/Pictures/**")
            check(mapOf("/Bilder/local.jpg" to "added-in-Bilder"), mapOf("/Pictures/cloud.jpg" to "in-the-cloud", "/Bilder/local.jpg" to "added-in-Bilder"))
        }

    @Test
    fun `a sync scope names the localised folder - it does not reach outside the scope`() =
        inEveryCell {
            onlyBilderHere()
            scope = listOf("/Bilder")
            check(mapOf("/Bilder/local.jpg" to "added-in-Bilder"), mapOf("/Pictures/cloud.jpg" to "in-the-cloud", "/Bilder/local.jpg" to "added-in-Bilder"))
        }

    @Test
    fun `the cloud spells its folder in small letters - the files go into that folder`() =
        inEveryCell {
            there("pictures/cloud.jpg", "in-the-cloud")
            here("Bilder/local.jpg", "added-in-Bilder")
            check(adoptedHere, mapOf("/pictures/cloud.jpg" to "in-the-cloud", "/pictures/local.jpg" to "added-in-Bilder"))
        }

    @Test
    fun `state left by the engine before - it settles, nothing deleted, lost or sent again`() =
        inEveryCell(listOf(true), sideBySide = true) { cell -> fromEveryState(cell) { it.toSend() } }

    @Test
    fun `state left by the engine before, with unsent edits everywhere - no edit is lost`() =
        inEveryCell(listOf(true), sideBySide = true) { cell ->
            fromEveryState(cell) { state ->
                // The edited version replaces the content it was made from.
                state.here.keys.forEach { edit(it) }
                state.here.values.forEach { forget(it) }
                state.cloud.forEach { (_, content) -> content?.let { forget(it) } }
                state.here.size + state.toSend()
            }
        }

    @Test
    fun `state left by the engine before, then the cloud's folder is deleted here - what Bilder holds stays`() =
        inEveryCell(listOf(true), sideBySide = true) { cell ->
            fromEveryState(cell, mayDelete = true) { state ->
                if (state.here.keys.any { it.startsWith("Pictures/") }) removeHere("Pictures")
                val kept = state.here.filterKeys { it.startsWith("Bilder/") }.values
                (state.here.values + state.cloud.mapNotNull { it.second }).filter { it !in kept }.forEach { forget(it) }
                Int.MAX_VALUE
            }
        }

    // The upload and the conflict's download ran at the same time: whichever came first decided whether the cloud's version survived.
    @Test
    fun `state left by the engine before, two files here for one cloud file in a subfolder - none is sent over the cloud's`() =
        inEveryCell(listOf(true), sideBySide = true) { cell ->
            statesOfMain().filter { "in a subfolder" in it.name }.flatMap { state ->
                val world = XdgWorld(cell)
                try {
                    world.restore(state)
                    val held = world.cloud.nodes.filter { !it.folder }.map { it.path }
                    val over = java.util.concurrent.CopyOnWriteArrayList<String>()
                    world.cloud.onRequest = { request -> held.filterTo(over) { request == "upload $it id=null" } }
                    world.passes(XDG_SETTLE)
                    if (over.isEmpty()) emptyList() else listOf("[${state.name}: sent over $over]")
                } finally {
                    world.db.close()
                }
            }
        }
}
