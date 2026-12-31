package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import java.util.TreeMap
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.fail

/** Random renames, swaps, edits, creates and deletes in a small tree, told in one delta. The seeds are fixed, and a failure names the seed and the delta. */
class LocalMoveRandomTest {
    private data class Node(
        val id: String,
        val parent: String?,
        val name: String,
        val folder: Boolean,
        val content: String,
        val version: Long,
    )

    private class Tree(
        val nodes: MutableMap<String, Node> = TreeMap(),
    ) {
        fun path(node: Node): String = (node.parent?.let { path(nodes.getValue(it)) } ?: "") + "/" + node.name

        fun isBelow(
            id: String,
            node: Node,
        ): Boolean = generateSequence(node.parent) { nodes[it]?.parent }.any { it == id }

        fun isFree(
            parent: String?,
            name: String,
        ) = nodes.values.none { it.parent == parent && it.name == name }

        fun item(node: Node): CloudItem = if (node.folder) cloudFolder(path(node), node.id) else cloudFile(path(node), node.content, node.id, node.version)

        fun items() = nodes.values.map(::item).sortedBy { it.path }
    }

    /** [firstId] matters: the engine breaks ties by id. */
    private inner class Case(
        val seed: Int,
        private var firstId: Int = seed * 100,
        foldersOnly: Boolean = seed % 2 == 0,
        private val uniqueContents: Boolean = false,
    ) {
        val random = Random(seed)
        val before = Tree().also { tree -> repeat(4 + random.nextInt(6)) { create(tree) } }
        val after = Tree(TreeMap(before.nodes)).also { tree -> repeat(1 + random.nextInt(5)) { change(tree) } }
        private val changedOnly = random.nextBoolean()
        val killed = random.nextInt(3) == 0 && after.nodes.values.none { it.folder && it.id !in before.nodes }
        val streaming = random.nextInt(3) == 0
        val delta: List<CloudItem>

        init {
            val told = after.nodes.values.filter { node -> before.nodes[node.id].let { old -> old == null || (if (changedOnly) old != node else before.item(old) != after.item(node)) } }.map(after::item)
            val deleted = before.nodes.values.filter { it.id !in after.nodes && (!foldersOnly || it.parent == null || it.parent in after.nodes) }.map(before::item)
            val all = told + gone(*deleted.toTypedArray())
            delta = if (random.nextBoolean()) all.shuffled(random) else all.sortedBy { it.path }
        }

        /** #1793 is about a name that changes between file and folder without a rename. */
        val changesKind = before.items().associateBy { it.path }.let { old -> after.items().any { item -> item.id !in before.nodes && old[item.path]?.let { it.id !in after.nodes && it.isFolder != item.isFolder } == true } }

        private fun create(tree: Tree) {
            val parent = (tree.nodes.values.filter { it.folder }.map { it.id } + null).random(random)
            val name = NAMES.random(random)
            if (!tree.isFree(parent, name)) return
            val id = "I${firstId++}"
            tree.nodes[id] = Node(id, parent, name, random.nextInt(5) < 2, content(id), random.nextLong(3) * 60)
        }

        private fun change(tree: Tree) {
            val node = tree.nodes.values.randomOrNull(random)
            when (random.nextInt(10)) {
                0, 1 -> create(tree)
                2 -> if (node != null) tree.nodes.keys.removeAll(tree.nodes.values.filter { it.id == node.id || tree.isBelow(node.id, it) }.map { it.id }.toSet())
                3 -> if (node != null && !node.folder) tree.nodes[node.id] = node.copy(content = content(node.id + "v"), version = node.version + 60)
                4, 5 -> swap(tree, node, tree.nodes.values.randomOrNull(random) ?: return)
                else -> if (node != null) move(tree, node)
            }
        }

        private fun content(unique: String) = CONTENTS.random(random).let { if (uniqueContents) it + unique else it }

        private fun swap(
            tree: Tree,
            a: Node?,
            b: Node,
        ) {
            if (a == null || a.id == b.id) return
            if (tree.isBelow(a.id, b) || tree.isBelow(b.id, a)) return
            tree.nodes[a.id] = a.copy(parent = b.parent, name = b.name)
            tree.nodes[b.id] = b.copy(parent = a.parent, name = a.name)
        }

        private fun move(
            tree: Tree,
            node: Node,
        ) {
            val parent = (tree.nodes.values.filter { it.folder && it.id != node.id && !tree.isBelow(node.id, it) }.map { it.id } + null).random(random)
            val name = NAMES.random(random)
            if (tree.isFree(parent, name)) tree.nodes[node.id] = node.copy(parent = parent, name = name)
        }

        override fun toString() = "seed $seed streaming=$streaming killed=$killed\n  before=${before.items().map(::shown)}\n  delta=${delta.map(::shown)}"
    }

    private fun shown(item: CloudItem) = (if (item.deleted) "DEL " else "") + item.path + ":" + item.id + ":" + (item.hash ?: "folder")

    private fun check(
        cases: List<Case>,
        scenario: suspend MoveTestMirror.(Case) -> Unit,
    ) = runTest {
        for (case in cases) {
            if (case.changesKind) continue
            try {
                MoveTestMirror(case.streaming).use { it.scenario(case) }
            } catch (_: SafeguardTrippedException) {
                continue
            } catch (e: Exception) {
                fail("$case\n  $e", e)
            } catch (e: AssertionError) {
                fail("$case\n  ${e.message}", e)
            }
        }
    }

    private suspend fun MoveTestMirror.follow(case: Case) {
        sync(case.before.items())
        hold(case.after.items())
        if (case.killed) {
            var left = 1 + case.random.nextInt(4)
            val done = case.random.nextBoolean()
            onMove = { _, _, d -> if (d == done && --left == 0) throw MoveTestMirror.ProcessDied() }
        }
        try {
            pass(case.delta)
        } catch (_: MoveTestMirror.ProcessDied) {
            onMove = { _, _, _ -> }
            pass(case.delta)
        }
        onMove = { _, _, _ -> }
        quietPasses(3)
        assertSettled(case.after.items())
    }

    @Test
    fun `random deltas end as in the cloud`() = check((1..COUNT).map { Case(it) }) { follow(it) }

    @Test
    fun `random deltas that lost a delete to a live item at its path end as in the cloud`() =
        check(LOST_DELETES.flatMap { (seed, firstId) -> listOf(false, true).map { Case(seed, firstId, foldersOnly = it) } }) { follow(it) }

    /** What an incomplete listing did not show may leave a conflict copy, and nothing else. */
    @Test
    fun `random deltas that an incomplete listing shows in part delete nothing the cloud has and end as in the cloud after the next complete one`() =
        check((1..COUNT).map { Case(it, uniqueContents = true) }) { case ->
            sync(case.before.items())
            hold(case.after.items())
            listsAll = false
            val part = case.delta.filter { case.random.nextInt(3) > 0 }
            if (case.killed) passKilledAfterTheMerge(part)
            pass(part)
            val unchanged = case.after.nodes.values.filter { !it.folder && case.before.nodes[it.id]?.content == it.content }.map { it.content }
            assertEquals(emptySet(), unchanged.toSet() - local().values.toSet(), "deleted here: ${state()}")
            listsAll = true
            pass(case.after.items())
            quietPasses(3)
            val files = case.after.items().filterNot { it.isFolder }.associate { it.path to it.hash?.removePrefix("hash-") }
            assertEquals(files, local().filter { (path, content) -> content != EMPTY_FOLDER && "conflict-local" !in path }, state())
            assertEquals(emptyList(), sent.filterNot { it.startsWith("up ") && "conflict-local" in it }, state())
            assertEquals(emptyList(), marks())
        }

    private companion object {
        val NAMES = listOf("a", "b", "c")
        val CONTENTS = listOf("x", "yy", "zz", "www")
        const val COUNT = 120

        /** #1794: found by a run over 4,000 seeds. */
        val LOST_DELETES = mapOf(1204 to 5113, 2453 to 10388, 3169 to 13378)
    }
}
