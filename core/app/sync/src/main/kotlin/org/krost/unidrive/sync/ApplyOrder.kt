package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncAction

internal fun sortReconcileActions(actions: List<SyncAction>): List<SyncAction> {
    // gkrost/unidrive-cli#723: a file replaced by a folder is a delete and a create at one path; the delete runs first.
    val foldersCreated = actions.filterIsInstance<SyncAction.CreateRemoteFolder>().mapTo(HashSet()) { it.path }
    val sorted = actions.sortedWith(
        compareBy(
            { if (it is SyncAction.DeleteRemote && it.path in foldersCreated) -1 else actionPriority(it) },
            // archive#421: moves and deletes share a priority, and the depth key below is negative for a
            // delete and positive for everything else, so every delete used to sort ahead of every
            // move. A folder delete trashes the folder with whatever is still inside it, so a folder
            // renamed d1 -> d2 (mkdir d2, del d1, move d1/x -> d2/x) lost the files its own moves
            // still had to take out of d1 ("Folder not found: d1"), on every later sync too. Put all
            // moves first; the deletes then run deepest first, children before their parent folder.
            { if (it is SyncAction.DeleteLocal || it is SyncAction.DeleteRemote) 1 else 0 },
            {
                if (it is SyncAction.DeleteLocal || it is SyncAction.DeleteRemote) {
                    -it.path.count { c ->
                        c == '/'
                    }
                } else {
                    it.path.count { c -> c == '/' }
                }
            },
            { it.path },
        ),
    )
    return createsAfterFolderMoves(sorted)
}

/** #1758: a folder's local move needs its target free, so the folder creates below that target wait for it. */
private fun createsAfterFolderMoves(sorted: List<SyncAction>): List<SyncAction> {
    val moveTo = sorted.filterIsInstance<SyncAction.MoveLocal>().filter { it.remoteItem.isFolder }.associateBy { it.path }
    if (moveTo.isEmpty()) return sorted

    // The deepest target above a create is the last of them to be moved.
    fun targetAbove(action: SyncAction): String? {
        if (action !is SyncAction.CreatePlaceholder || !action.remoteItem.isFolder) return null
        return generateSequence(parentPath(action.path)) { parentPath(it) }.takeWhile { it.isNotEmpty() }.firstOrNull { it in moveTo }
    }
    val byTarget = sorted.groupBy(::targetAbove)
    return byTarget[null].orEmpty().flatMap { action ->
        if (moveTo[action.path] === action) listOf(action) + byTarget[action.path].orEmpty() else listOf(action)
    }
}

private fun actionPriority(action: SyncAction): Int =
    when (action) {
        is SyncAction.CreatePlaceholder -> if (action.remoteItem.isFolder) 0 else 2
        is SyncAction.CreateRemoteFolder -> 0
        is SyncAction.UpdatePlaceholder -> 2
        is SyncAction.TouchMetadata -> 2
        is SyncAction.DownloadContent -> 2
        is SyncAction.Upload -> 2
        is SyncAction.DeleteLocal -> 1
        is SyncAction.DeleteRemote -> 1
        is SyncAction.MoveRemote -> 1
        is SyncAction.MoveLocal -> 1
        is SyncAction.Conflict -> 3
        is SyncAction.RemoveEntry -> 4
    }

/**
 * Orders the apply-phase action list so parent-folder dependencies are respected:
 * a `CreateRemoteFolder` runs after the action that makes its parent path exist, and a
 * `MoveRemote` runs after its source path and its destination parent both exist. Without
 * this, the reconciler's discovery order can emit `mkdir-remote /A/B/C` before `mkdir-remote
 * /A/B`, or `mkdir-remote /Pictures/Scans` before `move /bob/Pictures -> /Pictures` —
 * both fail on the provider with "parent not found" / 409.
 */
fun topologicalApplyOrder(actions: List<SyncAction>): List<SyncAction> {
    // Only CreateRemoteFolder / MoveRemote affect the remote folder structure; everything else
    // keeps its absolute position. We reorder the structural actions among themselves (in
    // dependency order) and drop them back into the slots they originally occupied.
    val slots = actions.indices.filter { actions[it].isStructural() }
    if (slots.size < 2) return actions

    val structural = slots.map { actions[it] }

    // producer[path] = index (into `structural`) of the action that makes `path` exist.
    val producer = HashMap<String, Int>()
    structural.forEachIndexed { i, a ->
        val produced =
            when (a) {
                is SyncAction.CreateRemoteFolder -> normalizeTrackedPath(a.path)
                is SyncAction.MoveRemote -> normalizeTrackedPath(a.path)
                else -> null
            }
        if (produced != null) producer.putIfAbsent(produced, i)
    }

    // The in-batch producer that makes `required` exist: its exact producer, OR — failing that —
    // the closest ANCESTOR produced by a MoveRemote. A move relocates its whole subtree, so
    // `MoveRemote(/old/A -> /A)` makes not just /A but /A/B, /A/B/C, … available; a deep
    // `CreateRemoteFolder(/A/B/C)` whose immediate parent /A/B has no direct producer must still
    // depend on that move. A CreateRemoteFolder ancestor does NOT cover descendants (mkdir /A
    // creates only /A), so only MoveRemote ancestors satisfy a non-exact path.
    fun producerFor(required: String): Int? {
        producer[required]?.let { return it }
        var anc = parentPath(required)
        while (anc.isNotEmpty()) {
            val p = producer[anc]
            if (p != null && structural[p] is SyncAction.MoveRemote) return p
            anc = parentPath(anc)
        }
        return null
    }

    // prerequisites[i] = structural actions that must run before i (its parent / move source).
    val indegree = IntArray(structural.size)
    val dependents = Array(structural.size) { mutableListOf<Int>() }
    structural.forEachIndexed { i, a ->
        val required =
            when (a) {
                is SyncAction.CreateRemoteFolder -> listOf(parentPath(a.path))
                is SyncAction.MoveRemote -> listOf(normalizeTrackedPath(a.fromPath), parentPath(a.path))
                else -> emptyList()
            }
        for (req in required) {
            val p = producerFor(req) ?: continue // req is pre-existing on the remote — no in-batch edge
            if (p != i) {
                dependents[p].add(i)
                indegree[i]++
            }
        }
    }

    // Kahn's algorithm with a stable ready-set ordered by original index, so an unconstrained
    // list comes back unchanged and ties stay deterministic.
    val ready = sortedSetOf<Int>().apply { (0 until structural.size).filter { indegree[it] == 0 }.forEach { add(it) } }
    val order = ArrayList<Int>(structural.size)
    while (ready.isNotEmpty()) {
        val n = ready.first()
        ready.remove(n)
        order.add(n)
        for (d in dependents[n]) {
            if (--indegree[d] == 0) ready.add(d)
        }
    }
    // Defensive: a cycle (not expected for tree paths) leaves nodes unplaced — append them in
    // original order rather than dropping or crashing.
    if (order.size < structural.size) {
        (0 until structural.size).filter { it !in order }.forEach { order.add(it) }
    }

    val result = actions.toMutableList()
    order.forEachIndexed { k, structuralIdx -> result[slots[k]] = structural[structuralIdx] }
    return result
}

/**
 * Splits a list of `CreateRemoteFolder` actions into depth-ordered batches so the apply phase can
 * create independent folders concurrently without violating the parent-before-child invariant.
 *
 * A folder's parent always has a strictly shorter path (one fewer segment) than the folder itself,
 * so two folders at the same depth can never be parent/child of each other and are always safe to
 * create concurrently. Batches are emitted in ascending depth: every folder in batch N has its
 * in-batch parent (if any) created by an earlier batch. Callers MUST fully drain batch N (await all
 * creates) before starting batch N+1; that barrier is what preserves parent→child.
 *
 * Order within a batch follows the input order so behaviour stays deterministic.
 */
fun createFolderBatches(creates: List<SyncAction.CreateRemoteFolder>): List<List<SyncAction.CreateRemoteFolder>> {
    if (creates.isEmpty()) return emptyList()
    val byDepth = sortedMapOf<Int, MutableList<SyncAction.CreateRemoteFolder>>()
    for (c in creates) {
        byDepth.getOrPut(pathDepth(c.path)) { mutableListOf() }.add(c)
    }
    return byDepth.values.map { it.toList() }
}

private fun pathDepth(p: String): Int {
    val n = normalizeTrackedPath(p)
    if (n.length <= 1) return 0
    return n.count { it == '/' }
}

private fun SyncAction.isStructural(): Boolean =
    this is SyncAction.CreateRemoteFolder || this is SyncAction.MoveRemote

internal fun normalizeTrackedPath(p: String): String {
    val s = if (p.startsWith("/")) p else "/$p"
    return if (s.length > 1) s.trimEnd('/') else s
}

private fun parentPath(p: String): String {
    val n = normalizeTrackedPath(p)
    val idx = n.lastIndexOf('/')
    return if (idx <= 0) "" else n.substring(0, idx)
}
