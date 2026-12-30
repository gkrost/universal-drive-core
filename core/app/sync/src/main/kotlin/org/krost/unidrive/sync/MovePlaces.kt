package org.krost.unidrive.sync

import org.krost.unidrive.FrozenNames
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncEntry
import java.security.MessageDigest
import java.util.TreeMap

/** An item whose bytes are [at] another path than its row; [fixed] when this pass must not touch it. */
internal class OpenMove(
    val row: SyncEntry,
    val mark: String,
    val markedAt: String,
    val fixed: Boolean,
) {
    var at = markedAt
    var done = false
    var gone = false
    var problem: Exception? = null
    val to get() = row.path
    val id get() = checkNotNull(row.remoteId)
    val isOpen get() = !fixed && !done && !gone
    val parkingLeaf by lazy { parkingLeafOf(id) }
    val isParked get() = at.substringAfterLast('/') == parkingLeaf
    val isLeftHere get() = fixed || isParked || PendingLocal.attempts(mark) > 0 || PendingLocal.isDelete(mark)
}

internal class MovePlaces(
    private val keyOf: (String) -> String,
) {
    private val byPlace = TreeMap<String, OpenMove>()
    private val targets = TreeMap<String, OpenMove>()

    fun reset(all: List<OpenMove>) {
        byPlace.clear()
        targets.clear()
        for (one in all) byPlace[keyOf(one.at)] = one
        for (one in all) if (!one.fixed) targets[keyOf(one.to)] = one
    }

    fun carrierOf(one: OpenMove): OpenMove? = ancestors(keyOf(one.at)).firstNotNullOfOrNull { byPlace[it] }

    fun blocksTargetOf(one: OpenMove): Boolean = (sequenceOf(one.to) + ancestors(one.to)).any { path -> byPlace[keyOf(path)].let { it != null && it !== one } }

    fun isInTheWay(one: OpenMove): Boolean {
        val place = keyOf(one.at)
        if (ancestors(place).any { it in targets || byPlace[it]?.let { above -> above.row.isFolder && !above.fixed } == true }) return true
        return targets[place].let { it != null && it !== one } || targets.ceilingKey("$place/")?.startsWith("$place/") == true
    }

    fun parkingFor(one: OpenMove): String = besides(ancestors(one.at).lastOrNull { keyOf(it) in targets } ?: one.at, one)

    fun parkingsOf(one: OpenMove): Sequence<String> = (sequenceOf(one.at) + ancestors(one.at)).map { besides(it, one) }

    fun relocate(
        one: OpenMove,
        to: String,
    ) {
        val from = one.at
        if (from == to) return
        byPlace.remove(keyOf(from), one)
        one.at = to
        byPlace[keyOf(to)] = one
        if (one.row.isFolder) carry(from, to)
    }

    fun finish(one: OpenMove) {
        leave(one)
        one.done = true
        if (one.row.isFolder) carry(one.at, one.to)
        one.at = one.to
    }

    fun giveUp(one: OpenMove) {
        leave(one)
        one.gone = true
    }

    private fun leave(one: OpenMove) {
        byPlace.remove(keyOf(one.at), one)
        targets.remove(keyOf(one.to), one)
    }

    private fun carry(
        from: String,
        to: String,
    ) {
        val below = keyOf(from) + "/"
        val carried = byPlace.subMap(below, below.dropLast(1) + "0").values.toList()
        carried.forEach { byPlace.remove(keyOf(it.at), it) }
        for (one in carried) {
            one.at = to + one.at.substring(from.length)
            byPlace[keyOf(one.at)] = one
        }
    }

    private fun besides(
        path: String,
        one: OpenMove,
    ): String = path.substringBeforeLast('/') + "/" + one.parkingLeaf
}

internal fun parkingLeafOf(id: String): String = FrozenNames.LOCAL_PARK_PREFIX + MessageDigest.getInstance("SHA-256").digest(id.toByteArray()).take(8).joinToString("") { "%02x".format(it) }

private val PARKED = Regex("(^|/)" + Regex.escape(FrozenNames.LOCAL_PARK_PREFIX) + "[0-9a-f]{16}(/|$)")

/** A name [LocalMoves] gives, or a path below one. It is never the user's name for anything: the scan and the watcher leave it alone. */
internal fun isParkedPath(path: String): Boolean = FrozenNames.LOCAL_PARK_PREFIX in path && PARKED.containsMatchIn(path)

internal fun depthOf(path: String): Int = path.count { it == '/' }
