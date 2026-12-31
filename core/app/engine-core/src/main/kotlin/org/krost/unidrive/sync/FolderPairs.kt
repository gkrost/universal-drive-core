package org.krost.unidrive.sync

import org.krost.unidrive.engine.DuplicateNames
import org.krost.unidrive.sync.model.SyncEntry

/**
 * #1835: which top-level folder here stands for which one in the cloud, where the two names differ (Bilder here, Pictures
 * in the cloud). The row of a cloud folder says it: the row is at the folder's name here and keeps the cloud's name in
 * `remote_path`. A remote id has one row, so a cloud folder has one place here. Everything that maps a name asks this.
 *
 * [cloudOf]: local name to cloud name. [elsewhere]: rows an earlier version left below another folder than the one that
 * stands for theirs, cloud path to local path; they stay where they are, and so does what is new below such a folder.
 */
class FolderPairs(
    val cloudOf: Map<String, String>,
    private val elsewhere: Map<String, String> = emptyMap(),
    private val foldersElsewhere: Set<String> = emptySet(),
) {
    val localOf: Map<String, String> = cloudOf.entries.associate { (local, cloud) -> cloud to local }

    private val elsewhereHere: Map<String, String> = elsewhere.entries.associate { (cloud, local) -> local to cloud }
    private val foldersElsewhereHere: Set<String> = foldersElsewhere.mapTo(HashSet()) { elsewhere.getValue(it) }

    val isEmpty: Boolean get() = cloudOf.isEmpty() && elsewhere.isEmpty()

    fun toCloud(path: String): String =
        elsewhereHere[path] ?: belowMoved(path, foldersElsewhereHere) { elsewhereHere.getValue(it) } ?: withTop(path, cloudOf)

    fun toLocal(cloudPath: String): String =
        elsewhere[cloudPath] ?: belowMoved(cloudPath, foldersElsewhere) { elsewhere.getValue(it) } ?: withTop(cloudPath, localOf)

    /** The cloud path of [path] when it lies in a folder that could not get its own name here: what excludes that name excludes it. */
    fun nameTakenHere(path: String): String? = cloudOf[topOf(path)]?.takeIf { it in cloudOf }?.let { toCloud(path) }

    /** The local path of the row that stands for [cloudPath], if that is not where a new item of that path would go. */
    fun rowElsewhere(cloudPath: String): String? = elsewhere[cloudPath]

    /** Whether the cloud's folder [cloudPath] holds an item whose row is outside of [localPath]. */
    fun holdsForeign(
        cloudPath: String,
        localPath: String,
    ): Boolean = elsewhere.any { (cloud, local) -> cloud.startsWith("$cloudPath/") && !local.startsWith("$localPath/") }

    private fun belowMoved(
        path: String,
        folders: Set<String>,
        placeOf: (String) -> String,
    ): String? {
        if (folders.isEmpty()) return null
        var above = path.substringBeforeLast('/')
        while (above.isNotEmpty()) {
            if (above in folders) return placeOf(above) + path.substring(above.length)
            above = above.substringBeforeLast('/')
        }
        return null
    }

    companion object {
        val NONE = FolderPairs(emptyMap())

        /** The pairs [topRows] record. [here]: the names a cloud folder without a place of its own must not take. */
        fun of(
            topRows: List<SyncEntry>,
            here: Set<String> = emptySet(),
        ): FolderPairs {
            val rows = topRows.filter { it.isFolder && it.remoteId != null }
            val pairs = rows.filter(::isPair).associateTo(LinkedHashMap()) { topOf(it.path) to topOf(it.remotePath!!) }
            if (pairs.isEmpty()) return NONE
            // A cloud folder with the name of a pair's folder here has no row yet: this is where it will go.
            val placed = rows.mapTo(HashSet()) { topOf(it.remotePath ?: it.path) }
            val taken = here + topRows.map { topOf(it.path) }
            for (name in pairs.keys.toList()) if (name !in placed) pairs[freeName(name) { it in taken }] = name
            return FolderPairs(pairs)
        }

        private fun isPair(row: SyncEntry): Boolean {
            val cloud = PathNormalizer.nfc(row.remotePath ?: return false)
            if (cloud == row.path || cloud.lastIndexOf('/') != 0 || DuplicateNames.keyOf(row.path, cloud) != null) return false
            return userFolderOf(topOf(cloud)) != null || isBeside(topOf(row.path), topOf(cloud))
        }

        private fun freeName(
            name: String,
            isTaken: (String) -> Boolean,
        ): String = generateSequence(1) { it + 1 }.map { if (it == 1) "$name (cloud)" else "$name (cloud $it)" }.first { !isTaken(it) }

        /** Whether [local] is the name a cloud folder got here because a pair's folder has its own. */
        internal fun isBeside(
            local: String,
            cloud: String,
        ): Boolean = local.startsWith("$cloud (cloud") && local.endsWith(")")

        internal fun topOf(path: String): String = path.removePrefix("/").substringBefore('/')

        private fun withTop(
            path: String,
            names: Map<String, String>,
        ): String {
            val top = topOf(path)
            return names[top]?.let { "/" + it + path.substring(1 + top.length) } ?: path
        }
    }
}

/** The names of the user folder (pictures, documents, ...) that [name] is one of, in any language the table knows. */
internal fun userFolderOf(name: String): Set<String>? = XDG_ALIAS_GROUPS.firstOrNull { it.holdsName(name) }

internal fun Set<String>.holdsName(name: String): Boolean = any { it.equals(name, ignoreCase = true) }

/** The pairs of a host that takes no part in forming them (a mount): what the rows say, a folder's own or else those below it. */
fun StateDatabase.folderPairs(): FolderPairs {
    val rows = listDirectChildren("")
    val placed = rows.filter { it.isFolder && it.remoteId != null }.mapTo(HashSet()) { FolderPairs.topOf(it.remotePath ?: it.path) }
    val byRowsBelow =
        XDG_ALIAS_GROUPS.flatMap { names ->
            names
                .filter { local -> rows.none { it.path == "/$local" } }
                .mapNotNull { local -> cloudTopBelow(local)?.takeIf { it != local && it !in placed && names.holdsName(it) }?.let { local to it } }
        }.distinctBy { (_, cloud) -> cloud }
    return FolderPairs(FolderPairs.of(rows).cloudOf + byRowsBelow)
}
