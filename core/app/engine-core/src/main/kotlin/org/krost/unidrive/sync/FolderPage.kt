package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncEntry

// `+path` keeps the planner off the path index: in path order it would walk every subtree between two children.
internal const val FOLDER_PAGE_SQL = "${StateDatabase.DIRECT_CHILDREN_BY_PATH} AND +path > ? ORDER BY +path LIMIT ?"

/**
 * The first [atMost] rows of [StateDatabase.listDirectChildren] whose path sorts after [after] (null: from the start) in
 * String order, or null when the read cannot vouch for that order. SQLite sorts by code points, a String by UTF-16 units; the
 * two disagree only between a surrogate and a unit above the surrogates. So while neither the cursor nor a row read holds
 * a unit from U+D800 up in its name, these rows sort before every row left out in both orders (gkrost/universal-drive-core#1717).
 */
fun StateDatabase.directChildrenPage(
    parentPathRaw: String,
    after: String?,
    atMost: Int,
): List<SyncEntry>? {
    val base = PathNormalizer.nfc(parentPathRaw) + "/"
    if (after != null && !sortsAlike(after.removePrefix(base))) return null
    val rows =
        readForReport("directChildrenPage") { c ->
            c.cached(FOLDER_PAGE_SQL) { stmt ->
                stmt.setString(1, base)
                stmt.setString(2, after ?: base)
                stmt.setInt(3, atMost)
                stmt.executeQuery().use { rs -> buildList { while (rs.next()) add(rs.toSyncEntry()) } }
            }
        }
    return rows.takeIf { page -> page.all { sortsAlike(it.path.removePrefix(base)) } }
}

private fun sortsAlike(name: String): Boolean = name.all { it < Char.MIN_SURROGATE }
