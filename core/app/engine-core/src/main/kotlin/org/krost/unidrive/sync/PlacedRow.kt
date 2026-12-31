package org.krost.unidrive.sync

/** A row below a top-level folder, by its place here and in the cloud. */
internal class PlacedRow(
    val path: String,
    val cloudPath: String,
    val isFolder: Boolean,
)

// Each is a range of idx_sync_entries_remote_path_set (or of the unique path index), never the whole table (#1835).
private const val OF_CLOUD_FOLDER_ELSEWHERE =
    "SELECT path, remote_path, is_folder FROM sync_entries WHERE status='EXISTS' AND remote_path IS NOT NULL " +
        "AND remote_path > ? AND remote_path < ? AND NOT (path > ? AND path < ?) AND pending_upload=0"
private const val BY_OWN_NAME =
    "SELECT path, path, is_folder FROM sync_entries WHERE status='EXISTS' AND path > ? AND path < ? AND remote_path IS NULL AND pending_upload=0"
private const val CLOUD_PATH_BELOW =
    "SELECT remote_path FROM sync_entries WHERE status='EXISTS' AND path > ? AND path < ? AND remote_path IS NOT NULL AND pending_upload=0 LIMIT 1"

/** The rows of what the cloud holds below its folder [cloud] that are not below the folder [local] here. */
internal fun StateDatabase.rowsOutside(
    cloud: String,
    local: String,
): List<PlacedRow> {
    val byCloudName = placedRows(OF_CLOUD_FOLDER_ELSEWHERE, "/$cloud/", "/${cloud}0", "/$local/", "/${local}0")
    return if (cloud == local) byCloudName else byCloudName + placedRows(BY_OWN_NAME, "/$cloud/", "/${cloud}0")
}

private fun StateDatabase.placedRows(
    sql: String,
    vararg bounds: String,
): List<PlacedRow> =
    readForReport("placedRows") { c ->
        c.prepareStatement(sql).use { stmt ->
            bounds.forEachIndexed { i, bound -> stmt.setString(i + 1, bound) }
            stmt.executeQuery().use { rs ->
                val rows = ArrayList<PlacedRow>()
                while (rs.next()) rows += PlacedRow(rs.getString(1), rs.getString(2), rs.getInt(3) == 1)
                rows
            }
        }
    }

/** The cloud folder the rows below the top-level folder [local] belong to, when they name one; null without such a row. */
internal fun StateDatabase.cloudTopBelow(local: String): String? =
    readForReport("cloudTopBelow") { c ->
        c.prepareStatement(CLOUD_PATH_BELOW).use { stmt ->
            stmt.setString(1, "/$local/")
            stmt.setString(2, "/${local}0")
            stmt.executeQuery().use { rs -> if (rs.next()) FolderPairs.topOf(rs.getString(1)) else null }
        }
    }
