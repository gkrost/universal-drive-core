package org.krost.unidrive.internxt

import org.krost.unidrive.CloudItem
import org.krost.unidrive.internxt.model.InternxtFolder

/**
 * Which items belong to a backup device. The desktop app backs folders up into a tree per device: a folder with no parent
 * in the backups bucket. The account-wide listings return everything below it, never the folder itself. [devices] are
 * the folders `GET /backup/deviceAsFolder` lists that the folder metas confirm as tree tops, so a listed folder the drive
 * root reaches stays the drive's. Other trees of their own (photos, unknown) are not backup trees.
 */
internal class BackupTrees(
    private val devices: Set<String>,
    private val folderMap: Map<String, InternxtFolder>,
    private val rootUuid: String,
) {
        /** The device folder itself included; null for any other item. */
    fun deviceOf(item: CloudItem): String? =
        when {
            devices.isEmpty() -> null
            item.id in devices -> item.id
            else -> treeTopOf(item.parentId, folderMap, rootUuid, devices)
        }

        /** Marks the items of a device's tree as [CloudItem.backup]. */
    fun mark(items: List<CloudItem>): List<CloudItem> = items.map { if (deviceOf(it) != null) it.copy(backup = true) else it }
}
