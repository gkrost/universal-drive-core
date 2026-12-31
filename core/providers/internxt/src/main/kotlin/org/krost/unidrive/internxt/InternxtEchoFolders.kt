package org.krost.unidrive.internxt

import org.krost.unidrive.CloudItem
import org.krost.unidrive.internxt.InternxtProvider.Companion.folderToCloudItem
import org.krost.unidrive.internxt.InternxtProvider.Companion.isLive
import org.krost.unidrive.internxt.model.InternxtFolder
import org.krost.unidrive.internxt.model.tryParseInternxtInstant
import java.text.Normalizer

// A poll rewinds its cursor, which rests on the newest `updatedAt`, so the newest folder was delivered again by every
// later poll, with a trash-check request. An echo is live, last changed no later than the stored cursor, and tracked by
// state.db as this very folder (name, parent, modification time, not trashed); any difference is a change. A row past
// the cursor is new, so the trash check still sees every row once.
internal fun echoedFolders(
    folders: Collection<InternxtFolder>,
    cursor: String,
    rootUuid: String,
    mnemonic: String?,
    tracked: ((String) -> CloudItem?)?,
): Set<String> {
    if (tracked == null) return emptySet()
    val seen = tryParseInternxtInstant(cursor) ?: return emptySet()
    return folders
        .filter { folder ->
            val updatedAt = tryParseInternxtInstant(folder.updatedAt)
            updatedAt != null && !updatedAt.isAfter(seen) && folder.isLive() &&
                tracked(folder.uuid)?.let { holds(it, folder, rootUuid, mnemonic) } == true
        }.mapTo(HashSet()) { it.uuid }
}

private fun holds(
    row: CloudItem,
    folder: InternxtFolder,
    rootUuid: String,
    mnemonic: String?,
): Boolean =
    folderToCloudItem(folder, "/", mnemonic).let { incoming ->
        row.isFolder && !row.trashed && !row.deleted &&
            row.parentId.takeIf { it != rootUuid } == folder.parentUuid.takeIf { it != rootUuid } &&
            Normalizer.normalize(row.name, Normalizer.Form.NFC) == Normalizer.normalize(incoming.name, Normalizer.Form.NFC) &&
            // The engine compares and stores the modification time in milliseconds; a late touch inside the rewind window
            // changes only this, and the row the engine holds would stay behind it.
            row.modified?.toEpochMilli() == incoming.modified?.toEpochMilli()
    }
