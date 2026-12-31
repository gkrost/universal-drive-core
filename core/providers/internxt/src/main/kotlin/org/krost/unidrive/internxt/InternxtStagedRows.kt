package org.krost.unidrive.internxt

import kotlinx.serialization.Serializable
import org.krost.unidrive.CloudItem
import org.krost.unidrive.internxt.model.InternxtFile
import org.krost.unidrive.internxt.model.InternxtFolder
import org.krost.unidrive.internxt.model.InternxtJson

// The version token is built from the server's modification time string, which a staged row does not keep (an Instant,
// whose toString() drops a zero fraction), so a resumed file got a token no listing gives and its first edit conflicted.
// So file rows carry the raw string as the suffix of their tag: empty means the server sent none; a row without such a
// tag has only its Instant.

/** The prefix of the tag of a file row staged by the offset listing. */
internal const val OFFSET_FILE_PREFIX: String = "offset-listing|"

/** The listing's [prefix] and the time string as sent. */
internal fun stagedFileTag(
    prefix: String,
    file: InternxtFile,
): String = prefix + file.modificationTime.orEmpty()

/** "" when the server sent none, null when the row carries no time. */
internal fun stagedModificationTime(hash: String?): String? {
    if (hash == null) return null
    val prefix = listOf(TREE_FILE_PREFIX, CURSOR_FILE_PREFIX, OFFSET_FILE_PREFIX).firstOrNull { hash.startsWith(it) } ?: return null
    return hash.removePrefix(prefix)
}

// A gather that hands its files over from the staging reads them back from their rows, which lack the creation time, the
// plain name of a legacy row and the root parent. So its file rows carry the trimmed file in the version column, with
// the fileId (contentId), bucket, encryptVersion and updatedAt. The payload names its gather (the start instant, kept by
// a resume), so rows of an abandoned listing are not taken. Older payloads read the newer fields as null.

@Serializable
internal class StagedFilePayload(
    val gather: String,
    val file: InternxtFile,
)

/** The payload of the staged row of [file] for the gather [gather]. */
internal fun stagedFilePayload(
    gather: String,
    file: InternxtFile,
): String =
    InternxtJson.encodeToString(
        StagedFilePayload.serializer(),
        StagedFilePayload(
            gather,
            InternxtFile(
                uuid = file.uuid,
                fileId = file.fileId,
                name = file.name,
                plainName = file.plainName,
                type = file.type,
                size = file.size,
                bucket = file.bucket,
                encryptVersion = file.encryptVersion,
                folderUuid = file.folderUuid,
                creationTime = file.creationTime,
                modificationTime = file.modificationTime,
                updatedAt = file.updatedAt,
            ),
        ),
    )

/** Null for a row without one. */
internal fun stagedFilePayloadOf(row: CloudItem): StagedFilePayload? {
    val raw = row.version ?: return null
    return try {
        InternxtJson.decodeFromString(StagedFilePayload.serializer(), raw)
    } catch (_: IllegalArgumentException) {
        null
    }
}

// Other file rows are rebuilt from the row alone and carry only the fileId in that column: without it the item had a
// null contentId and a rename read as new bytes. The whole file would multiply the staging of a large account.

internal const val STAGED_FILE_ID_PREFIX: String = "file-id|"

/** The version column of a row without a payload. */
internal fun stagedFileId(file: InternxtFile): String? = file.fileId?.takeIf { it.isNotBlank() }?.let { STAGED_FILE_ID_PREFIX + it }

/** From the fileId or the payload, null when the row names none. */
internal fun stagedFileIdOf(row: CloudItem): String? {
    val raw = row.version ?: return null
    if (raw.startsWith(STAGED_FILE_ID_PREFIX)) return raw.removePrefix(STAGED_FILE_ID_PREFIX).takeIf { it.isNotBlank() }
    return stagedFilePayloadOf(row)?.file?.fileId?.takeIf { it.isNotBlank() }
}

/** Bytes but no stored object: a row an older version staged. */
internal fun namesNoStoredObject(row: CloudItem): Boolean = !row.isFolder && row.size > 0 && stagedFileIdOf(row) == null

// The cursor between the chunks of a hand-over, told apart from a poll cursor (a timestamp) by this prefix.
internal const val GATHER_CURSOR_PREFIX: String = "internxt-gather|"

/**
 * The offset listing's staged [rows] back into [folders] and [files]. Cursor and tree rows stay out: this listing starts
 * over, and they would rejoin it as if current. Returns how many files name no stored object.
 */
internal fun resumeOffsetRows(
    rows: Iterable<CloudItem>,
    folders: MutableList<InternxtFolder>,
    files: MutableList<InternxtFile>,
): Int {
    var withoutObject = 0
    for (row in rows) {
        if (isCursorStaged(row) || row.hash == CURSOR_ANCESTOR_TAG || isTreeStaged(row)) continue
        if (row.isFolder) {
            folders += with(InternxtProvider) { row.toResumedFolder() }
        } else {
            files += with(InternxtProvider) { row.toResumedFile() }
            if (namesNoStoredObject(row)) withoutObject++
        }
    }
    return withoutObject
}
