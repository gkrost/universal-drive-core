package org.krost.unidrive.internxt.model

import kotlinx.serialization.Serializable
import kotlinx.serialization.Transient
import java.time.Instant

@Serializable
data class InternxtFile(
    val id: Long = 0,
    val uuid: String,
    val fileId: String? = null,
    val name: String? = null,
    val plainName: String? = null,
    val type: String? = null,
    val size: String? = null,
    val bucket: String? = null,
        // Null when the server names no folder row. folderUuid is what is read.
    val folderId: Long? = null,
    val folderUuid: String? = null,
    val encryptVersion: String? = null,
    val status: String = "EXISTS",
    val creationTime: String? = null,
    val modificationTime: String? = null,
    val createdAt: String? = null,
    val updatedAt: String? = null,
    val removed: Boolean = false,
    val deleted: Boolean = false,
) {
        // Parsed eagerly, for the hot delta() loop.
    @Transient
    val creationInstant: Instant? = tryParseInternxtInstant(creationTime)

    @Transient
    val modificationInstant: Instant? = tryParseInternxtInstant(modificationTime)
}

@Serializable
data class FolderContentResponse(
    val children: List<InternxtFolder> = emptyList(),
    val files: List<InternxtFile> = emptyList(),
)

/**
 * `GET /folders/content/{uuid}/folders` (offset paged, at most 50): the fallback of the cursor listing, which is itself
 * the fallback for a folder whose combined content call does not fit the gateway. Items shaped like that call's.
 */
@Serializable
data class PagedFolderFoldersResponse(
    val folders: List<InternxtFolder> = emptyList(),
)

/** The files half. */
@Serializable
data class PagedFolderFilesResponse(
    val files: List<InternxtFile> = emptyList(),
)
