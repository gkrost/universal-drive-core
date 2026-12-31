package org.krost.unidrive.internxt.model

import kotlinx.serialization.Serializable

/**
 * One row of `GET /storage/trash/paginated` (drive-server-wip `getTrashedFilesPaginated`), for files and folders alike.
 * [type] is a file's EXTENSION, not the discriminator. A folder has no `size`, and `deletedAt` may be absent.
 */
@Serializable
internal data class InternxtTrashRow(
    val uuid: String,
    val plainName: String? = null,
    val name: String? = null,
    val type: String? = null,
    val size: Long? = null,
    val deletedAt: String? = null,
    val updatedAt: String? = null,
    val parent: InternxtTrashParent? = null,
    val expiresAt: String? = null,
)

/** `null` at the top of the tree. */
@Serializable
internal data class InternxtTrashParent(
    val uuid: String? = null,
    val plainName: String? = null,
    val status: String? = null,
)

@Serializable
internal data class InternxtTrashPage(
    val result: List<InternxtTrashRow> = emptyList(),
)
