package org.krost.unidrive.onedrive.model

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
data class DriveItem(
    @SerialName("id") val id: String,
    @SerialName("name") val name: String? = null,
    @SerialName("size") internal val reportedSize: Long = SIZE_ABSENT,
    @SerialName("lastModifiedDateTime") val lastModifiedDateTime: String? = null,
    @SerialName("createdDateTime") val createdDateTime: String? = null,
    @SerialName("webUrl") val webUrl: String? = null,
    @SerialName("@microsoft.graph.downloadUrl") val downloadUrl: String? = null,
    @SerialName("folder") val folder: FolderDetails? = null,
    @SerialName("file") val file: FileDetails? = null,
    @SerialName("parentReference") val parentReference: ParentReference? = null,
    @SerialName("fileSystemInfo") val fileSystemInfo: FileSystemInfo? = null,
    @SerialName("remoteItem") val remoteItem: RemoteItem? = null,
    @SerialName("@microsoft.graph.removed") val removed: Removed? = null,
    @SerialName("deleted") val deleted: Deleted? = null,
    @SerialName("root") val root: RootFacet? = null,
    // Present when OneDrive's scan flagged the content as malicious: such an item is never downloaded.
    @SerialName("malware") val malware: MalwareFacet? = null,
    // Present on a package, an item that is neither a file nor a folder (a OneNote notebook): it is never synced or downloaded.
    @SerialName("package") val packageFacet: PackageFacet? = null,
    // Changes on any metadata or content mutation. Sent back as `If-Match` ([guardETag]), so that a concurrent edit is a 412
    // instead of a silent overwrite.
    @SerialName("eTag") val eTag: String? = null,
) {
    val isFolder: Boolean get() = folder != null
    val isFile: Boolean get() = file != null

    /** The reported size, 0 when the answer names none. What may be overwritten or deleted as empty is told by [isProvenEmptyFile]. */
    val size: Long get() = if (reportedSize == SIZE_ABSENT) 0L else reportedSize

    val isProvenEmptyFile: Boolean get() = isFile && !isFolder && reportedSize == 0L

    val guardETag: String? get() = eTag?.takeIf { it.isNotBlank() }

    /** A shortcut (or other item of a heterogeneous collection) whose facets are only on `remoteItem`. */
    val isRemoteItemOnly: Boolean
        get() = remoteItem != null && folder == null && file == null && packageFacet == null && removed == null && deleted == null

    val isPersonalVault: Boolean
        get() {
            // A hard-deleted zero-byte file arrives facet-less with size 0, the vault stub's shape: dropping a tombstone would
            // lose the remote delete.
            if (removed != null || deleted != null) return false
            // A package can be a named zero-byte entry without a folder or file facet: it is counted as a package, not a vault.
            if (packageFacet != null) return false
            // A shortcut carries remoteItem; the vault stub never does.
            if (remoteItem != null) return false
            val noFacets = folder == null && file == null
            val zeroSize = size == 0L
            val nameMatches = name != null && VAULT_NAMES.any { it.equals(name, ignoreCase = true) }
            // The vault stub has no facets and size 0. Any non-blank name passes: the name list does not narrow this.
            return noFacets && zeroSize && (nameMatches || !name.isNullOrBlank())
        }

    companion object {
        internal const val SIZE_ABSENT: Long = -1L

        /** Display names of OneDrive Personal Vault in the localised OneDrive clients. */
        internal val VAULT_NAMES: Set<String> =
            setOf(
                "Personal Vault",
                "Persönlicher Tresor",
                "Coffre-fort personnel",
                "Almacén personal",
                "Cassaforte personale",
                "Cofre Pessoal",
                "個人用 Vault",
                "个人保管库",
            )
    }
}

@Serializable
data class FolderDetails(
    @SerialName("childCount") val childCount: Int = 0,
)

@Serializable
data class FileDetails(
    @SerialName("mimeType") val mimeType: String? = null,
    @SerialName("hashes") val hashes: FileHashes? = null,
)

@Serializable
data class FileHashes(
    @SerialName("quickXorHash") val quickXorHash: String? = null,
    @SerialName("sha1Hash") val sha1Hash: String? = null,
    @SerialName("sha256Hash") val sha256Hash: String? = null,
    @SerialName("crc64Hash") val crc64Hash: String? = null,
)

@Serializable
data class ParentReference(
    @SerialName("id") val id: String? = null,
    @SerialName("driveId") val driveId: String? = null,
    @SerialName("driveType") val driveType: String? = null,
    @SerialName("path") val path: String? = null,
    @SerialName("name") val name: String? = null,
) {
    /**
     * [path] as the drive spells the names. Graph documents `itemReference.path` as percent-encoded
     * (`/drive/root:/Documents/my%20file.docx`, https://learn.microsoft.com/en-us/graph/api/resources/itemreference).
     * Only `%XX` sequences that form UTF-8 are decoded (a `+` stays a plus); anything else is left as it came.
     */
    val decodedPath: String? get() = path?.let(::percentDecode)
}

internal fun percentDecode(text: String): String {
    if ('%' !in text) return text
    val result = StringBuilder(text.length)
    val run = java.io.ByteArrayOutputStream()

    fun flush(): Boolean {
        if (run.size() == 0) return true
        val decoded =
            try {
                Charsets.UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(run.toByteArray())).toString()
            } catch (_: java.nio.charset.CharacterCodingException) {
                return false
            }
        result.append(decoded)
        run.reset()
        return true
    }

    var i = 0
    while (i < text.length) {
        val hi = if (text[i] == '%' && i + 2 < text.length) Character.digit(text[i + 1], 16) else -1
        val lo = if (hi >= 0) Character.digit(text[i + 2], 16) else -1
        if (hi >= 0 && lo >= 0) {
            run.write(hi * 16 + lo)
            i += 3
        } else {
            if (!flush()) return text
            result.append(text[i])
            i++
        }
    }
    return if (flush()) result.toString() else text
}

@Serializable
data class FileSystemInfo(
    @SerialName("createdDateTime") val createdDateTime: String? = null,
    @SerialName("lastModifiedDateTime") val lastModifiedDateTime: String? = null,
)

/**
 * `@microsoft.graph.removed` on a delta item: `state` `"deleted"` is a hard delete (recycle bin until Graph purges it),
 * `"removed"` a loss of access that could come back (a revoked share, moved out of scope). Both mean the local copy goes.
 */
@Serializable
data class Removed(
    @SerialName("state") val state: String? = null,
)

/** The `deleted` facet: the item itself has been deleted. Unlike `@microsoft.graph.removed` it can appear outside delta. */

@Serializable
data class Deleted(
    @SerialName("state") val state: String? = null,
)

/** The `malware` facet: OneDrive detected malicious content in the item; [description] is the scanner's verdict. */
@Serializable
data class MalwareFacet(
    @SerialName("description") val description: String? = null,
)

/** The `package` facet: [type] names the kind of package (`oneNote` for a OneNote notebook). */
@Serializable
data class PackageFacet(
    @SerialName("type") val type: String? = null,
)

/** The `root` facet: an empty object, present on the drive's root folder only. */
@Serializable
class RootFacet

@Serializable
data class RemoteItem(
    @SerialName("id") val id: String? = null,
    @SerialName("name") val name: String? = null,
    @SerialName("driveId") val driveId: String? = null,
    @SerialName("size") val size: Long? = null,
    @SerialName("lastModifiedDateTime") val lastModifiedDateTime: String? = null,
    @SerialName("createdDateTime") val createdDateTime: String? = null,
    @SerialName("fileSystemInfo") val fileSystemInfo: FileSystemInfo? = null,
    // The drive that holds the item: for a shared-with-me item this is the only place it appears.
    @SerialName("parentReference") val parentReference: ParentReference? = null,
    @SerialName("folder") val folder: FolderDetails? = null,
    @SerialName("file") val file: FileDetails? = null,
)

@Serializable
data class Drive(
    @SerialName("id") val id: String,
    @SerialName("driveType") val driveType: String,
    @SerialName("owner") val owner: IdentitySet? = null,
    @SerialName("quota") val quota: Quota? = null,
)

@Serializable
data class IdentitySet(
    @SerialName("user") val user: Identity? = null,
)

@Serializable
data class Identity(
    @SerialName("displayName") val displayName: String? = null,
    @SerialName("id") val id: String? = null,
)

@Serializable
data class Quota(
    @SerialName("total") val total: Long = 0,
    @SerialName("used") val used: Long = 0,
    @SerialName("remaining") val remaining: Long = 0,
    @SerialName("deleted") val deleted: Long = 0,
) {
    // Total, used and remaining all zero (or left out): the answer says nothing about the storage.
    val isEmpty: Boolean get() = total == 0L && used == 0L && remaining == 0L
}
