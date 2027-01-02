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
    @SerialName("malware") val malware: MalwareFacet? = null,
    // Non-file/non-folder items (e.g. OneNote notebooks); never synced or downloaded.
    @SerialName("package") val packageFacet: PackageFacet? = null,
    @SerialName("eTag") val eTag: String? = null,
) {
    val isFolder: Boolean get() = folder != null
    val isFile: Boolean get() = file != null

    /** Reported size, or 0 when absent. Use [isProvenEmptyFile] before treating a file as empty. */
    val size: Long get() = if (reportedSize == SIZE_ABSENT) 0L else reportedSize

    val isProvenEmptyFile: Boolean get() = isFile && !isFolder && reportedSize == 0L

    val guardETag: String? get() = eTag?.takeIf { it.isNotBlank() }

    /** Shortcut or heterogeneous item whose facets live only on `remoteItem`. */
    val isRemoteItemOnly: Boolean
        get() = remoteItem != null && folder == null && file == null && packageFacet == null && removed == null && deleted == null

    val isPersonalVault: Boolean
        get() {
            // Tombstones can arrive facet-less with size 0 like the vault stub.
            if (removed != null || deleted != null) return false
            if (packageFacet != null) return false
            if (remoteItem != null) return false
            val noFacets = folder == null && file == null
            val zeroSize = size == 0L
            return noFacets && zeroSize && !name.isNullOrBlank()
        }

    companion object {
        internal const val SIZE_ABSENT: Long = -1L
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
    /** Percent-decoded [path] (UTF-8 `%XX` only; `+` stays literal) per Graph `itemReference.path`. */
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
 * `@microsoft.graph.removed` on a delta item: `state` `"deleted"` is a delete, `"removed"` means the item left view
 * (revoked share or moved out of scope) and is handled without deleting the local copy.
 */
@Serializable
data class Removed(
    @SerialName("state") val state: String? = null,
)

@Serializable
data class Deleted(
    @SerialName("state") val state: String? = null,
)

@Serializable
data class MalwareFacet(
    @SerialName("description") val description: String? = null,
)

@Serializable
data class PackageFacet(
    @SerialName("type") val type: String? = null,
)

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
    val isEmpty: Boolean get() = total == 0L && used == 0L && remaining == 0L
}
