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

    /**
     * A shortcut (or other item of a heterogeneous collection) whose facets are only on `remoteItem`: no folder, file,
     * package or tombstone facet of its own. It is not a Personal Vault entry (#1247).
     */
    val isRemoteItemOnly: Boolean
        get() = remoteItem != null && folder == null && file == null && packageFacet == null && removed == null && deleted == null

    val isPersonalVault: Boolean
        get() {
            // archive#287: deletion tombstones short-circuit — a hard-deleted zero-byte
            // file arrives facet-less with size 0, the same shape as the vault
            // stub, and dropping it means the remote delete never propagates.
            if (removed != null || deleted != null) return false
            // A package (a OneNote notebook) can be a named zero-byte entry with neither
            // folder nor file facet — the vault shape minus its name list. Excluding it here
            // routes it to the package handler consistently, so the counters and the log
            // name it as a package, never as a vault (gkrost/unidrive-cli#407 review).
            if (packageFacet != null) return false
            // A shortcut carries remoteItem; the vault stub never does (#1247).
            if (remoteItem != null) return false
            val noFacets = folder == null && file == null
            val zeroSize = size == 0L
            val nameMatches = name != null && VAULT_NAMES.any { it.equals(name, ignoreCase = true) }
            // archive#332: the genuine vault stub always lacks facets and reports size 0.
            // Requiring that signature even alongside a name match keeps an
            // ordinary user item that merely shares a vault display name from
            // being silently dropped.
            return noFacets && zeroSize && (nameMatches || !name.isNullOrBlank())
        }

    companion object {
        internal const val SIZE_ABSENT: Long = -1L

        /**
         * Locale-specific display names for OneDrive Personal Vault. Verified against the
         * localised OneDrive clients; extend as new locales surface.
         *
         * - en: "Personal Vault"
         * - de: "Persönlicher Tresor"
         * - fr: "Coffre-fort personnel"
         * - es: "Almacén personal"
         * - it: "Cassaforte personale"
         * - pt-BR: "Cofre Pessoal"
         * - ja: "個人用 Vault"
         * - zh-Hans: "个人保管库"
         */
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
 * `@microsoft.graph.removed` facet on a delta response item. The `state`
 * field distinguishes a hard delete (`"deleted"` — item is in the recycle
 * bin and will be permanently purged after Graph's TTL) from a soft removal
 * (`"removed"` — the item is no longer accessible to this user, e.g. a
 * shared-with-me link revoked, or moved out of scope — could come back).
 * Both still mean "the local copy should go" for sync purposes, but the
 * distinction matters for diagnostics and for reasoning about whether the
 * deletion is reversible.
 */
@Serializable
data class Removed(
    @SerialName("state") val state: String? = null,
)

/**
 * `deleted` facet on a delta or item response. Present whenever the item
 * itself has been deleted; `state` is typically `"deleted"`. Distinct from
 * `@microsoft.graph.removed` in that it can appear on non-delta endpoints.
 */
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
