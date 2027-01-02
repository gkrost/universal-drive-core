package org.krost.unidrive

import java.time.Instant

data class CloudItem(
    val id: String,
    val name: String,
    val path: String,
    val size: Long,
    val isFolder: Boolean,
    val modified: Instant?,
    val created: Instant?,
    val hash: String?,
    val mimeType: String?,
    val deleted: Boolean = false,
    val hydrated: Boolean = true,
    // Parent's provider UUID (Internxt: folderUuid/parentUuid), so state.db can index a folder's alive children.
    // Null = drive root, or the provider does not expose parent identity.
    val parentId: String? = null,
    // Graph `removed` with `state="removed"`: access was revoked (shared link revoked, item moved out of scope).
    // The item still exists remotely, so the local copy MUST be kept, but the DB row is retired (TRASHED).
    // Unlike [deleted], which triggers local removal. Only OneDriveProvider sets it.
    val accessRevoked: Boolean = false,
    // The provider stored the item under another name than asked, because the drive refuses that name (OneDrive:
    // one it compares equal to a sibling's). [path] and [name] are where and as what it landed; the engine records
    // the difference (SyncEntry.remotePath) so the local name stays. False for a keep-both copy named by the server.
    val nameOverridden: Boolean = false,
    // Live, but in the provider's trash: a folder above it was trashed (Internxt leaves the contents reporting
    // `EXISTS`), or it is such a folder itself. [path] is the original place; the engine shows these items under
    // the trash namespace (see `TrashNamespace`) and never writes to them. Unlike [deleted], the item is still
    // there, to be read and copied out.
    val trashed: Boolean = false,
    // The provider's write token for this version, apart from the content [hash]: what a later conditional write
    // hands back as `ifMatchETag` (OneDrive: the Graph eTag, which changes with any content or metadata change).
    // Null where [hash] is the token already (Internxt) or the answer carried none. See [CloudProvider.reportsItemVersions].
    val version: String? = null,
    // The name holds something else than the write was for (a newer version of the item to be replaced, or an item
    // another device made first), and the provider stored the bytes as a NEW item beside it, under a server-chosen
    // name: [id], [path] and [name] are the copy's. The item at the name is untouched.
    val keptBoth: Boolean = false,
    // The provider's name for the item's bytes: it changes with the bytes and nothing else, where a token also
    // moves with a rename or move. Internxt: the stored object (`fileId`, replaced by a new upload) and the size.
    // OneDrive: the content hash and the size; a client keeps no hash and compares these names instead.
    // Null where the provider names none or the answer carried none.
    val contentId: String? = null,
    // The item belongs to one of the account's backup devices: a tree the provider's backup clients own, outside
    // the drive (Internxt: a parentless device folder in a bucket of its own), or such a device folder. [path] is
    // `/<device>/...`; the engine shows these under the backups namespace (see `BackupsNamespace`) and never
    // writes to them.
    val backup: Boolean = false,
    // SHA-256 (lower-case hex) of the source bytes, hashed while the provider read them for an upload anyway, so
    // the engine records SyncEntry.localHash without a second read. Null otherwise; the engine then hashes the file.
    val sentSha256: String? = null,
    // Where the item's bytes live in the provider's storage, kept with the state.db row so a download after a
    // restart seeds the provider's in-memory hint without another metadata call. Null where the provider names
    // none. See [StoredObject].
    val storedObject: StoredObject? = null,
)
