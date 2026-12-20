package org.krost.unidrive

/**
 * Provider capabilities. Each [CloudProvider] declares what it supports via [CloudProvider.capabilities]; callers
 * match [CapabilityResult.Unsupported] to tell "not supported by this adapter" from a successful-but-empty result.
 */
sealed class Capability {
    object Delta : Capability()

    object DeltaShared : Capability()

    object Share : Capability()

    object ListShares : Capability()

    object RevokeShare : Capability()

    object VerifyItem : Capability()

    object QuotaExact : Capability()

    object FastBootstrap : Capability()

    /** The provider can delete an item for good, bypassing its trash ([CloudProvider.deletePermanently]). */
    object PermanentDelete : Capability()

    /**
     * The provider exposes its own trash: [CloudProvider.listTrash] answers it, [CloudProvider.emptyTrash]
     * empties it and [CloudProvider.purgeTrash] purges items from it for good. Not the local trash emulation of
     * `TrashManager`, which every provider has.
     */
    object RemoteTrash : Capability()

    /**
     * The provider puts an item of its own trash back where it was trashed from ([CloudProvider.restoreTrash]).
     * Declared beside [RemoteTrash], whose listing names the items. A provider with no trash listing (OneDrive:
     * Graph restores by id and lists nothing) declares this alone: [restoreTrashItem] then hands the caller's id
     * to the provider unchecked, and the provider answers `NotInTrash` itself.
     */
    object RemoteTrashRestore : Capability()

    /**
     * The provider tells the items of the account's backup devices apart ([CloudItem.backup]) and lists them, marked, when
     * the engine asks for them ([ScanContext.backups]); without the question it leaves them out of every listing.
     */
    object Backups : Capability()

    /**
     * The provider has no folder objects: a folder exists as long as an item lies below it (S3 keys). The engine
     * skips `createFolder` for a folder that gets an upload in the same pass, and the provider reports it
     * ([CloudProvider.implicitFolder]) without a request. A folder still empty at the end of the pass gets its
     * [CloudProvider.createFolder], so an empty folder is never invisible to another client.
     */
    object ImplicitFolders : Capability()

    /**
     * The provider deletes many items by cloud id in fewer requests than one per item: [CloudProvider.deleteMany]
     * is its own batch, not the default loop. Without it `deleteMany` still works, item by item.
     */
    object BatchDelete : Capability()

    /**
     * The provider changes a file's modification time without sending its bytes again ([CloudProvider.setModifiedTime]):
     * a time set after the upload reaches the cloud (#968). Without it the time rides an upload only.
     */
    object SetModifiedTime : Capability()

    /** The provider's own versions of a file, not the mirror's local snapshots. */
    object RemoteVersions : Capability()

    object RemoteVersionsPrune : Capability()

    /** The provider can list the view [kind] ([CloudProvider.listView]); one entry per kind it has. */
    data class View(
        val kind: ViewKind,
    ) : Capability() {
        override fun toString(): String = "View($kind)"
    }

    override fun toString(): String = this::class.simpleName ?: "Capability"
}

/**
 * Result of an optional [CloudProvider] operation. [Unsupported] means the provider does not declare the
 * [Capability]; callers take another path (skip, degrade, warn). It is never thrown.
 */
sealed class CapabilityResult<out T> {
    data class Success<T>(
        val value: T,
    ) : CapabilityResult<T>()

    data class Unsupported(
        val capability: Capability,
        val reason: String,
    ) : CapabilityResult<Nothing>()

    val isSuccess: Boolean get() = this is Success

    val isUnsupported: Boolean get() = this is Unsupported

    fun valueOrNull(): T? = (this as? Success)?.value
}

/** [CapabilityResult.Success]'s value through [transform]; an [CapabilityResult.Unsupported] answer stays as it is. */
inline fun <T, R> CapabilityResult<T>.map(transform: (T) -> R): CapabilityResult<R> =
    when (this) {
        is CapabilityResult.Success -> CapabilityResult.Success(transform(value))
        is CapabilityResult.Unsupported -> this
    }

