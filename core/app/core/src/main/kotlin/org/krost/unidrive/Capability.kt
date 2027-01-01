package org.krost.unidrive

/**
 * Provider capabilities. Each [CloudProvider] declares what it supports via [CloudProvider.capabilities]; callers
 * match [CapabilityResult.Unsupported] to tell "not supported by this adapter" from a successful-but-empty result.
 */
sealed class Capability {
    object Delta : Capability()

    object Share : Capability()

    object ListShares : Capability()

    object RevokeShare : Capability()

    object VerifyItem : Capability()

    object QuotaExact : Capability()

    object FastBootstrap : Capability()

    /** The provider can delete an item for good, bypassing its trash ([CloudProvider.deletePermanently]). */
    object PermanentDelete : Capability()

    /** Provider exposes its own trash ([CloudProvider.listTrash], [CloudProvider.emptyTrash], [CloudProvider.purgeTrash]). */
    object RemoteTrash : Capability()

    /** Provider restores trashed items to their original folder ([CloudProvider.restoreTrash]). */
    object RemoteTrashRestore : Capability()

    /** Provider distinguishes backup device items when [ScanContext.backups] is requested. */
    object Backups : Capability()

    /** Provider has no folder objects; folders exist implicitly while items lie under them. */
    object ImplicitFolders : Capability()

    /** Provider overrides [CloudProvider.deleteMany] with a batched request. */
    object BatchDelete : Capability()

    /** Provider updates modification times without re-uploading ([CloudProvider.setModifiedTime]). */
    object SetModifiedTime : Capability()

    object RemoteVersions : Capability()

    object RemoteVersionsPrune : Capability()

    data class View(
        val kind: ViewKind,
    ) : Capability() {
        override fun toString(): String = "View($kind)"
    }

    override fun toString(): String = this::class.simpleName ?: "Capability"
}

/** Result of an optional [CloudProvider] operation; [Unsupported] is returned, never thrown. */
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

