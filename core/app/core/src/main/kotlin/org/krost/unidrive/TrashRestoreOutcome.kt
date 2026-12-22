package org.krost.unidrive

/** What a restore from the provider's own trash did; every refusal leaves the item where it was. */
sealed class TrashRestoreOutcome {
    abstract val wire: String

    data class Restored(
        val path: String?,
    ) : TrashRestoreOutcome() {
        override val wire: String get() = "restored"
    }

    data object ParentGone : TrashRestoreOutcome() {
        override val wire: String get() = "parent_gone"
    }

    data object NameTaken : TrashRestoreOutcome() {
        override val wire: String get() = "name_taken"
    }

    data object NotInTrash : TrashRestoreOutcome() {
        override val wire: String get() = "not_in_trash"
    }

    data object Unsupported : TrashRestoreOutcome() {
        override val wire: String get() = "unsupported"
    }
}

/**
 * Restores the item [id] of [provider]'s own trash to the folder it was trashed from. The engine checks that the item
 * is in the trash listing now ([TrashRestoreOutcome.NotInTrash] otherwise; Internxt answers a live item's "restore"
 * with the 409 of a taken name) and that its folder is not known as trashed or gone ([TrashRestoreOutcome.ParentGone]).
 *
 * A provider with [Capability.RemoteTrashRestore] but without [Capability.RemoteTrash] has no listing to check
 * (OneDrive: Graph restores by id and lists no recycle bin), so the bare id goes to the provider, whose own answer decides.
 */
suspend fun restoreTrashItem(
    provider: CloudProvider,
    id: String,
): TrashRestoreOutcome {
    val capabilities = provider.capabilities()
    if (Capability.RemoteTrashRestore !in capabilities) return TrashRestoreOutcome.Unsupported
    if (Capability.RemoteTrash !in capabilities) return provider.restoreTrash(TrashItem(id = id, isFolder = false, name = ""))
    val listed = provider.listTrash() as? CapabilityResult.Success ?: return TrashRestoreOutcome.Unsupported
    val item = listed.value.singleOrNull { it.id == id } ?: return TrashRestoreOutcome.NotInTrash
    if (item.originalParentLive == false) return TrashRestoreOutcome.ParentGone
    return provider.restoreTrash(item)
}
