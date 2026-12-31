package org.krost.unidrive.hydration

import org.krost.unidrive.sync.acknowledgeParentGone
import org.krost.unidrive.sync.forgetParentGoneAcknowledgement
import org.krost.unidrive.sync.parentGoneRefusalCounts
import org.krost.unidrive.sync.refusedParentGone

/** What a client may ask of a gone cloud folder. */
enum class ParentGoneAction(val wire: String) {
    /** Make the folder (and parents) and offer each refused row once. */
    RECREATE("recreate"),

    /** Keep them here: the folder leaves `uploads.parent_gone`; rows and files stay. */
    KEEP_LOCAL("keep_local"),
    ;

    companion object {
        fun fromWire(wire: String?): ParentGoneAction? = entries.firstOrNull { it.wire == wire }
    }
}

/** Answer of `uploads.parent_gone.resolve`. */
sealed class ParentGoneResolution {
    /** [rows] offered once. */
    data class Offered(val rows: Int) : ParentGoneResolution()

    /** [rows] no longer reported. */
    data class Acknowledged(val rows: Int) : ParentGoneResolution()

    /** Not a path the engine could have refused. */
    data object FolderUnknown : ParentGoneResolution()

    /** No alive row holds a refusal for it now. */
    data object NotParentGone : ParentGoneResolution()

    /** [reason] is redacted. */
    data class CreateFailed(val reason: String) : ParentGoneResolution()
}

/**
 * Removing the local copies is the client's, through its mass-delete guard; the engine has no verb for it.
 */
internal class ParentGoneResolver(
    private val impl: HydrationImpl,
) {
    suspend fun resolve(
        folder: String,
        action: ParentGoneAction,
    ): ParentGoneResolution {
        if (!folder.startsWith("/") || folder.trimEnd('/').isEmpty()) return ParentGoneResolution.FolderUnknown
        // As `daemon.status` reports them.
        val rows = impl.stateDb.parentGoneRefusalCounts()[folder] ?: 0
        if (rows == 0) return ParentGoneResolution.NotParentGone
        return when (action) {
            ParentGoneAction.KEEP_LOCAL -> {
                impl.stateDb.acknowledgeParentGone(folder)
                ParentGoneResolution.Acknowledged(rows)
            }
            ParentGoneAction.RECREATE -> recreate(folder)
        }
    }

    private suspend fun recreate(folder: String): ParentGoneResolution {
        when (val made = impl.mkdirParents(folder)) {
            MkdirResult.Ok, MkdirResult.Existed -> Unit
            MkdirResult.ParentNotFound -> return ParentGoneResolution.CreateFailed("parent_not_found")
            is MkdirResult.Failed -> return ParentGoneResolution.CreateFailed(made.error.message)
        }
        impl.stateDb.forgetParentGoneAcknowledgement(folder)
        // The folder exists again: offer the rows refused for it and for the folders above.
        val levels = folder.split('/').filter { it.isNotEmpty() }
        val rows = impl.stateDb.refusedParentGone((1..levels.size).map { "/" + levels.take(it).joinToString("/") })
        return ParentGoneResolution.Offered(impl.parentBackOffers.offerRows(rows))
    }
}
