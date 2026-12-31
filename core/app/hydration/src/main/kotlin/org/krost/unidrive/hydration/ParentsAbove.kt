package org.krost.unidrive.hydration

// What `"create_parents":true` found above the new path, after making what was missing.
internal sealed class ParentsAbove {
    /** The folder is there (it was, or it was made). */
    data object Ready : ParentsAbove()

    /** A folder above could not be made because the cloud has none to put it in. */
    data object Missing : ParentsAbove()

    /** Refused as mkdir refuses: a file in the way (`path_is_file`), read-only, outside the scope, a refused name. */
    data class Refused(val error: HydrationError) : ParentsAbove()
}

// The mkdir -p of the folder above a new name: idempotent, one run per folder however many callers (Hydration.mkdirParents).
internal suspend fun Hydration.makeFoldersAbove(parent: String): ParentsAbove =
    when (val made = mkdirParents(parent)) {
        MkdirResult.Ok, MkdirResult.Existed -> ParentsAbove.Ready
        MkdirResult.ParentNotFound -> ParentsAbove.Missing
        is MkdirResult.Failed -> ParentsAbove.Refused(made.error)
    }
