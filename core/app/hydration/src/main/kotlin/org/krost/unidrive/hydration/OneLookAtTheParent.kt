package org.krost.unidrive.hydration

// The one look at a missing folder a submission gets ([MountEngine.recoverGoneParent]); a second refusal stands.
// [remake] makes again a folder that a recursive rmdir of this mount deleted while keeping a row below it, so that file
// uploads into it instead of being refused for good.
internal class OneLookAtTheParent(
    private val mount: MountEngine,
    private val remake: suspend (goneFolder: String) -> Boolean = { false },
) {
    private var looked = false

    suspend fun putBack(
        path: String,
        goneFolder: String,
    ): Boolean {
        if (looked) return false
        looked = true
        if (mount.recoverGoneParent(path, goneFolder)) return true
        return runCatching { remake(goneFolder) }.onFailure { it.rethrowIfCancellation() }.getOrDefault(false)
    }
}
