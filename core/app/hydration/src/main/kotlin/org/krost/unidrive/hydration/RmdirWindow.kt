package org.krost.unidrive.hydration

import kotlinx.coroutines.CompletableDeferred
import java.util.concurrent.ConcurrentHashMap

/**
 * What a recursive rmdir's provider delete means for files below it.
 *  - **While it runs** ([deleting]), uploads below wait ([awaitDeletesAbove]), or they would land in the folder and go
 *    to the trash with it.
 *  - **After**, a row kept below a deleted folder (written during the delete) finds it gone; only these folders are made
 *    again ([remakeIfKept]). In memory: after a restart that upload stays refused as parent_gone.
 */
internal class RmdirWindow {
    private val running = ConcurrentHashMap<String, CompletableDeferred<Unit>>()
    private val deletedWithKeptRows: MutableSet<String> = ConcurrentHashMap.newKeySet()

    /** [delete] answers the paths of the rows it kept. */
    suspend fun deleting(
        folder: String,
        delete: suspend () -> Set<String>,
    ): Set<String> {
        val done = CompletableDeferred<Unit>()
        running[folder] = done
        try {
            return delete().also { if (it.isNotEmpty()) deletedWithKeptRows += folder }
        } finally {
            running.remove(folder, done)
            done.complete(Unit)
        }
    }

    /** While a delete above [path] runs. */
    suspend fun awaitDeletesAbove(path: String) {
        while (true) {
            val above = running.entries.firstOrNull { (folder, _) -> path.startsWith(if (folder == "/") "/" else "$folder/") } ?: return
            above.value.await()
        }
    }

    /** Through [mkdir], when a delete here kept rows below and no alive row holds it ([rowExists]). */
    suspend fun remakeIfKept(
        gone: String,
        rowExists: (String) -> Boolean,
        mkdir: suspend (String) -> Boolean,
    ): Boolean {
        val deleted = deletedWithKeptRows.firstOrNull { gone == it || gone.startsWith("$it/") } ?: return false
        if (rowExists(gone)) return false
        val made = mkdir(gone)
        if (made && gone == deleted) deletedWithKeptRows -= deleted
        return made
    }
}
