package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncEntry

/** A file or folder of an item that is gone from the cloud and whose path another item's row has taken. */
internal class ReplacedFile(
    val mtime: Long,
    val size: Long,
    val markedAt: String,
    val hash: String? = null,
) {
    val isFolder get() = size == FOLDER
    var at = markedAt
    var done = false
    var skipped = false
    var problem: Exception? = null

    companion object {
        const val FOLDER = -1L
    }
}

/** #1792: written with the change that takes the row, so that a pass after a kill still tells the unchanged bytes of such an item from a file of the user's. */
internal class ReplacedFiles(
    private val db: StateDatabase,
) {
    fun read(): List<ReplacedFile> =
        db.getSyncState(KEY).orEmpty().split('\n').filter { it.isNotEmpty() }.mapNotNull { line ->
            val (mtime, bytes, at) = line.split('\t', limit = 3).takeIf { it.size == 3 } ?: return@mapNotNull null
            val size = bytes.substringBefore(' ').toLongOrNull() ?: return@mapNotNull null
            ReplacedFile(mtime.toLongOrNull() ?: return@mapNotNull null, size, unescaped(at), bytes.substringAfter(' ', "").ifEmpty { null })
        }

    fun add(gone: List<Pair<SyncEntry, String>>) {
        val new = gone.mapNotNull { (row, at) -> if (row.isFolder) ReplacedFile(0, ReplacedFile.FOLDER, at) else row.localMtime?.let { mtime -> row.localSize?.let { ReplacedFile(mtime, it, at, row.localHash) } } }
        if (new.isEmpty()) return
        val places = new.mapTo(HashSet()) { it.at }
        write(read().filter { it.at !in places } + new)
    }

    fun write(files: List<ReplacedFile>) = db.setSyncState(KEY, files.filterNot { it.done }.joinToString("\n") { "${it.mtime}\t${listOfNotNull(it.size, it.hash).joinToString(" ")}\t${escaped(it.at)}" })

    private fun escaped(path: String) = path.replace("\\", "\\\\").replace("\n", "\\n")

    private fun unescaped(path: String) = ESCAPE.replace(path) { if (it.value == "\\n") "\n" else "\\" }

    companion object {
        const val KEY = "replaced_files"
        private val ESCAPE = Regex("""\\[\\n]""")
    }
}
