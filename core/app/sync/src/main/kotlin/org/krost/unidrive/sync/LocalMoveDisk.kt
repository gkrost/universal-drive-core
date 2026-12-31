package org.krost.unidrive.sync

import org.krost.unidrive.engine.Transfers
import org.krost.unidrive.io.LinkedEntries
import org.krost.unidrive.sync.model.SyncEntry
import java.io.IOException
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.Path
import java.nio.file.StandardOpenOption

internal class LocalMoveDisk(
    private val placeholder: PlaceholderManager,
    private val syncRoot: Path,
    private val quietly: (from: String, to: String, move: () -> Unit) -> Unit,
    private val keepAside: (path: String, occupant: Path) -> Unit,
    private val discard: (path: String) -> Unit,
) {
    private val changed = LinkedHashSet<Path>()
    var force: (Path) -> Unit = ::forceFolder

    fun isPresent(path: String): Boolean = safeResolveLocalOrNull(syncRoot, path)?.let { Files.exists(it, NOFOLLOW_LINKS) } == true

    fun isUnchangedFile(
        row: SyncEntry,
        path: String,
    ): Boolean = !row.isFolder && Transfers.statBeforeUpload(resolved(path)) == (row.localMtime to row.localSize)

    /** The unchanged file of a deleted item goes as by any other delete; one that was changed since is the user's. */
    fun discardUnchanged(file: ReplacedFile) {
        if (file.isFolder) removeEmptied(file.at) else if (isPresent(file.at) && Transfers.statBeforeUpload(resolved(file.at)) == (file.mtime to file.size) && holdsBytesOf(file)) discard(file.at)
    }

    private fun holdsBytesOf(file: ReplacedFile): Boolean = file.hash == null || HashVerifier.computeSha256Hex(resolved(file.at)) == file.hash

    private fun removeEmptied(path: String) {
        val folder = resolved(path)
        if (isRealFolder(folder) && !LinkedEntries.leadsElsewhere(folder) && Files.newDirectoryStream(folder).use { !it.iterator().hasNext() }) quietly(path, path) { Files.delete(folder) }
    }

    /** Puts [from] at [to]: two folders are merged, and a file that is at [to] is kept beside it. */
    fun place(
        from: String,
        to: String,
        isItem: (String) -> Boolean,
    ) {
        for (path in ancestors(to).toList().asReversed()) if (Files.exists(resolved(path), NOFOLLOW_LINKS) && !Files.isDirectory(resolved(path))) {
            if (isItem(path)) throw IOException("$path is a file in the cloud too, as far as was listed")
            keepAside(path, resolved(path))
        }
        placeOver(from, to)
    }

    fun rename(
        from: String,
        to: String,
    ) = quietly(from, to) {
        val target = resolved(to)
        changed.add(resolved(from).parent)
        changed.add(target.parent)
        for (folder in generateSequence(target.parent) { it.parent }.takeWhile { it != syncRoot && !Files.exists(it) }) changed.add(folder.parent)
        Files.createDirectories(target.parent)
        placeholder.moveLocal(resolved(from), target, replaceExisting = isRealFolder(target))
    }

    fun forceChanged() {
        changed.filter { Files.isDirectory(it) }.forEach(force)
        changed.clear()
    }

    private fun placeOver(
        from: String,
        to: String,
    ) {
        val source = resolved(from)
        val target = resolved(to)
        val occupied = Files.exists(target, NOFOLLOW_LINKS) && !Files.isSameFile(source, target)
        if (occupied && isRealFolder(source) && isRealFolder(target)) return merge(from, to)
        if (occupied && !isRealFolder(target)) keepAside(to, target)
        rename(from, to)
    }

    private fun merge(
        from: String,
        to: String,
    ) {
        val names = Files.newDirectoryStream(resolved(from)).use { children -> children.map { it.fileName.toString() }.sorted() }
        for (name in names) placeOver("$from/$name", "$to/$name")
        quietly(from, from) { Files.delete(resolved(from)) }
        changed.add(resolved(from).parent)
    }

    private fun isRealFolder(path: Path) = Files.isDirectory(path, NOFOLLOW_LINKS)

    private fun resolved(path: String): Path = safeResolveLocalOrNull(syncRoot, path) ?: throw IOException("$path is no local path")

    private companion object {
        fun forceFolder(folder: Path) {
            try {
                FileChannel.open(folder, StandardOpenOption.READ).use { it.force(true) }
            } catch (_: IOException) {
                return
            }
        }
    }
}
