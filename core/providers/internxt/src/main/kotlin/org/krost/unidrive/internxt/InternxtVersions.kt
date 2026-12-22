package org.krost.unidrive.internxt

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.RemoteItemNotFoundException
import org.krost.unidrive.RemoteVersion
import org.krost.unidrive.VersionPruneException
import org.krost.unidrive.VersionPruneOutcome
import org.krost.unidrive.VersionRestoreOutcome
import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.time.format.DateTimeParseException
import java.time.format.ResolverStyle

// The keep_overwritten archives ([keepOverwrittenArchiveName]) are a file's versions; only the exact stamp shape is one, so a
// user's file with other text after the infix is never touched, nor an archive two files could own (a cut stem). A restore is two renames; a prune trashes (deleteById).
internal class InternxtVersions(
    private val provider: CloudProvider,
    private val now: () -> Instant = Instant::now,
) {
    suspend fun list(
        remotePath: String,
        remoteId: String?,
    ): List<RemoteVersion> = snapshot(remotePath, remoteId).versions()

    @Suppress("TooGenericExceptionCaught") // any failure of the second rename takes the first one back, then propagates
    suspend fun restore(
        remotePath: String,
        versionId: String,
        remoteId: String?,
    ): VersionRestoreOutcome {
        val snap = snapshot(remotePath, remoteId)
        if (versionId == snap.current.id) return VersionRestoreOutcome.AlreadyCurrent
        val archive = snap.archives.firstOrNull { it.item.id == versionId } ?: return VersionRestoreOutcome.NotAVersion
        val asideName = freshArchiveName(snap)
        val asidePath = sibling(remotePath, asideName)
        provider.moveById(snap.current.id, remotePath, asidePath)
        try {
            provider.moveById(archive.item.id, sibling(remotePath, archive.item.name), remotePath)
        } catch (e: Exception) {
            withContext(NonCancellable) {
                runCatching { provider.moveById(snap.current.id, asidePath, remotePath) }.exceptionOrNull()?.let(e::addSuppressed)
            }
            throw e
        }
        return VersionRestoreOutcome.Restored(remotePath)
    }

    @Suppress("TooGenericExceptionCaught") // a failed trash leaves as a VersionPruneException naming what was done
    suspend fun prune(
        remotePath: String,
        versions: List<RemoteVersion>,
        remoteId: String?,
    ): VersionPruneOutcome {
        val archives = snapshot(remotePath, remoteId).archives.associateBy { it.item.id }
        val (present, gone) = versions.partition { it.id in archives }
        val done = ArrayList<RemoteVersion>()
        for ((index, version) in present.withIndex()) {
            val item = archives.getValue(version.id).item
            try {
                provider.deleteById(item.id, sibling(remotePath, item.name))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                throw VersionPruneException(done, version, present.drop(index + 1), gone, e)
            }
            done += version
        }
        return VersionPruneOutcome(trashed = done, skipped = gone)
    }

    private class Archive(
        val item: CloudItem,
        val stamp: Instant,
        val counter: Int,
    )

    private class Snapshot(
        val current: CloudItem,
        val archives: List<Archive>,
        val siblingNames: Set<String>,
    ) {
        fun versions(): List<RemoteVersion> =
            listOf(RemoteVersion(current.id, current.modified, current.size, current = true)) +
                archives.map { RemoteVersion(it.item.id, it.item.modified, it.item.size, archived = it.stamp) }
    }

    private suspend fun snapshot(
        remotePath: String,
        remoteId: String?,
    ): Snapshot {
        val leaf = remotePath.trimEnd('/').substringAfterLast('/')
        val siblings = provider.listChildren(parentOf(remotePath)).filter { !it.isFolder }
        val current =
            siblings.filter { it.name == leaf }.let { named ->
                if (remoteId != null) named.firstOrNull { it.id == remoteId } else named.singleOrNull()
            } ?: throw RemoteItemNotFoundException("no single file at $remotePath to list the versions of")
        val archives =
            siblings.mapNotNull { item ->
                archiveOf(leaf, item.name)
                    ?.takeIf { siblings.none { other -> other.name != leaf && archiveOf(other.name, item.name) != null } }
                    ?.let { (stamp, counter) -> Archive(item, stamp, counter) }
            }
                .sortedWith(compareByDescending<Archive> { it.stamp }.thenByDescending { it.counter })
        return Snapshot(current, archives, siblings.mapTo(HashSet()) { it.name })
    }

    private fun freshArchiveName(snap: Snapshot): String {
        val (stem, type) = splitLeaf(snap.current.name)
        val at = now()
        return (1..MAX_COUNTER).asSequence()
            .map { counter -> keepOverwrittenArchiveName(stem, at, counter, type) + (type?.let { ".$it" } ?: "") }
            .firstOrNull { it !in snap.siblingNames }
            ?: throw org.krost.unidrive.ProviderException("no free archive name for ${snap.current.name} at $at")
    }

    companion object {
        private const val MAX_COUNTER = 100
        private val STAMP: DateTimeFormatter =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH-mm-ss").withResolverStyle(ResolverStyle.STRICT)
        private val ARCHIVE =
            Regex("""^(.+?)${Regex.escape(FrozenNames.ARCHIVE_PREV_INFIX)}(\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2})(?:-([2-9]|[1-9]\d+))?(\..+)?$""")

        internal fun archiveOf(
            leaf: String,
            name: String,
        ): Pair<Instant, Int>? {
            if (name == leaf) return null
            val match = ARCHIVE.matchEntire(name) ?: return null
            val (_, stamp, counter) = match.destructured
            val at =
                try {
                    LocalDateTime.parse(stamp, STAMP).toInstant(ZoneOffset.UTC)
                } catch (_: DateTimeParseException) {
                    return null
                }
            val n = counter.toIntOrNull() ?: 1
            val (leafStem, type) = splitLeaf(leaf)
            if (keepOverwrittenArchiveName(leafStem, at, n, type) + (type?.let { ".$it" } ?: "") != name) return null
            return at to n
        }

        private fun parentOf(path: String): String = path.trimEnd('/').substringBeforeLast('/', "").ifEmpty { "/" }

        private fun sibling(
            path: String,
            name: String,
        ): String = parentOf(path).trimEnd('/') + "/" + name
    }
}
