package org.krost.unidrive.sync

import kotlinx.serialization.Serializable
import org.krost.unidrive.io.NameLimit
import org.krost.unidrive.io.engineRelative
import org.krost.unidrive.sync.model.ChangeState
import kotlinx.serialization.json.Json
import java.nio.channels.Channels
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter

/**
 * Append-only JSONL conflict log with backup storage for loser files.
 *
 * Log file: `conflicts.jsonl` — one JSON object per line.
 * Backup dir: `conflict-backups/` — timestamped copies of overwritten files.
 */
open class ConflictLog(
    private val logFile: Path,
    private val backupDir: Path,
) {
    @Serializable
    data class Entry(
        val timestamp: String,
        val path: String,
        val localState: String,
        val remoteState: String,
        val policy: String,
        val backupFile: String? = null,
    )

    private val json = Json { ignoreUnknownKeys = true }

    private val timestampFormat =
        DateTimeFormatter
            .ofPattern("yyyyMMdd'T'HHmmss'Z'")
            .withZone(ZoneId.of("UTC"))

    /**
     * Record a conflict resolution.
     * If [loserFile] is non-null, copies it to [backupDir] with a timestamped name; a copy that fails throws.
     * The journal line is best effort (#779): a write error is logged once per episode and does not throw.
     */
    open fun record(
        path: String,
        localState: String,
        remoteState: String,
        policy: String,
        loserFile: Path?,
    ): Entry {
        val now = Instant.now()
        val ts = timestampFormat.format(now)
        val originalFilename = path.substringAfterLast("/")

        val backupName =
            if (loserFile != null && Files.exists(loserFile)) {
                Files.createDirectories(backupDir)
                var name = backupName("$ts-", originalFilename)
                var seq = 1
                while (Files.exists(backupDir.resolve(name))) {
                    name = backupName("$ts-${seq++}-", originalFilename)
                }
                Files.copy(loserFile, backupDir.resolve(name))
                name
            } else {
                null
            }

        val entry =
            Entry(
                timestamp = now.toString(),
                path = path,
                localState = localState,
                remoteState = remoteState,
                policy = policy,
                backupFile = backupName,
            )

        // #779: the journal line is a diary of what happened. Callers record after a keep-aside has moved the file, so a
        // write error here (full disk, unwritable folder) is logged once and dropped: failing the action now would leave
        // its side effect done, and the retry would make a second conflict copy. The backup above is data: its error
        // still fails the caller, which records before it replaces the loser.
        appendJournalLine(logFile, json.encodeToString(Entry.serializer(), entry), "conflict journal")
        synchronized(latestByPath) { if (path in latestByPath) latestByPath[path] = entry }
        return entry
    }

    /**
     * True when this exact conflict is already journalled with a backup of the same bytes: an entry for [path] with the
     * same [localState] and [policy] whose backup file is byte-identical to [file]. A conflict the engine meets again on
     * every pass (its cursor is held while the conflict is unresolved) is recorded once, not once per pass; a file
     * edited since then differs from the backup and is recorded anew.
     */
    fun isAlreadyBackedUp(
        path: String,
        localState: String,
        policy: String,
        file: Path,
    ): Boolean =
        findBackups(path).any { entry ->
            val backup = entry.backupFile?.let { backupDir.resolve(it) }
            entry.localState == localState && entry.policy == policy && backup != null &&
                Files.isRegularFile(backup) && Files.mismatch(backup, file) == -1L
        }

    /**
     * cli#724: [prefix] plus [original], with the stem of [original] cut so the whole name fits one path component
     * (the prefix is 17 units or more); the extension stays.
     */
    private fun backupName(
        prefix: String,
        original: String,
    ): String {
        val dot = original.lastIndexOf('.')
        val stem = if (dot > 0) original.substring(0, dot) else original
        val ext = if (dot > 0) original.substring(dot) else ""
        return prefix + NameLimit.fitStem(stem, prefix.length + ext.length) + ext
    }

    /** The most recent [limit] entries in reverse-chronological order. */
    fun recent(limit: Int = 20): List<Entry> {
        val entries = ArrayList<Entry>()
        if (limit > 0) {
            newestFirst {
                entries += it
                entries.size < limit
            }
        }
        return entries
    }

    // #1798: the last entry of each path [latest] was asked for, null for none; [record] keeps it current.
    private val latestByPath = HashMap<String, Entry?>()

    /** The last entry of each of [paths] that has one. The journal is read only for a path not asked for before. */
    fun latest(paths: Collection<String>): Map<String, Entry> =
        synchronized(latestByPath) {
            val missing = paths.filterNotTo(HashSet()) { it in latestByPath }
            if (missing.isNotEmpty()) {
                newestFirst {
                    if (missing.remove(it.path)) latestByPath[it.path] = it
                    missing.isNotEmpty()
                }
                missing.forEach { latestByPath[it] = null }
            }
            buildMap { for (path in paths) latestByPath[path]?.let { put(path, it) } }
        }

    private fun newestFirst(more: (Entry) -> Boolean) {
        if (!Files.exists(logFile)) return
        Files.newByteChannel(logFile).use { channel ->
            var start = channel.size()
            var tail = ByteArray(0)
            while (start > 0) {
                val size = minOf(start, BLOCK_BYTES).toInt()
                start -= size
                val block = Channels.newInputStream(channel.position(start)).readNBytes(size)
                tail = linesFromEnd(block + tail, block.size, more) ?: return
            }
            entryOf(tail, 0, tail.size)?.let(more)
        }
    }

    // The bytes before the first line break, whose line starts in an earlier block; null once [more] is false.
    private fun linesFromEnd(
        bytes: ByteArray,
        searched: Int,
        more: (Entry) -> Boolean,
    ): ByteArray? {
        var end = bytes.size
        for (i in searched - 1 downTo 0) {
            if (bytes[i] != '\n'.code.toByte()) continue
            if (entryOf(bytes, i + 1, end)?.let(more) == false) return null
            end = i
        }
        return bytes.copyOf(end)
    }

    private fun entryOf(
        bytes: ByteArray,
        from: Int,
        to: Int,
    ): Entry? = runCatching { json.decodeFromString(Entry.serializer(), String(bytes, from, to - from, Charsets.UTF_8)) }.getOrNull()

    /** All backup entries of [path], newest first. */
    fun findBackups(path: String): List<Entry> {
        if (!Files.exists(logFile)) return emptyList()
        return Files
            .readAllLines(logFile)
            .filter { it.isNotBlank() }
            .mapNotNull { line ->
                try {
                    json.decodeFromString(Entry.serializer(), line)
                } catch (_: Exception) {
                    null
                }
            }.filter { it.path == path && it.backupFile != null }
            .reversed()
    }

    /**
     * Restore a backup to the original path under [syncRoot].
     * Creates parent directories if needed.
     */
    fun restore(
        entry: Entry,
        syncRoot: Path,
        onKept: (Entry) -> Unit = {},
    ): Path {
        val backupName =
            entry.backupFile
                ?: throw IllegalArgumentException("Entry has no backup file.")
        val backupPath = backupDir.resolve(backupName)
        if (!Files.exists(backupPath)) {
            throw IllegalStateException("Backup file not found: $backupPath")
        }
        // The engine records the logical path, which starts with '/'; Path.resolve of a rooted string
        // ignores its base, so the leading slashes go first and the result must stay under the root.
        val root = syncRoot.toAbsolutePath().normalize()
        val target = root.resolve(engineRelative(entry.path)).normalize()
        require(target != root && target.startsWith(root)) {
            "Conflict path does not stay under the sync root: ${entry.path}"
        }
        Files.createDirectories(target.parent)
        placeKeepingCurrent(backupPath, target) {
            onKept(record(entry.path, ChangeState.MODIFIED.name, ChangeState.UNCHANGED.name, "RESTORE", target))
        }
        return target
    }

    /**
     * Delete all backups and truncate the log.
     */
    fun clear() {
        if (Files.isDirectory(backupDir)) {
            Files
                .walk(backupDir)
                .sorted(Comparator.reverseOrder())
                .forEach { Files.deleteIfExists(it) }
        }
        Files.deleteIfExists(logFile)
        synchronized(latestByPath) { latestByPath.clear() }
    }

    private companion object {
        const val BLOCK_BYTES = 64L * 1024
    }
}
