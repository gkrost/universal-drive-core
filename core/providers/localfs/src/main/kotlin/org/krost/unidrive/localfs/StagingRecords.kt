package org.krost.unidrive.localfs

import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.channels.OverlappingFileLockException
import java.nio.file.DirectoryIteratorException
import java.nio.file.Files
import java.nio.file.InvalidPathException
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

/**
 * One file in [dir] (null: none) per upload in flight, naming its staging file under [root]. The writer holds a lock on it, which
 * the system drops when the process dies: a record that can be locked is a dead upload's (#1613). The staging file itself is not
 * locked: that lock would go before the rename, and an older engine or another machine on a shared root takes none.
 */
internal class StagingRecords(
    dir: Path?,
    private val root: Path,
) {
    private val log = LoggerFactory.getLogger(StagingRecords::class.java)
    private val dir: Path? = dir?.toAbsolutePath()?.normalize()

    fun <T> during(
        staging: Path,
        write: () -> T,
    ): T {
        if (dir == null || !staging.startsWith(root)) return write()
        val record = dir.resolve(UUID.randomUUID().toString())
        live.add(record)
        val channel = open(record, staging)
        try {
            return write()
        } finally {
            quietly(record) { channel?.close() }
            quietly(record) { if (Files.notExists(staging, LinkOption.NOFOLLOW_LINKS)) Files.deleteIfExists(record) }
            live.remove(record)
        }
    }

    // The path is written under the lock only, so a record that names a file and can be locked has no writer.
    private fun open(
        record: Path,
        staging: Path,
    ): FileChannel? {
        var channel: FileChannel? = null
        try {
            Files.createDirectories(record.parent)
            channel = FileChannel.open(record, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
            if (channel.tryLock() != null) {
                val bytes = ByteBuffer.wrap(staging.toString().toByteArray())
                while (bytes.hasRemaining()) channel.write(bytes)
                return channel
            }
        } catch (e: IOException) {
            log.debug("localfs: no staging record for this upload: {}", e.toString())
        }
        quietly(record) { channel?.close() }
        quietly(record) { Files.deleteIfExists(record) }
        return null
    }

    fun sweep() {
        if (dir == null || !Files.isDirectory(dir)) return
        try {
            // A record of this process is never opened: on POSIX closing it again would drop the writer's lock.
            Files.newDirectoryStream(dir) { it !in live }.use { records -> records.forEach { quietly(it) { dropIfDead(it) } } }
        } catch (e: IOException) {
            log.debug("localfs: cannot read the staging records: {}", e.toString())
        } catch (e: DirectoryIteratorException) {
            log.debug("localfs: cannot read the staging records: {}", e.toString())
        }
    }

    private fun dropIfDead(record: Path) {
        FileChannel.open(record, StandardOpenOption.READ, StandardOpenOption.WRITE).use { channel ->
            val locked =
                try {
                    channel.tryLock() != null
                } catch (_: OverlappingFileLockException) {
                    false
                }
            if (!locked) return
            stagingNamedBy(channel)?.let {
                Files.deleteIfExists(it)
                log.debug("localfs: removed the staging file {} of an upload whose process is gone", it.fileName)
            }
            Files.deleteIfExists(record)
        }
    }

    private fun stagingNamedBy(channel: FileChannel): Path? {
        val bytes = ByteBuffer.allocate(channel.size().coerceAtMost(MAX_RECORD_BYTES).toInt())
        do {
            val read = channel.read(bytes)
        } while (read > 0)
        val staging =
            try {
                Path.of(String(bytes.array(), 0, bytes.position())).normalize()
            } catch (_: InvalidPathException) {
                return null
            }
        val ours = staging.startsWith(root) && staging != root && isUploadStagingName(staging.fileName.toString())
        return staging.takeIf { ours && Files.isRegularFile(it, LinkOption.NOFOLLOW_LINKS) }
    }

    private fun quietly(
        record: Path,
        step: () -> Unit,
    ) {
        try {
            step()
        } catch (e: IOException) {
            log.debug("localfs: staging record {}: {}", record.fileName, e.toString())
        }
    }

    companion object {
        const val DIR_NAME = "localfs-staging"
        private const val MAX_RECORD_BYTES = 256L * 1024

        private val live: MutableSet<Path> = ConcurrentHashMap.newKeySet()
    }
}
