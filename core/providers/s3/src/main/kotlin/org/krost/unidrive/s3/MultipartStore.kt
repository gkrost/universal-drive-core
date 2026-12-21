package org.krost.unidrive.s3

import kotlinx.serialization.Serializable
import org.krost.unidrive.io.ResumeSessionStore
import java.io.InputStream
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant

/**
 * The multipart uploads this profile has started and not finished, so an upload cut off half-way resumes with the
 * parts S3 already holds. An entry is only reused for the same local file, unchanged (size, mtime and plaintext
 * digest), split the same way (part size).
 *
 * One record per upload, each its own [ResumeSessionStore] file `<sha256(key)[0,32]>.json` under [dir], so a damaged
 * record costs that one upload and a lookup reads only its own record. The key inside is compared too, so a digest
 * prefix two keys share can never hand one key's upload to the other.
 *
 * Old `<sha256(key)>.upload` properties files in the same folder are converted on first use (see [migrate]).
 */
internal class MultipartStore(
    private val dir: Path,
    private val openLegacy: (Path) -> InputStream = { Files.newInputStream(it) },
) {
    data class Pending(
        val key: String,
        val uploadId: String,
        val localPath: String,
        val size: Long,
        val mtimeMillis: Long,
        val partSize: Long,
        val proofSha256: String? = null,
    )

    data class Migration(
        val converted: Int,
        val unreadable: List<String>,
    )

    @Serializable
    internal data class Stored(
        val key: String,
        val uploadId: String,
        val localPath: String,
        val size: Long,
        val mtimeMillis: Long,
        val partSize: Long,
        val proofSha256: String? = null,
        val savedAtMillis: Long,
    ) {
        fun toPending() = Pending(key, uploadId, localPath, size, mtimeMillis, partSize, proofSha256)
    }

    private var migrated = false

    @Volatile
    var migration: Migration? = null
        private set

    @Synchronized
    fun find(key: String): Pending? {
        ensureMigrated()
        return storeOf(fileNameOf(key)).load()[key]?.toPending()
    }

    @Synchronized
    fun all(): List<Pending> {
        ensureMigrated()
        return records().map { it.toPending() }
    }

    /** The records not written since [cutoff] (a record's time is its last save, which a resumed upload renews). */
    @Synchronized
    fun olderThan(cutoff: Instant): List<Pending> {
        ensureMigrated()
        return records().filter { it.savedAtMillis < cutoff.toEpochMilli() }.map { it.toPending() }
    }

    @Synchronized
    fun save(pending: Pending) {
        ensureMigrated()
        write(
            Stored(
                pending.key, pending.uploadId, pending.localPath, pending.size, pending.mtimeMillis, pending.partSize, pending.proofSha256,
                System.currentTimeMillis(),
            ),
        )
    }

    @Synchronized
    fun remove(key: String) {
        Files.deleteIfExists(dir.resolve(fileNameOf(key)))
    }

    private fun ensureMigrated() {
        if (migrated) return
        migrate()
        migrated = true
    }

    private fun fileNameOf(key: String): String = SigV4Signer.sha256Hex(key.toByteArray(Charsets.UTF_8)).take(32) + RECORD_SUFFIX

    // A torn file is moved aside by the store (with a WARN) and reads as empty.
    private fun storeOf(fileName: String) = ResumeSessionStore(dir, Stored.serializer(), fileName = fileName)

    private fun write(record: Stored) {
        Files.createDirectories(dir)
        storeOf(fileNameOf(record.key)).replace(mapOf(record.key to record))
    }

    private fun records(): List<Stored> {
        if (!Files.isDirectory(dir)) return emptyList()
        val names = Files.list(dir).use { files -> files.map { it.fileName.toString() }.filter { it.endsWith(RECORD_SUFFIX) }.sorted().toList() }
        return names.flatMap { storeOf(it).load().values }
    }

    // Safe to run again at any point: a record is written BEFORE its old file is deleted (a crash leaves one or both,
    // never neither); when the key already has a record the newer wins and the old file goes either way; an unparseable
    // file is renamed to `<name>.corrupt`, so it neither blocks the others nor is re-parsed at every start.
    // An I/O exception leaves that old file and the ones after it for the next call.
    private fun migrate() {
        val legacy = LegacyMultipartRecords.files(dir)
        if (legacy.isEmpty()) return
        val unreadable = mutableListOf<Path>()
        var converted = 0
        for (file in legacy) {
            val record = LegacyMultipartRecords.read(file, openLegacy)
            if (record == null) {
                unreadable.add(file)
                continue
            }
            val held = storeOf(fileNameOf(record.key)).load()[record.key]
            if (held == null || held.savedAtMillis < record.savedAtMillis) {
                write(record)
                converted++
            }
            Files.deleteIfExists(file)
        }
        unreadable.forEach { LegacyMultipartRecords.setAside(it) }
        migration = Migration(converted, unreadable.map { it.fileName.toString() })
        log.info("S3 multipart records: {} converted to one file each, {} unreadable", converted, unreadable.size)
    }

    internal companion object {
        const val RECORD_SUFFIX = ".json"
        val log: org.slf4j.Logger = org.slf4j.LoggerFactory.getLogger(MultipartStore::class.java)
    }
}
