package org.krost.unidrive.internxt

import org.krost.unidrive.StoredObject
import org.krost.unidrive.internxt.model.InternxtFile
import org.krost.unidrive.internxt.model.tryParseInternxtInstant
import java.time.Instant

/**
 * What the Drive answers last said about a file's stored object, by uuid, so a download can skip the meta call (about
 * 160 ms per file, measured). Every answer that carries files records here, and the engine learns of files only through
 * them, so an entry is never older than the version asked for.
 *
 * - An answer older than the entry (by `updatedAt`) is ignored, so a slow listing cannot restore a replaced object.
 * - An answer without a usable object leaves a fence: no hint, and no older answer can fill one.
 * - A download falls back to the meta call when the hinted object is gone.
 *
 * Least recently used entries go past [capacity].
 */
internal class FileContentHints(
    private val capacity: Int = DEFAULT_CAPACITY,
) {
    private class Entry(
        val file: InternxtFile?,
        val updatedAt: Instant?,
    )

    private val entries =
        object : LinkedHashMap<String, Entry>(INITIAL_SLOTS, LOAD_FACTOR, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Entry>?): Boolean = size > capacity
        }

        /** Records one Drive answer. */
    fun record(file: InternxtFile) {
        val updatedAt = tryParseInternxtInstant(file.updatedAt)
        val hint = file.downloadHint()
        synchronized(entries) {
            val known = entries[file.uuid]
            if (known?.updatedAt != null && updatedAt != null && updatedAt.isBefore(known.updatedAt)) return
                        // A fence is lifted by a newer version only: the same version names the same dead object.
            val fencedAt = known?.updatedAt?.takeIf { known.file == null }
            if (fencedAt != null && updatedAt != null && !updatedAt.isAfter(fencedAt)) return
            entries[file.uuid] = Entry(hint, updatedAt)
        }
    }

    fun recordAll(files: Iterable<InternxtFile>) = files.forEach(::record)

        /**
     * Seeds the hint state.db kept over a restart. Only an id no answer of this run described gets one, as this run's
     * answers are never older than the row.
     */
    fun seed(
        uuid: String,
        storedObject: StoredObject,
    ) {
        val hint = InternxtFile(
            uuid = uuid,
            fileId = storedObject.id,
            size = storedObject.size.toString(),
            bucket = storedObject.bucket,
            encryptVersion = storedObject.encoding,
                        // The time string as sent: the parsed Instant would flip the version token's form.
            modificationTime = storedObject.modifiedRaw,
            updatedAt = storedObject.updatedAt?.toString(),
        )
        synchronized(entries) {
            if (entries.containsKey(uuid)) return
            entries[uuid] = Entry(hint, storedObject.updatedAt)
        }
    }

        /** The stored object last named for [uuid], or null. */
    fun get(uuid: String): InternxtFile? = synchronized(entries) { entries[uuid]?.file }

        /** It led to a missing object; a fence stays so an older answer cannot bring it back. */
    fun forget(uuid: String) {
        synchronized(entries) {
            val known = entries[uuid] ?: return
            entries[uuid] = Entry(null, known.updatedAt)
        }
    }

    internal fun size(): Int = synchronized(entries) { entries.size }

    private fun InternxtFile.downloadHint(): InternxtFile? {
        if (status != "EXISTS" || removed || deleted) return null
        val id = fileId?.takeIf { it.isNotBlank() } ?: return null
        val bucketName = bucket?.takeIf { it.isNotBlank() } ?: return null
        if (size?.toLongOrNull() == null) return null
        return InternxtFile(
            uuid = uuid,
            fileId = id,
            size = size,
            bucket = bucketName,
            encryptVersion = encryptVersion,
            modificationTime = modificationTime,
            updatedAt = updatedAt,
        )
    }

    companion object {
        const val DEFAULT_CAPACITY: Int = 20_000
        private const val INITIAL_SLOTS = 256
        private const val LOAD_FACTOR = 0.75f
    }
}
