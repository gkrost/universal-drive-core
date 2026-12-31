package org.krost.unidrive.engine

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.SqliteConnections
import org.krost.unidrive.sync.StateDatabase
import org.slf4j.Logger
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement

/**
 * gkrost/unidrive-cli#976: the change set of one mount enumeration ([RemoteEnumeration]), kept in a scratch SQLite file next to
 * state.db ([FILE_NAME]) instead of on the heap. The gather admits into it page by page and the merge reads it back in key-sorted
 * chunks ([sortedChunks]), so a pass over a drive of hundreds of thousands of items holds one page and one merge chunk of
 * [CloudItem]s, not the whole tree.
 *
 * It is the same map the gather built in memory, so nothing that reads it changes its outcome: the absence sweep, the expansion of a
 * folder tombstone, the renames, the alias map, the parent guard and the reap see every item as before. Its order is a
 * `LinkedHashMap`'s (insertion order; a put on a present key keeps its place), and [sortedChunks] is the order of `String.compareTo`
 * (a key is stored as its UTF-16 units, big-endian, which SQLite compares byte by byte), so the merge's chunks are the ones the
 * in-memory `sortedBy { it.key }.chunked(n)` made.
 *
 * The file is scratch: no journal, no sync, created empty for each pass (a file a crashed pass left is deleted first) and deleted
 * by [close]. An in-memory state.db spills to an in-memory database. One pass at a time (the enumeration's single-flight guard).
 * An iteration reads ahead a page of entries: a put during the iteration is not seen by the entries already read (no caller does
 * both).
 */
internal class SpilledChanges private constructor(
    private val conn: Connection,
    private val file: Path?,
) : AbstractMutableMap<String, CloudItem>(), AutoCloseable {
    private var count = 0

    // The insertion order (a LinkedHashMap's): a new key goes last.
    private var nextSeq = 0L

    private val selectItem = conn.prepareStatement("SELECT item FROM changes WHERE k = ?")
    private val insertItem = conn.prepareStatement("INSERT INTO changes(seq, k, item) VALUES (?, ?, ?)")
    private val updateItem = conn.prepareStatement("UPDATE changes SET item = ? WHERE k = ?")
    private val deleteItem = conn.prepareStatement("DELETE FROM changes WHERE k = ?")
    private val pageAfterSeq = conn.prepareStatement("SELECT seq, k, item FROM changes WHERE seq > ? ORDER BY seq LIMIT $ITERATION_PAGE")
    private val firstChunk = conn.prepareStatement("SELECT k, item FROM changes ORDER BY k LIMIT ?")
    private val chunkAfterKey = conn.prepareStatement("SELECT k, item FROM changes WHERE k > ? ORDER BY k LIMIT ?")

    // Test seams: the entries [sortedChunks] has read back so far, and each chunk as it is read.
    internal var chunkedOut = 0
        private set
    internal var onChunk: (Map<String, CloudItem>) -> Unit = {}

    override val size: Int get() = count

    override fun containsKey(key: String): Boolean = bytesAt(key) != null

    override fun get(key: String): CloudItem? = bytesAt(key)?.let(CloudItemCodec::decode)

    override fun put(
        key: String,
        value: CloudItem,
    ): CloudItem? {
        val old = get(key)
        val bytes = CloudItemCodec.encode(value)
        if (old == null) {
            insertItem.setLong(1, nextSeq++)
            insertItem.setBytes(2, keyBytes(key))
            insertItem.setBytes(3, bytes)
            insertItem.executeUpdate()
            count++
        } else {
            updateItem.setBytes(1, bytes)
            updateItem.setBytes(2, keyBytes(key))
            updateItem.executeUpdate()
        }
        return old
    }

    override fun remove(key: String): CloudItem? {
        val old = get(key) ?: return null
        deleteItem.setBytes(1, keyBytes(key))
        deleteItem.executeUpdate()
        count--
        return old
    }

    override fun clear() {
        conn.createStatement().use { it.executeUpdate("DELETE FROM changes") }
        count = 0
    }

    override val entries: MutableSet<MutableMap.MutableEntry<String, CloudItem>> =
        object : AbstractMutableSet<MutableMap.MutableEntry<String, CloudItem>>() {
            override val size: Int get() = count

            override fun add(element: MutableMap.MutableEntry<String, CloudItem>): Boolean = throw UnsupportedOperationException("put into the map")

            override fun iterator(): MutableIterator<MutableMap.MutableEntry<String, CloudItem>> = InsertionOrder()
        }

    /**
     * The entries in key order (`String.compareTo`), [rows] at a time: the chunks of the merge. Each chunk is read when the
     * sequence asks for it; the map must not change while the sequence runs.
     */
    fun sortedChunks(rows: Int): Sequence<Map<String, CloudItem>> =
        sequence {
            var after: ByteArray? = null
            while (true) {
                val stmt = after?.let { last -> chunkAfterKey.also { it.setBytes(1, last) } } ?: firstChunk
                stmt.setInt(if (after == null) 1 else 2, rows)
                val chunk = LinkedHashMap<String, CloudItem>()
                stmt.executeQuery().use { rs ->
                    while (rs.next()) {
                        val key = rs.getBytes(1)
                        after = key
                        chunk[keyOf(key)] = CloudItemCodec.decode(rs.getBytes(2))
                    }
                }
                if (chunk.isEmpty()) break
                chunkedOut += chunk.size
                onChunk(chunk)
                yield(chunk)
                if (chunk.size < rows) break
            }
        }

    override fun close() {
        for (stmt in listOf(selectItem, insertItem, updateItem, deleteItem, pageAfterSeq, firstChunk, chunkAfterKey)) runCatching { stmt.close() }
        runCatching { conn.close() }
        file?.let(::deleteFiles)
    }

    private fun bytesAt(key: String): ByteArray? {
        selectItem.setBytes(1, keyBytes(key))
        return selectItem.executeQuery().use { rs -> if (rs.next()) rs.getBytes(1) else null }
    }

    // An entry as read: decoded when its value is asked for.
    private inner class Spilled(
        override val key: String,
        private var bytes: ByteArray?,
    ) : MutableMap.MutableEntry<String, CloudItem> {
        private var item: CloudItem? = null

        override val value: CloudItem
            get() = item ?: CloudItemCodec.decode(checkNotNull(bytes)).also { item = it; bytes = null }

        override fun setValue(newValue: CloudItem): CloudItem {
            val old = value
            put(key, newValue)
            item = newValue
            return old
        }
    }

    // Insertion order, a page of entries at a time; remove() deletes the entry last returned.
    private inner class InsertionOrder : MutableIterator<MutableMap.MutableEntry<String, CloudItem>> {
        private val page = ArrayDeque<Spilled>()
        private var afterSeq = -1L
        private var exhausted = false
        private var last: Spilled? = null

        override fun hasNext(): Boolean {
            if (page.isEmpty() && !exhausted) read(pageAfterSeq)
            return page.isNotEmpty()
        }

        override fun next(): MutableMap.MutableEntry<String, CloudItem> {
            if (!hasNext()) throw NoSuchElementException()
            return page.removeFirst().also { last = it }
        }

        override fun remove() {
            val entry = checkNotNull(last) { "next() first" }
            last = null
            remove(entry.key)
        }

        private fun read(stmt: PreparedStatement) {
            stmt.setLong(1, afterSeq)
            var rows = 0
            stmt.executeQuery().use { rs ->
                while (rs.next()) {
                    afterSeq = rs.getLong(1)
                    page.addLast(Spilled(keyOf(rs.getBytes(2)), rs.getBytes(3)))
                    rows++
                }
            }
            exhausted = rows < ITERATION_PAGE
        }
    }

    companion object {
        /** The scratch file of a pass, next to state.db. */
        const val FILE_NAME: String = "enumeration-spill.db"

        // Entries one step of an iteration reads ahead.
        private const val ITERATION_PAGE = 256

        /** An empty change set for one pass, in [FILE_NAME] next to [db]'s file (in memory for an in-memory [db]). */
        fun nextTo(
            db: StateDatabase,
            log: Logger,
        ): SpilledChanges {
            val file = if (db.inMemory) null else db.file.resolveSibling(FILE_NAME)
            file?.let(::deleteFiles)
            val c = SqliteConnections.open(db.connector, file, SqliteConnections.Settings(synchronous = null, wal = false), log)
            var ready = false
            try {
                c.createStatement().use { stmt ->
                    stmt.execute("PRAGMA journal_mode=OFF")
                    stmt.execute("PRAGMA synchronous=OFF")
                    stmt.execute("PRAGMA locking_mode=EXCLUSIVE")
                    stmt.executeUpdate("CREATE TABLE changes (seq INTEGER PRIMARY KEY, k BLOB NOT NULL UNIQUE, item BLOB NOT NULL)")
                }
                // The listing of the drive is the current user's only, like state.db.
                file?.let { SqliteConnections.restrictSidecars(db.connector, it, includeMainFile = true, log = log) }
                return SpilledChanges(c, file).also { ready = true }
            } finally {
                if (!ready) {
                    runCatching { c.close() }
                    file?.let(::deleteFiles)
                }
            }
        }

        private fun deleteFiles(file: Path) {
            for (path in listOf(file) + StateDatabase.sidecarNames(file.fileName.toString()).map(file::resolveSibling)) {
                runCatching { Files.deleteIfExists(path) }
            }
        }

        // A key as its UTF-16 units, big-endian: SQLite compares BLOBs byte by byte, which is String.compareTo's order, and
        // every char comes back as it was (a lone surrogate included).
        internal fun keyBytes(key: String): ByteArray {
            val bytes = ByteArray(key.length * 2)
            for (i in key.indices) {
                val unit = key[i].code
                bytes[2 * i] = (unit shr 8).toByte()
                bytes[2 * i + 1] = unit.toByte()
            }
            return bytes
        }

        internal fun keyOf(bytes: ByteArray): String =
            String(CharArray(bytes.size / 2) { i -> (((bytes[2 * i].toInt() and 0xff) shl 8) or (bytes[2 * i + 1].toInt() and 0xff)).toChar() })
    }
}
