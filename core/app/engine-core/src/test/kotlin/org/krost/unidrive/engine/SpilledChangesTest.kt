package org.krost.unidrive.engine

import org.krost.unidrive.CloudItem
import org.krost.unidrive.StoredObject
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.lang.reflect.Modifier
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermission
import java.time.Instant
import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#976: the enumeration's change set on disk ([SpilledChanges]) is the map the gather built in memory: the same
 * entries in the same order, the merge's chunks in `sortedBy { it.key }.chunked(n)` order, every field of an item kept, and a
 * scratch file that lives exactly as long as its pass.
 */
class SpilledChangesTest {
    private lateinit var tmp: Path
    private lateinit var db: StateDatabase
    private val log = LoggerFactory.getLogger(SpilledChangesTest::class.java)

    @BeforeTest
    fun setUp() {
        tmp = TestScratch.directory("unidrive-976-spill")
        db = StateDatabase(tmp.resolve("state.db"))
        db.initialize()
    }

    @AfterTest
    fun tearDown() {
        db.close()
        tmp.toFile().deleteRecursively()
    }

    private val spillFile get() = tmp.resolve(SpilledChanges.FILE_NAME)

    private fun item(
        id: String,
        path: String,
        deleted: Boolean = false,
    ) = CloudItem(
        id = id,
        name = path.substringAfterLast('/'),
        path = path,
        size = 3,
        isFolder = false,
        modified = null,
        created = null,
        hash = "h-$id",
        mimeType = null,
        deleted = deleted,
    )

    @Test
    fun `the spill keeps a LinkedHashMap's entries and order through puts, re-puts, removes and iterator removes`() {
        SpilledChanges.nextTo(db, log).use { spill ->
            val expected = LinkedHashMap<String, CloudItem>()
            val random = Random(976)
            repeat(600) { step ->
                val key = "/k${random.nextInt(40)}"
                when (random.nextInt(6)) {
                    0, 1, 2 -> assertEquals(expected.put(key, item("i$step", key)), spill.put(key, item("i$step", key)), "put $key")
                    3 -> assertEquals(expected.remove(key), spill.remove(key), "remove $key")
                    4 -> {
                        val drop = random.nextInt(40)
                        expected.entries.removeAll { it.key.endsWith("$drop") }
                        spill.entries.removeAll { it.key.endsWith("$drop") }
                    }
                    else -> assertEquals(expected[key], spill[key], "get $key")
                }
                assertEquals(expected.size, spill.size, "size after step $step")
                assertEquals(expected.containsKey(key), spill.containsKey(key))
            }
            assertEquals(expected.toList(), spill.toList(), "every entry, in insertion order")
            spill.clear()
            assertEquals(0, spill.size)
            assertEquals(emptyList(), spill.toList())
        }
    }

    @Test
    fun `an iteration over more entries than one read-ahead page visits each entry once`() {
        SpilledChanges.nextTo(db, log).use { spill ->
            val keys = (0 until 1_000).map { "/f%04d".format(999 - it) }
            keys.forEach { spill[it] = item(it, it) }
            assertEquals(keys, spill.keys.toList())
            assertEquals(keys, spill.values.map { it.path })
        }
    }

    @Test
    fun `the merge chunks are the in-memory sortedBy key chunked chunks, surrogates and prefixes included`() {
        // U+FF5E sorts above a surrogate pair's high unit (U+D83D) in String.compareTo, below it in code-point (UTF-8) order.
        val keys =
            listOf(
                "/A", "/A/x", "/A-b", "/A/sub/b", "/a", "/～full", "/😀smile", "/lone\uD800", "/lone", "/é", "/é",
                "/", "/Z", "/A/x/y",
            )
        SpilledChanges.nextTo(db, log).use { spill ->
            keys.forEach { spill[it] = item(it, it) }
            for (rows in listOf(1, 2, 3, 5, keys.size, keys.size + 4)) {
                val expected = keys.associateWith { item(it, it) }.entries.sortedBy { it.key }.chunked(rows).map { chunk -> chunk.associate { it.key to it.value } }
                val chunks = spill.sortedChunks(rows).toList()
                assertEquals(expected, chunks, "chunks of $rows")
                assertEquals(expected.map { it.keys.toList() }, chunks.map { it.keys.toList() }, "the order inside each chunk ($rows)")
            }
            assertEquals(keys.size * 6, spill.chunkedOut)
        }
    }

    @Test
    fun `a key with a lone surrogate comes back as it went in`() {
        SpilledChanges.nextTo(db, log).use { spill ->
            val key = "/bad\uDC00name"
            spill[key] = item("x", key)
            assertEquals(listOf(key), spill.keys.toList())
            assertEquals(key, spill.getValue(key).path)
            assertEquals(key, SpilledChanges.keyOf(SpilledChanges.keyBytes(key)))
        }
    }

    @Test
    fun `an item comes back with every field it went in with`() {
        val full =
            CloudItem(
                id = "id\uD800",
                name = "né",
                path = "/p/né",
                size = Long.MAX_VALUE,
                isFolder = true,
                modified = Instant.parse("2026-11-11T09:00:00.123456789Z"),
                created = Instant.ofEpochSecond(-5, 7),
                hash = "hash",
                mimeType = "text/plain",
                deleted = true,
                hydrated = false,
                parentId = "parent",
                accessRevoked = true,
                nameOverridden = true,
                trashed = true,
                version = "etag",
                keptBoth = true,
                contentId = "content",
                backup = true,
                sentSha256 = "sha",
                storedObject = StoredObject(id = "obj", bucket = "bucket", encoding = "enc", size = 9, modifiedRaw = "raw", updatedAt = Instant.EPOCH),
            )
        val bare = item("", "")
        val partialObject = full.copy(storedObject = StoredObject(id = "obj", bucket = "b", size = 0))
        for (it in listOf(full, bare, partialObject, full.copy(hydrated = true, isFolder = false))) assertEquals(it, CloudItemCodec.decode(CloudItemCodec.encode(it)))
    }

    @Test
    fun `the codec knows every field of CloudItem and StoredObject`() {
        // A new field fails here first: add it to CloudItemCodec (and its round trip above), then count it.
        fun fields(type: Class<*>) = type.declaredFields.count { !Modifier.isStatic(it.modifiers) }
        assertEquals(21, fields(CloudItem::class.java), "CloudItem's fields")
        assertEquals(6, fields(StoredObject::class.java), "StoredObject's fields")
    }

    @Test
    fun `a spill file a crashed pass left is replaced by an empty one`() {
        Files.write(spillFile, "not a database".toByteArray())
        Files.write(tmp.resolve(SpilledChanges.FILE_NAME + "-journal"), "junk".toByteArray())

        SpilledChanges.nextTo(db, log).use { spill ->
            assertEquals(0, spill.size)
            spill["/a"] = item("a", "/a")
            assertEquals(1, spill.size)
        }
        assertFalse(Files.exists(tmp.resolve(SpilledChanges.FILE_NAME + "-journal")))
    }

    @Test
    fun `the spill file exists for its pass only and is the owner's alone`() {
        val spill = SpilledChanges.nextTo(db, log)
        spill["/a"] = item("a", "/a")
        assertTrue(Files.exists(spillFile), "the pass's change set is on disk")
        if (Files.getFileAttributeView(spillFile, java.nio.file.attribute.PosixFileAttributeView::class.java) != null) {
            assertEquals(setOf(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE), Files.getPosixFilePermissions(spillFile))
        }
        spill.close()
        assertFalse(Files.exists(spillFile), "closed with its pass")
        spill.close() // a second close is harmless
        assertFailsWith<java.sql.SQLException> { spill["/a"] }
    }

    @Test
    fun `an in-memory state database spills to memory and writes no file`() {
        val memory = StateDatabase(tmp.resolve("other").resolve("state.db"), inMemory = true)
        memory.initialize()
        try {
            SpilledChanges.nextTo(memory, log).use { spill ->
                spill["/a"] = item("a", "/a")
                assertEquals("/a", spill["/a"]?.path)
            }
            assertFalse(Files.exists(tmp.resolve("other").resolve(SpilledChanges.FILE_NAME)))
        } finally {
            memory.close()
        }
    }

    @Test
    fun `a removed key reads absent and a put after it goes last`() {
        SpilledChanges.nextTo(db, log).use { spill ->
            spill["/a"] = item("a", "/a")
            spill["/b"] = item("b", "/b")
            assertEquals("a", spill.remove("/a")?.id)
            assertNull(spill.remove("/a"))
            assertNull(spill["/a"])
            spill["/a"] = item("a2", "/a")
            assertEquals(listOf("/b", "/a"), spill.keys.toList())
        }
    }

    @Test
    fun `a pass holds its scratch file's lock from its first put on`() {
        SpilledChanges.nextTo(db, log).use { spill ->
            spill["/a"] = item("a", "/a")
            spill["/b"] = item("b", "/b")
            assertFailsWith<java.sql.SQLException> { rowsReadByAnotherConnection(spillFile) }
            assertEquals(listOf("/a", "/b"), spill.keys.toList())
        }
    }

    @Test
    fun `a failed pass leaves no scratch file and no lock on the next one`() {
        lateinit var oldInode: Path
        assertFailsWith<IllegalStateException> {
            SpilledChanges.nextTo(db, log).use { spill ->
                spill["/a"] = item("a", "/a")
                oldInode = tmp.resolve(SpilledChanges.FILE_NAME + "-failed")
                Files.createLink(oldInode, spillFile)
                error("the listing failed")
            }
        }
        assertFalse(Files.exists(spillFile))
        assertEquals(1, rowsReadByAnotherConnection(oldInode), "the old inode reads: the failed pass closed its connection")
        SpilledChanges.nextTo(db, log).use { spill ->
            spill["/b"] = item("b", "/b")
            assertEquals(listOf("/b"), spill.keys.toList())
        }
        assertFalse(Files.exists(spillFile))
    }

    private fun rowsReadByAnotherConnection(file: Path): Int =
        java.sql.DriverManager.getConnection("jdbc:sqlite:$file").use { other ->
            other.createStatement().use { stmt ->
                stmt.execute("PRAGMA busy_timeout=0")
                stmt.executeQuery("SELECT COUNT(*) FROM changes").use { rs -> rs.getInt(1) }
            }
        }

    @Test
    fun `empty, very long and surrogate strings read back equal`() {
        val long = "x\uD800\uDC00é".repeat(100_000)
        val item = item("", "/$long").copy(hash = "", mimeType = null, version = long, contentId = "\uDC00")
        assertEquals(item, CloudItemCodec.decode(CloudItemCodec.encode(item)))
    }

    @Test
    fun `a record in the char-by-char layout reads as it was written`() {
        val bytes = java.io.ByteArrayOutputStream()
        java.io.DataOutputStream(bytes).use { out ->
            fun text(value: String?) {
                out.writeInt(value?.length ?: -1)
                value?.forEach { out.writeChar(it.code) }
            }
            listOf("id\uD800", "né", "/p/né").forEach(::text)
            out.writeLong(3)
            out.writeBoolean(false)
            out.writeBoolean(false)
            listOf("h-id\uD800", null).forEach(::text)
            out.writeInt(4)
            listOf(null, "", null, null).forEach(::text)
            out.writeBoolean(false)
        }
        val expected = item("id\uD800", "/p/né").copy(version = "")
        assertEquals(expected, CloudItemCodec.decode(bytes.toByteArray()))
    }

    @Test
    fun `a truncated record fails wherever it was cut`() {
        val bytes = CloudItemCodec.encode(item("a", "/a"))
        for (length in bytes.indices) assertFailsWith<java.io.EOFException>("cut at $length") { CloudItemCodec.decode(bytes.copyOf(length)) }
    }

    @Test
    fun `a string length beyond the record fails before anything that long is allocated`() {
        for (length in listOf(Int.MAX_VALUE, Int.MAX_VALUE / 2 + 1, 4, 3)) {
            val bytes = java.nio.ByteBuffer.allocate(8).putInt(length).putInt(0).array()
            assertFailsWith<java.io.EOFException>("length $length") { CloudItemCodec.decode(bytes) }
        }
    }
}
