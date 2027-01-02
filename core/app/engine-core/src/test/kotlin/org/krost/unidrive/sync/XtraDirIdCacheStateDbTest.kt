package org.krost.unidrive.sync

import org.krost.unidrive.testing.TestScratch
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class XtraDirIdCacheStateDbTest {
    private lateinit var dir: Path
    private lateinit var dbFile: Path
    private lateinit var db: StateDatabase

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("unidrive-xtra-dir-ids")
        dbFile = dir.resolve("state.db")
        db = StateDatabase(dbFile).also { it.initialize() }
    }

    @AfterTest
    fun tearDown() {
        db.close()
    }

    @Test
    fun `cached dir ids survive close and reopen without schema version bump`() {
        val versionBefore =
            db.conn.createStatement().use { st ->
                st.executeQuery("SELECT value FROM sync_state WHERE key = 'schema_version'").use { rs ->
                    if (rs.next()) rs.getString(1).toInt() else -1
                }
            }
        assertEquals(StateDatabase.SCHEMA_VERSION, versionBefore)

        XtraDirIdCacheStore.put(db.conn, "/docs", "dir-1")
        XtraDirIdCacheStore.put(db.conn, "/docs/sub/", "dir-2")
        XtraDirIdCacheStore.put(db.conn, "/docs", "dir-1-updated")

        db.close()
        db = StateDatabase(dbFile).also { it.initialize() }

        assertEquals("dir-1-updated", XtraDirIdCacheStore.get(db.conn, "/docs"))
        assertEquals("dir-2", XtraDirIdCacheStore.get(db.conn, "/docs/sub"))
        assertEquals(mapOf("/docs" to "dir-1-updated", "/docs/sub" to "dir-2"), XtraDirIdCacheStore.loadAll(db.conn))
    }

    @Test
    fun `invalidate subtree removes path and descendants only`() {
        XtraDirIdCacheStore.put(db.conn, "/docs", "dir-1")
        XtraDirIdCacheStore.put(db.conn, "/docs/2026", "dir-2")
        XtraDirIdCacheStore.put(db.conn, "/docs-other", "dir-3")

        val removed = XtraDirIdCacheStore.invalidateSubtree(db.conn, "/docs")

        assertEquals(2, removed)
        assertNull(XtraDirIdCacheStore.get(db.conn, "/docs"))
        assertNull(XtraDirIdCacheStore.get(db.conn, "/docs/2026"))
        assertEquals("dir-3", XtraDirIdCacheStore.get(db.conn, "/docs-other"))
    }

    @Test
    fun `rename subtree moves path and descendants without touching siblings`() {
        XtraDirIdCacheStore.put(db.conn, "/docs", "dir-1")
        XtraDirIdCacheStore.put(db.conn, "/docs/sub", "dir-2")
        XtraDirIdCacheStore.put(db.conn, "/docs-keep", "dir-3")

        val moved = XtraDirIdCacheStore.renameSubtree(db.conn, "/docs", "/archive")

        assertEquals(2, moved)
        assertNull(XtraDirIdCacheStore.get(db.conn, "/docs"))
        assertNull(XtraDirIdCacheStore.get(db.conn, "/docs/sub"))
        assertEquals("dir-1", XtraDirIdCacheStore.get(db.conn, "/archive"))
        assertEquals("dir-2", XtraDirIdCacheStore.get(db.conn, "/archive/sub"))
        assertEquals("dir-3", XtraDirIdCacheStore.get(db.conn, "/docs-keep"))
    }

    @Test
    fun `a trailing space names a different folder`() {
        XtraDirIdCacheStore.put(db.conn, "/docs ", "spaced")

        assertNull(XtraDirIdCacheStore.get(db.conn, "/docs"))
        assertEquals("spaced", XtraDirIdCacheStore.get(db.conn, "/docs "))
    }

    @Test
    fun `empty table returns null and invalidating unknown path is a no op`() {
        assertNull(XtraDirIdCacheStore.get(db.conn, "/missing"))
        assertTrue(XtraDirIdCacheStore.loadAll(db.conn).isEmpty())
        assertEquals(0, XtraDirIdCacheStore.invalidateSubtree(db.conn, "/missing"))
        assertEquals(0, XtraDirIdCacheStore.renameSubtree(db.conn, "/missing", "/other"))
    }
}
