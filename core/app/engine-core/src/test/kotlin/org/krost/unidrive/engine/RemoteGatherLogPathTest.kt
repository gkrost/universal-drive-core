package org.krost.unidrive.engine

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import org.krost.unidrive.CloudItem
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1161 (S7, `engine-core` group): the WARN lines of [RemoteGather] name a cloud path, a file name or the local
 * place of a kept twin only as their `LogPath` hash — the collision line and the rename lines, the refused path,
 * and the restore-suspected list. The clear paths stay on the DEBUG lines beside them; the console surface
 * (`listener.onWarning`) keeps its clear text, which waits for the owner's word on the issue. The tests run on
 * whatever key the process holds, which is enough to prove the hash within one process.
 */
class RemoteGatherLogPathTest {
    private lateinit var tmp: Path
    private lateinit var db: StateDatabase
    private val logger = LoggerFactory.getLogger(RemoteGatherLogPathTest::class.java) as Logger
    private val appender = ListAppender<ILoggingEvent>()
    private val consoleWarnings = mutableListOf<String>()

    @BeforeTest
    fun setUp() {
        tmp = TestScratch.directory("unidrive-gather-logpath")
        db = StateDatabase(tmp.resolve("state.db"))
        db.initialize()
        appender.start()
        logger.addAppender(appender)
    }

    @AfterTest
    fun tearDown() {
        logger.detachAppender(appender)
        appender.stop()
        db.close()
        tmp.toFile().deleteRecursively()
    }

    private fun gather(scope: List<String> = emptyList()) =
        RemoteGather(
            provider = FakeViewProvider(kinds = emptySet()),
            db = db,
            guard =
                RemoteOperationGuard(
                    standingScope = scope,
                    syncPaths = emptyList(),
                    excludePatterns = emptyList(),
                    maxConcurrentTransfers = 2,
                    matchesGlob = { _, _ -> false },
                ),
            options = RemoteGather.Options(providerId = "test"),
            listener =
                object : RemoteGather.Listener {
                    override fun onWarning(message: String) {
                        consoleWarnings += message
                    }
                },
            log = logger,
        )

    private fun warns(): List<String> = appender.list.filter { it.level == Level.WARN }.map { it.formattedMessage }

    private fun infos(): List<String> = appender.list.filter { it.level == Level.INFO }.map { it.formattedMessage }

    private fun debugs(): List<String> = appender.list.filter { it.level == Level.DEBUG }.map { it.formattedMessage }

    private fun item(
        id: String,
        path: String,
        folder: Boolean = false,
    ) = CloudItem(
        id = id,
        name = path.substringAfterLast('/'),
        path = path,
        size = if (folder) 0 else 5,
        isFolder = folder,
        modified = null,
        created = null,
        hash = if (folder) null else "h-$id",
        mimeType = null,
    )

    private fun seed(
        path: String,
        id: String,
        folder: Boolean,
    ) = db.upsertEntry(
        SyncEntry(
            path = path,
            remoteId = id,
            remoteHash = if (folder) null else "h-$id",
            remoteSize = if (folder) 0 else 5,
            remoteModified = null,
            localMtime = null,
            localSize = null,
            isFolder = folder,
            isPinned = false,
            isHydrated = false,
            lastSynced = Instant.parse("2026-03-01T00:00:00Z"),
        ),
    )

    // ---- the collision line (reportCollisions) ----

    @Test
    fun `a remote collision warns with the path and the kept twin's place hashed`() {
        val record = RemoteGather.CollisionRecord(item("w", "/dup.txt"))
        record.losers += item("l", "/dup.txt")
        record.placedAs["l"] = "/dup (copy).txt"

        gather().reportCollisions(mapOf("/dup.txt" to record), dryRun = false)

        val warn = warns().single()
        assertTrue(warn.contains(LogPath.of("/dup.txt")), warn)
        assertFalse(warn.contains("/dup.txt"), warn)
        assertTrue(warn.contains(LogPath.of("/dup (copy).txt")), warn)
        assertFalse(warn.contains("/dup (copy).txt"), warn)
        assertTrue(warn.contains("keeping id="), warn)
    }

    @Test
    fun `a remote collision logs the clear path and the clear place at debug`() {
        val record = RemoteGather.CollisionRecord(item("w", "/dup.txt"))
        record.losers += item("l", "/dup.txt")
        record.placedAs["l"] = "/dup (copy).txt"

        gather().reportCollisions(mapOf("/dup.txt" to record), dryRun = false)

        val debug = debugs().single { "Remote path collision" in it }
        assertTrue(debug.contains("/dup.txt"), debug)
        assertTrue(debug.contains("/dup (copy).txt"), debug)
    }

    @Test
    fun `the console surface of a collision keeps the clear text`() {
        val record = RemoteGather.CollisionRecord(item("w", "/dup.txt"))
        record.losers += item("l", "/dup.txt")
        record.placedAs["l"] = "/dup (copy).txt"

        gather().reportCollisions(mapOf("/dup.txt" to record), dryRun = false)

        assertTrue(consoleWarnings.single().contains("/dup.txt"))
    }

    // ---- the refused path (resolveItemPath) ----

    @Test
    fun `a refused remote path warns with the path hashed`() {
        gather().resolveItemPath(item("1", "/a/../victim.txt"))

        val warn = warns().single()
        assertTrue(warn.contains(LogPath.of("/a/../victim.txt")), warn)
        assertFalse(warn.contains("/a/../victim.txt"), warn)
        assertTrue(warn.contains("'..'"), warn)
    }

    @Test
    fun `a refused remote path logs the clear path at debug`() {
        gather().resolveItemPath(item("1", "/a/../victim.txt"))

        assertTrue(debugs().single { "Refusing remote item" in it }.contains("/a/../victim.txt"))
    }

    // ---- the folder-rename lines (moveRenamedFolders) ----

    @Test
    fun `a rename onto an unrenaming row warns with both paths hashed`() {
        seed("/a", "A", folder = true)
        seed("/x", "X", folder = true)

        gather().moveRenamedFolders(mapOf("/x" to item("A", "/x", folder = true)), emptyMap())

        val warn = warns().single { "another row is at" in it }
        assertTrue(warn.contains(LogPath.of("/a")), warn)
        assertFalse(warn.contains("/a"), warn)
        assertTrue(warn.contains(LogPath.of("/x")), warn)
        assertFalse(warn.contains("/x"), warn)
    }

    @Test
    fun `a rename onto an unrenaming row logs both clear paths at debug`() {
        seed("/a", "A", folder = true)
        seed("/x", "X", folder = true)

        gather().moveRenamedFolders(mapOf("/x" to item("A", "/x", folder = true)), emptyMap())

        assertTrue(debugs().any { "another row is at" in it && "/a" in it && "/x" in it })
    }

    @Test
    fun `a rename that does not land warns with both paths hashed`() {
        seed("/a", "A", folder = true)

        // The delta path is not in NFC: the row lands at the composed name, the rename's own destination spelling
        // never matches, so the landing is refused ("still occupied").
        val decomposed = "/a\u0308x"
        gather().moveRenamedFolders(mapOf(decomposed to item("A", decomposed, folder = true)), emptyMap())

        val warn = warns().single { "still occupied" in it }
        assertTrue(warn.contains(LogPath.of("/a")), warn)
        assertFalse(warn.contains("/a"), warn)
        assertTrue(warn.contains(LogPath.of(decomposed)), warn)
        assertFalse(warn.contains(decomposed), warn)
    }

    @Test
    fun `a rename that does not land logs both clear paths at debug`() {
        seed("/a", "A", folder = true)
        val decomposed = "/a\u0308x"

        gather().moveRenamedFolders(mapOf(decomposed to item("A", decomposed, folder = true)), emptyMap())

        val debug = debugs().single { "still occupied" in it }
        assertTrue(debug.contains("/a"), debug)
        assertTrue(debug.contains(decomposed), debug)
    }

    // Two renames block each other (each destination inside the other's tree); the first park is refused because
    // every parking name of /q is taken, which is what holds /q and leaves the other rename parked for ever.
    private fun blockedRenames(): Map<String, CloudItem> =
        mapOf("/p/inner2" to item("Q", "/p/inner2", folder = true), "/q/inner" to item("P", "/q/inner", folder = true))

    private fun seedBlockedRenames() {
        seed("/p", "P", folder = true)
        seed("/q", "Q", folder = true)
        seed("/q.unidrive-rename", "p0", folder = true)
        for (n in 1 until 100) seed("/q.unidrive-rename.$n", "p$n", folder = true)
    }

    @Test
    fun `a rename that cannot be parked warns with both paths hashed`() {
        seedBlockedRenames()

        gather().moveRenamedFolders(blockedRenames(), emptyMap())

        val warn = warns().single { "still a folder this delta renames" in it && LogPath.of("/p/inner2") in it }
        assertTrue(warn.contains(LogPath.of("/q")), warn)
        assertFalse(warn.contains("/q"), warn)
        assertTrue(warn.contains(LogPath.of("/p/inner2")), warn)
        assertFalse(warn.contains("/p/inner2"), warn)
    }

    @Test
    fun `a rename that cannot be parked logs both clear paths at debug`() {
        seedBlockedRenames()

        gather().moveRenamedFolders(blockedRenames(), emptyMap())

        val debug = debugs().single { "still a folder this delta renames" in it && "/p/inner2" in it }
        assertTrue(debug.contains("/q"), debug)
        assertTrue(debug.contains("/p/inner2"), debug)
    }

    @Test
    fun `a rename left pending at the end of the steps warns with its path hashed`() {
        seedBlockedRenames()

        gather().moveRenamedFolders(blockedRenames(), emptyMap())

        val from = db.getEntryByRemoteId("P")?.path
        val warn = warns().last { "still a folder this delta renames" in it }
        assertTrue(warn.contains(LogPath.of("/q/inner")), warn)
        assertFalse(warn.contains("/q/inner"), warn)
        assertTrue(warn.contains(LogPath.of(from!!)), warn)
        assertFalse(warn.contains(from), warn)
    }

    @Test
    fun `a rename left pending at the end of the steps logs both clear paths at debug`() {
        seedBlockedRenames()

        gather().moveRenamedFolders(blockedRenames(), emptyMap())

        val from = db.getEntryByRemoteId("P")?.path
        val debug = debugs().last { "still a folder this delta renames" in it }
        assertTrue(debug.contains("/q/inner"), debug)
        assertTrue(debug.contains(from!!), debug)
    }

    // ---- the restore-suspected line (ownDeletesRemoved) ----

    private fun mountMerge(vararg items: CloudItem) {
        val map = items.associateBy { it.path }
        gather().updateRemoteEntries(map, emptyMap(), map, keepPendingUploads = true)
    }

    @Test
    fun `a restore-suspected hold-back warns with the paths hashed`() {
        seed("/g.txt", "m1", folder = false)
        db.markDeleted("/g.txt", mountDelete = true)

        mountMerge(item("m1", "/g.txt"))

        val warn = warns().single { "restore suspected" in it }
        assertTrue(warn.contains(LogPath.of("/g.txt")), warn)
        assertFalse(warn.contains("/g.txt"), warn)
    }

    @Test
    fun `a restore-suspected hold-back logs the clear paths at debug`() {
        seed("/g.txt", "m1", folder = false)
        db.markDeleted("/g.txt", mountDelete = true)

        mountMerge(item("m1", "/g.txt"))

        assertTrue(debugs().any { "restore suspected" in it && "/g.txt" in it })
    }

    // ---- the lines LogPathGuardTest cannot flag (their arguments are not named like a path) ----

    @Test
    fun `a narrowed scope is hashed at info and clear at debug`() {
        seed("/out.txt", "o", folder = false)

        gather(listOf("/Inbox", "/Work/Projects")).applyScopeTransition()

        val rest = ": stopped tracking 1 row(s); local files left in place"
        assertEquals("Sync scope narrowed to ${LogPath.of("/Inbox")},${LogPath.of("/Work/Projects")}$rest", infos().single())
        assertEquals("Sync scope narrowed to /Inbox,/Work/Projects$rest", debugs().single { "Sync scope" in it })
    }

    @Test
    fun `a widened scope is hashed at warn, clear at debug and clear on the console`() {
        db.setSyncState(ScopeTransition.TRACKED_SCOPE_KEY, "/Inbox")

        gather(listOf("/Inbox", "/Work")).applyScopeTransition()

        assertEquals("Sync scope widened to ${LogPath.of("/Inbox")},${LogPath.of("/Work")}: re-enumerating the drive.", warns().single())
        assertEquals("Sync scope widened to /Inbox,/Work: re-enumerating the drive.", debugs().single { "Sync scope" in it })
        assertEquals("Sync scope widened to [/Inbox, /Work]: re-enumerating the drive.", consoleWarnings.single())
    }

    @Test
    fun `a scope widened to the whole drive says so in words`() {
        db.setSyncState(ScopeTransition.TRACKED_SCOPE_KEY, "/Inbox")

        gather().applyScopeTransition()

        assertEquals("Sync scope widened to [whole drive]: re-enumerating the drive.", warns().single())
        assertEquals("Sync scope widened to [whole drive]: re-enumerating the drive.", consoleWarnings.single())
    }

    @Test
    fun `the keep-both name of a pending upload is hashed at info and clear at debug`() {
        seed("/x.txt", "id1", folder = false)
        val row = db.getEntry("/x.txt")!!
        db.upsertEntry(row.copy(path = "/n.txt", remoteId = null, remoteHash = null, localMtime = 1_000, localSize = 4, isHydrated = true, cacheBacked = true))

        mountMerge(item("id1", "/n.txt"))

        val aside = db.pendingUploadPaths().single()
        val line = "remote merge: a renamed item took the path of a pending upload; the upload goes on under "
        assertEquals(line + LogPath.of(aside), infos().single { line in it })
        assertEquals(line + aside, debugs().single { line in it })
    }
}
