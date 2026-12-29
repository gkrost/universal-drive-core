package org.krost.unidrive.tracking

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import org.krost.unidrive.CloudItem
import org.krost.unidrive.io.engineKey
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1161 (S7, `providers` group, sync-tracking): every WARN that names a live cloud path, a cloud file name
 * or a sync-root entry (the local mirror of the cloud name) names it only as its `LogPath` hash; the clear
 * path and the provider's message stay on the DEBUG line beside each WARN.
 */
class TrackingLogPathTest {
    private lateinit var workDir: Path
    private lateinit var syncRoot: Path
    private lateinit var dbPath: Path
    private lateinit var provider: FakeTrackingProvider

    private val permissive = BatchGuard(maxDeleteRatio = 1.0, maxDeleteAbsolute = Int.MAX_VALUE)

    private lateinit var engineAppender: ListAppender<ILoggingEvent>
    private lateinit var absenceAppender: ListAppender<ILoggingEvent>

    @BeforeTest
    fun setUp() {
        workDir = TestScratch.directory("tracking-logpath")
        syncRoot = workDir.resolve("sync-root").also { Files.createDirectories(it) }
        dbPath = workDir.resolve("tracking.db")
        provider = FakeTrackingProvider()
        engineAppender = attach(TrackingEngine::class.java)
        absenceAppender = attach(DeltaAbsence::class.java)
    }

    @AfterTest
    fun tearDown() {
        detach(TrackingEngine::class.java, engineAppender)
        detach(DeltaAbsence::class.java, absenceAppender)
        workDir.toFile().deleteRecursively()
    }

    private fun attach(type: Class<*>): ListAppender<ILoggingEvent> {
        val appender = ListAppender<ILoggingEvent>().also { it.start() }
        (LoggerFactory.getLogger(type) as Logger).addAppender(appender)
        return appender
    }

    private fun detach(
        type: Class<*>,
        appender: ListAppender<ILoggingEvent>,
    ) {
        (LoggerFactory.getLogger(type) as Logger).detachAppender(appender)
        appender.stop()
    }

    private fun line(
        appender: ListAppender<ILoggingEvent>,
        level: String,
        prefix: String,
    ): String =
        appender.list
            .firstOrNull { it.level.levelStr == level && it.formattedMessage.startsWith(prefix) }
            ?.formattedMessage
            ?: error("no $level starting '$prefix'; got ${appender.list.map { "${it.level}: ${it.formattedMessage}" }}")

    /** Downloads one remote file into the sync root, deletes the local copy, resets the cursor. */
    private fun seedAndDeleteLocal(remotePath: String) {
        provider.files[remotePath] = "payload".toByteArray()
        seed()
        Files.delete(syncRoot.resolve(remotePath.removePrefix("/")))
        clearCursor()
    }

    private fun seed(): TrackingSet {
        val tracking = SqliteTrackingSet(dbPath).also { it.initialize() }
        try {
            TrackingEngine(provider, tracking, syncRoot, batchGuard = permissive).syncOnce()
        } finally {
            tracking.close()
        }
        return tracking
    }

    private fun clearCursor() {
        val t = SqliteTrackingSet(dbPath).also { it.initialize() }
        try {
            t.saveDeltaCursor(null)
        } finally {
            t.close()
        }
    }

    // ── TrackingEngine: an apply failure names the path ─────────────────────────────────────

    @Test
    fun `a failed apply warns with the path hash and no clear path`() {
        seedAndDeleteLocal("/dead.txt")
        provider.failDeleteDirs += "/dead.txt"

        val tracking = SqliteTrackingSet(dbPath).also { it.initialize() }
        try {
            TrackingEngine(provider, tracking, syncRoot, batchGuard = permissive).syncOnce()
        } finally {
            tracking.close()
        }

        val warn = line(engineAppender, "WARN", "Apply failed for")
        assertFalse(warn.contains("dead.txt"), warn)
        assertTrue(warn.contains(LogPath.of("/dead.txt")), warn)
    }

    @Test
    fun `a failed apply names the path and the message at debug`() {
        seedAndDeleteLocal("/dead.txt")
        provider.failDeleteDirs += "/dead.txt"

        val tracking = SqliteTrackingSet(dbPath).also { it.initialize() }
        try {
            TrackingEngine(provider, tracking, syncRoot, batchGuard = permissive).syncOnce()
        } finally {
            tracking.close()
        }

        val debug = line(engineAppender, "DEBUG", "Apply failed for")
        assertTrue(debug.contains("/dead.txt"), debug)
        assertTrue(debug.contains("simulated folder-delete failure"), debug)
    }

    // ── TrackingEngine: a failed directory reap names the folder ────────────────────────────

    @Test
    fun `a failed directory reap warns with the path hash and no clear path`() {
        provider.failDeleteDirs += "/dir"
        seedAndDeleteLocal("/dir/x.bin")
        provider.dirs += listOf("/dir")

        val tracking = SqliteTrackingSet(dbPath).also { it.initialize() }
        try {
            TrackingEngine(provider, tracking, syncRoot, batchGuard = permissive).syncOnce()
        } finally {
            tracking.close()
        }

        val warn = line(engineAppender, "WARN", "Failed to reap empty directory")
        assertFalse(warn.contains("/dir"), warn)
        assertTrue(warn.contains(LogPath.of("/dir")), warn)
    }

    @Test
    fun `a failed directory reap names the folder and the message at debug`() {
        provider.failDeleteDirs += "/dir"
        seedAndDeleteLocal("/dir/x.bin")
        provider.dirs += listOf("/dir")

        val tracking = SqliteTrackingSet(dbPath).also { it.initialize() }
        try {
            TrackingEngine(provider, tracking, syncRoot, batchGuard = permissive).syncOnce()
        } finally {
            tracking.close()
        }

        val debug = line(engineAppender, "DEBUG", "Failed to reap empty directory")
        assertTrue(debug.contains("/dir"), debug)
        assertTrue(debug.contains("simulated folder-delete failure"), debug)
    }

    // ── TrackingEngine: an entry the walk cannot observe names it ───────────────────────────

    @Test
    fun `an unobservable entry warns with the path hash and no clear path`() {
        val locked = Files.createDirectories(syncRoot.resolve("sealed"))
        val restore = denyRead(locked)
        org.junit.Assume.assumeTrue("this platform cannot deny access to a directory", restore != null)

        try {
            val tracking = SqliteTrackingSet(dbPath).also { it.initialize() }
            try {
                TrackingEngine(provider, tracking, syncRoot, batchGuard = permissive).syncOnce()
            } finally {
                tracking.close()
            }

            val warn = line(engineAppender, "WARN", "Not observing")
            assertFalse(warn.contains("sealed"), warn)
            assertTrue(warn.contains(LogPath.of(engineKey(syncRoot.relativize(locked)))), warn)
        } finally {
            restore?.invoke()
            locked.toFile().deleteRecursively()
        }
    }

    @Test
    fun `an unobservable entry names the path at debug`() {
        val locked = Files.createDirectories(syncRoot.resolve("sealed"))
        val restore = denyRead(locked)
        org.junit.Assume.assumeTrue("this platform cannot deny access to a directory", restore != null)

        try {
            val tracking = SqliteTrackingSet(dbPath).also { it.initialize() }
            try {
                TrackingEngine(provider, tracking, syncRoot, batchGuard = permissive).syncOnce()
            } finally {
                tracking.close()
            }

            val debug = line(engineAppender, "DEBUG", "Not observing")
            assertTrue(debug.contains("sealed"), debug)
        } finally {
            restore?.invoke()
            locked.toFile().deleteRecursively()
        }
    }

    // ── TrackingEngine: two live remote items at one path name it ───────────────────────────

    @Test
    fun `two live items at one path warn with the path hash and no clear path`() {
        provider.files["/dup.txt"] = "abc".toByteArray()
        provider.extraDeltaItems = listOf(twinItem("/dup.txt", "twin-b"))

        val tracking = SqliteTrackingSet(dbPath).also { it.initialize() }
        try {
            TrackingEngine(provider, tracking, syncRoot, batchGuard = permissive).syncOnce()
        } finally {
            tracking.close()
        }

        val warn = line(engineAppender, "WARN", "#401: two live remote items share the path")
        assertFalse(warn.contains("dup.txt"), warn)
        assertTrue(warn.contains(LogPath.of("/dup.txt")), warn)
    }

    @Test
    fun `two live items at one path name the path at debug`() {
        provider.files["/dup.txt"] = "abc".toByteArray()
        provider.extraDeltaItems = listOf(twinItem("/dup.txt", "twin-b"))

        val tracking = SqliteTrackingSet(dbPath).also { it.initialize() }
        try {
            TrackingEngine(provider, tracking, syncRoot, batchGuard = permissive).syncOnce()
        } finally {
            tracking.close()
        }

        val debug = line(engineAppender, "DEBUG", "#401: two live remote items share the path")
        assertTrue(debug.contains("/dup.txt"), debug)
    }

    // ── DeltaAbsence: a stale tombstone names the live path ─────────────────────────────────

    @Test
    fun `a stale tombstone warns with the path hash and no clear path`() {
        val tracking = SqliteTrackingSet(dbPath).also { it.initialize() }
        try {
            val absence = DeltaAbsence(tracking, "fake")
            val out = mutableMapOf("/live/x.txt" to RemoteObservation(true, "other-id", null, null, null, null))
            absence.markTombstoned(tombstone("/live/x.txt", "tomb-1"), listOf("/live/x.txt"), out)

            val warn = line(absenceAppender, "WARN", "Ignoring stale tombstone")
            assertFalse(warn.contains("x.txt"), warn)
            assertTrue(warn.contains(LogPath.of("/live/x.txt")), warn)
        } finally {
            tracking.close()
        }
    }

    @Test
    fun `a stale tombstone names the live path at debug`() {
        val tracking = SqliteTrackingSet(dbPath).also { it.initialize() }
        try {
            val absence = DeltaAbsence(tracking, "fake")
            val out = mutableMapOf("/live/x.txt" to RemoteObservation(true, "other-id", null, null, null, null))
            absence.markTombstoned(tombstone("/live/x.txt", "tomb-1"), listOf("/live/x.txt"), out)

            val debug = line(absenceAppender, "DEBUG", "Ignoring stale tombstone")
            assertTrue(debug.contains("/live/x.txt"), debug)
        } finally {
            tracking.close()
        }
    }

    private fun tombstone(
        path: String,
        id: String,
    ): CloudItem =
        CloudItem(
            id = id,
            name = path.substringAfterLast('/'),
            path = path,
            size = 1,
            isFolder = false,
            modified = null,
            created = null,
            hash = null,
            mimeType = null,
            deleted = true,
        )

    private fun twinItem(
        path: String,
        id: String,
    ): CloudItem =
        CloudItem(
            id = id,
            name = path.substringAfterLast('/'),
            path = path,
            size = 3,
            isFolder = false,
            modified = null,
            created = null,
            hash = null,
            mimeType = null,
        )

    @Test
    fun `an expired cursor logs the class at warn and the message at debug`() {
        seed()
        provider.expiredCursor = provider.nextCursor

        seed()

        val warn = line(engineAppender, "WARN", "Delta cursor expired")
        assertTrue("DeltaCursorExpiredException" in warn, warn)
        assertFalse("simulated" in warn, warn)
        val debug = line(engineAppender, "DEBUG", "Delta cursor expired")
        assertTrue("simulated 410 Gone" in debug, debug)
    }
}
