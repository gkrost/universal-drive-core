package org.krost.unidrive.sync.ignore

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import org.krost.unidrive.engine.RuleFileTransfers
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue

/**
 * #1161 (S7, `engine-core` group): the rule-file WARN lines name a rule file (and its folder) only as `LogPath`
 * hashes. A cloud rule file names a folder of the user's tree, a kept copy names one of the sync root; both are
 * hashed. Reasons that can wrap exception text move to DEBUG in full; a reason that is a fixed sentence by
 * construction stays at WARN. The tests run on whatever key the process holds, which is enough to prove the hash
 * within one process.
 */
class RuleFilesLogPathTest {
    private val dir: Path = TestScratch.directory("unidrive-rule-files-logpath")
    private val db: StateDatabase = StateDatabase(dir.resolve("state.db"), inMemory = true).also { it.initialize() }
    private val uploadLogger = LoggerFactory.getLogger(UploadIgnore::class.java) as Logger
    private val cloudLogger = LoggerFactory.getLogger(CloudRuleFiles::class.java) as Logger
    private val localLogger = LoggerFactory.getLogger(LocalRuleFiles::class.java) as Logger
    private val appender = ListAppender<ILoggingEvent>()

    private val cloud = mutableMapOf<String, Pair<CloudRuleFile, String>>()
    private var failNext = 0
    private var now = 1_000_000L
    private var bodyOf: (String) -> String = { it }

    private val transfers =
        object : RuleFileTransfers {
            override val isPaused: Boolean get() = false

            override fun runner(path: String): suspend (block: suspend () -> Unit) -> Unit = { block -> block() }
        }

    private val cloudFiles =
        CloudRuleFiles(
            dir = dir.resolve("rules"),
            lookup = { path -> cloud[path]?.first },
            download = { id, _, destination ->
                if (failNext > 0) {
                    failNext--
                    throw IOException("offline")
                }
                Files.writeString(destination, bodyOf(cloud.values.single { it.first.remoteId == id }.second))
            },
            maxBytes = 16,
            retryAfterMs = 60_000,
            clock = { now },
            transfers = { transfers },
        )

    @BeforeTest
    fun setUp() {
        appender.start()
    }

    @AfterTest
    fun tearDown() {
        for (logger in listOf(uploadLogger, cloudLogger, localLogger)) logger.detachAppender(appender)
        appender.stop()
        db.close()
        dir.toFile().deleteRecursively()
    }

    private fun attach(logger: Logger) {
        appender.list.clear()
        logger.addAppender(appender)
    }

    private fun warn(): String = appender.list.first { it.level == Level.WARN }.formattedMessage

    private fun debug(): String = appender.list.first { it.level == Level.DEBUG }.formattedMessage

    private fun put(
        path: String,
        text: String,
        size: Long = text.length.toLong(),
    ) {
        cloud[path] = CloudRuleFile("id-$path", path, size, "v1", null) to text
    }

    // ---- CloudRuleFiles: the cloud rule file ----

    @Test
    fun `a rule file that cannot be downloaded warns with its path hashed and the failure only by kind`() {
        put("/a/.unidrive.ignore", "*.o\n")
        failNext = 1
        attach(cloudLogger)
        try {
            assertIs<RuleFileProbe.Unreadable>(cloudFiles.probe("/a/.unidrive.ignore"))

            val warn = warn()
            assertTrue(warn.contains(LogPath.of("/a/.unidrive.ignore")), warn)
            assertFalse(warn.contains("/a/.unidrive.ignore"), warn)
            assertFalse(warn.contains("offline"), warn)
            assertTrue(warn.contains("IOException"), warn)
        } finally {
            cloudLogger.detachAppender(appender)
        }
    }

    @Test
    fun `a rule file that cannot be downloaded logs its clear path and the failure at debug`() {
        put("/a/.unidrive.ignore", "*.o\n")
        failNext = 1
        attach(cloudLogger)
        try {
            assertIs<RuleFileProbe.Unreadable>(cloudFiles.probe("/a/.unidrive.ignore"))

            val debug = debug()
            assertTrue(debug.contains("/a/.unidrive.ignore"), debug)
            assertTrue(debug.contains("offline"), debug)
        } finally {
            cloudLogger.detachAppender(appender)
        }
    }

    @Test
    fun `a downloaded rule file that is not the cloud copy warns with its path hashed and keeps its fixed reason`() {
        put("/d/.unidrive.ignore", "12345678")
        bodyOf = { it.dropLast(3) }
        attach(cloudLogger)
        try {
            assertIs<RuleFileProbe.Unreadable>(cloudFiles.probe("/d/.unidrive.ignore"))

            val warn = warn()
            assertTrue(warn.contains(LogPath.of("/d/.unidrive.ignore")), warn)
            assertFalse(warn.contains("/d/.unidrive.ignore"), warn)
            assertTrue(warn.contains("the download is 5 bytes"), warn)
        } finally {
            cloudLogger.detachAppender(appender)
        }
    }

    @Test
    fun `a downloaded rule file that is not the cloud copy logs its clear path at debug`() {
        put("/d/.unidrive.ignore", "12345678")
        bodyOf = { it.dropLast(3) }
        attach(cloudLogger)
        try {
            assertIs<RuleFileProbe.Unreadable>(cloudFiles.probe("/d/.unidrive.ignore"))

            assertTrue(debug().contains("/d/.unidrive.ignore"))
        } finally {
            cloudLogger.detachAppender(appender)
        }
    }

    @Test
    fun `a rule file of unknown size warns with its path hashed and keeps the size`() {
        put("/u/.unidrive.ignore", "x", size = -1)
        attach(cloudLogger)
        try {
            assertIs<RuleFileProbe.Unreadable>(cloudFiles.probe("/u/.unidrive.ignore"))

            val warn = warn()
            assertTrue(warn.contains(LogPath.of("/u/.unidrive.ignore")), warn)
            assertFalse(warn.contains("/u/.unidrive.ignore"), warn)
            assertTrue(warn.contains("-1 bytes"), warn)
        } finally {
            cloudLogger.detachAppender(appender)
        }
    }

    @Test
    fun `a rule file of unknown size logs its clear path at debug`() {
        put("/u/.unidrive.ignore", "x", size = -1)
        attach(cloudLogger)
        try {
            assertIs<RuleFileProbe.Unreadable>(cloudFiles.probe("/u/.unidrive.ignore"))

            assertTrue(debug().contains("/u/.unidrive.ignore"))
        } finally {
            cloudLogger.detachAppender(appender)
        }
    }

    @Test
    fun `a rule file over the cap warns with its path hashed and keeps the sizes`() {
        put("/big/.unidrive.ignore", "x", size = 32)
        attach(cloudLogger)
        try {
            assertIs<RuleFileProbe.Unreadable>(cloudFiles.probe("/big/.unidrive.ignore"))

            val warn = warn()
            assertTrue(warn.contains(LogPath.of("/big/.unidrive.ignore")), warn)
            assertFalse(warn.contains("/big/.unidrive.ignore"), warn)
            assertTrue(warn.contains("32 bytes") && warn.contains("16"), warn)
        } finally {
            cloudLogger.detachAppender(appender)
        }
    }

    @Test
    fun `a rule file over the cap logs its clear path at debug`() {
        put("/big/.unidrive.ignore", "x", size = 32)
        attach(cloudLogger)
        try {
            assertIs<RuleFileProbe.Unreadable>(cloudFiles.probe("/big/.unidrive.ignore"))

            assertTrue(debug().contains("/big/.unidrive.ignore"))
        } finally {
            cloudLogger.detachAppender(appender)
        }
    }

    // ---- LocalRuleFiles: the kept copy beside the hydration cache ----

    @Test
    fun `a kept copy that cannot be written warns with its path hashed and the failure only by kind`() {
        val kept = LocalRuleFiles(dir.resolve("kept"), db)
        attach(localLogger)
        try {
            kept.keep("/local/.gitignore", RuleFileProbe.Present(4, 1)) { throw IOException("cache unwritable") }

            val warn = warn()
            assertTrue(warn.contains(LogPath.of("/local/.gitignore")), warn)
            assertFalse(warn.contains("/local/.gitignore"), warn)
            assertFalse(warn.contains("cache unwritable"), warn)
            assertTrue(warn.contains("IOException"), warn)
        } finally {
            localLogger.detachAppender(appender)
        }
    }

    @Test
    fun `a kept copy that cannot be written logs its clear path and the failure at debug`() {
        val kept = LocalRuleFiles(dir.resolve("kept"), db)
        attach(localLogger)
        try {
            kept.keep("/local/.gitignore", RuleFileProbe.Present(4, 1)) { throw IOException("cache unwritable") }

            val debug = debug()
            assertTrue(debug.contains("/local/.gitignore"), debug)
            assertTrue(debug.contains("cache unwritable"), debug)
        } finally {
            localLogger.detachAppender(appender)
        }
    }

    @Test
    fun `a kept copy that cannot be removed warns with its path hashed and the failure only by kind`() {
        val keptDir = dir.resolve("kept")
        val kept = LocalRuleFiles(keptDir, db)
        val key = keptDir.resolve(
            java.util.HexFormat.of().formatHex(
                java.security.MessageDigest.getInstance("SHA-256").digest("/local/other.txt".toByteArray()),
            ) + ".rules",
        )
        Files.createDirectories(key)
        Files.writeString(key.resolve("child"), "x")
        attach(localLogger)
        try {
            kept.forget("/local/other.txt")

            val warn = warn()
            assertTrue(warn.contains(LogPath.of("/local/other.txt")), warn)
            assertFalse(warn.contains("/local/other.txt"), warn)
            assertTrue(warn.contains("DirectoryNotEmptyException"), warn)
            assertFalse(warn.contains(keptDir.toString()), warn)
        } finally {
            localLogger.detachAppender(appender)
        }
    }

    @Test
    fun `a kept copy that cannot be removed logs its clear path and the failure at debug`() {
        val keptDir = dir.resolve("kept-2")
        val kept = LocalRuleFiles(keptDir, db)
        val key = keptDir.resolve(
            java.util.HexFormat.of().formatHex(
                java.security.MessageDigest.getInstance("SHA-256").digest("/local/other.txt".toByteArray()),
            ) + ".rules",
        )
        Files.createDirectories(key)
        Files.writeString(key.resolve("child"), "x")
        attach(localLogger)
        try {
            kept.forget("/local/other.txt")

            val debug = debug()
            assertTrue(debug.contains("/local/other.txt"), debug)
            assertTrue(debug.contains("DirectoryNotEmptyException"), debug)
        } finally {
            localLogger.detachAppender(appender)
        }
    }

    // ---- UploadIgnore: the held-back folder of an unreadable rule file ----

    @Test
    fun `a held-back rule file warns with its file and folder hashed and its reason only at debug`() {
        val src = MemoryIgnoreSource()
        src.fake("work/.unidrive.ignore", RuleFileProbe.Unreadable("access denied"))
        val u = UploadIgnore(src, IgnoreSettings(), revalidateAfterMs = 5_000, warnEveryMs = 60_000, clock = { now })
        attach(uploadLogger)
        try {
            u.isIgnored("/work/a.txt", false)

            val warn = warn()
            assertTrue(warn.contains(LogPath.of("/work/.unidrive.ignore")), warn)
            assertFalse(warn.contains("/work/.unidrive.ignore"), warn)
            assertFalse(warn.contains("access denied"), warn)
            assertTrue(warn.contains(LogPath.of("/work")), warn)
            assertFalse(warn.contains("/work/"), warn)
        } finally {
            uploadLogger.detachAppender(appender)
        }
    }

    @Test
    fun `a held-back rule file logs its clear file, folder and reason at debug`() {
        val src = MemoryIgnoreSource()
        src.fake("work/.unidrive.ignore", RuleFileProbe.Unreadable("access denied"))
        val u = UploadIgnore(src, IgnoreSettings(), revalidateAfterMs = 5_000, warnEveryMs = 60_000, clock = { now })
        attach(uploadLogger)
        try {
            u.isIgnored("/work/a.txt", false)

            val debug = debug()
            assertTrue(debug.contains("/work/.unidrive.ignore"), debug)
            assertTrue(debug.contains("access denied"), debug)
            assertTrue(debug.contains("/work "), debug)
        } finally {
            uploadLogger.detachAppender(appender)
        }
    }

    @Test
    fun `a rule file that is not followed is one info line with its path hashed, and its reason in clear at debug`() {
        val src = MemoryIgnoreSource()
        src.fake("work/.unidrive.ignore", RuleFileProbe.NotFollowed("a symbolic link"))
        val u = UploadIgnore(src, IgnoreSettings(), revalidateAfterMs = 5_000, warnEveryMs = 60_000, clock = { now })
        attach(uploadLogger)
        try {
            u.isIgnored("/work/a.txt", false)

            val info = appender.list.single { it.level == Level.INFO }.formattedMessage
            assertEquals("ignore rule file ${LogPath.of("/work/.unidrive.ignore")} is not read (at DEBUG)", info)
            assertEquals("ignore rule file /work/.unidrive.ignore is not read (a symbolic link)", debug())
        } finally {
            uploadLogger.detachAppender(appender)
        }
    }
}
