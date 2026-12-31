package org.krost.unidrive.sync

import org.krost.unidrive.CaseSensitivity
import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.BackupsNamespace
import org.krost.unidrive.engine.EngineCoreHost
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.engine.NameKey
import org.krost.unidrive.engine.TrashNamespace
import org.krost.unidrive.io.Os
import org.krost.unidrive.sync.audit.AuditLog
import org.krost.unidrive.sync.audit.asSink
import org.krost.unidrive.sync.ignore.IgnoreSettings
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertSame
import kotlin.test.assertTrue

/**
 * #265 E4: a mount daemon runs on [mountCoreHost] where it ran on a [SyncEngine]. Both are built here from the same
 * profile, and everything of the wiring that a mount reads has to agree, each value also pinned on its own so that two
 * equal defaults do not pass for agreement.
 */
class MountCoreHostTest {
    private lateinit var base: Path
    private lateinit var root: Path
    private lateinit var db: StateDatabase
    private val provider = FakeCloudProvider()
    private val trash = TrashNamespace()
    private val backups = BackupsNamespace()
    private val scope = listOf("/Documents", "/Pictures", "/new", "/nowhere")
    private val inFlight: (String) -> Boolean = { false }

    @BeforeTest
    fun setUp() {
        base = TestScratch.directory("ud-265-e4-host")
        root = Files.createDirectories(base.resolve("root"))
        db = StateDatabase(base.resolve("state.db")).also { it.initialize() }
    }

    @AfterTest
    fun tearDown() {
        db.close()
    }

    private fun engine(auditLog: AuditLog? = null): MountHost =
        SyncEngine(
            provider, db, root, providerId = "internxt", cacheKey = "profile", cacheRoot = base.resolve("cache"), syncPaths = scope, standingScope = scope,
            excludePatterns = listOf("/keepLocal/**"), mountIgnore = IgnoreSettings(accountRules = listOf("build/")), verifyIntegrity = true, bandwidthLimits = BandwidthLimits(sharedKib = 64, uploadKib = 32),
            maxConcurrentTransfersOverride = 1, maxConcurrentLargeDownloadsOverride = 1, trashNamespace = trash, backupsNamespace = backups, uploadInFlight = inFlight, auditLog = auditLog,
        )

    private fun core(auditLog: AuditLog? = null): MountHost =
        mountCoreHost(
            provider, db, root, providerId = "internxt", cacheKey = "profile", cacheRoot = base.resolve("cache"), syncPaths = scope, standingScope = scope,
            excludePatterns = listOf("/keepLocal/**"), mountIgnore = IgnoreSettings(accountRules = listOf("build/")), verifyIntegrity = true, bandwidthLimits = BandwidthLimits(sharedKib = 64, uploadKib = 32),
            maxConcurrentTransfersOverride = 1, maxConcurrentLargeDownloadsOverride = 1, trashNamespace = trash, backupsNamespace = backups, uploadInFlight = inFlight, auditLog = auditLog?.asSink(),
        )

    /** [read] of both hosts, which must agree; the common answer. */
    private fun <T> both(read: (MountHost) -> T): T {
        val expected = read(engine())
        assertEquals(expected, read(core()))
        return expected
    }

    private fun folder(path: String) =
        CloudItem(id = "id-$path", name = path.substringAfterLast('/'), path = path, size = 0, isFolder = true, modified = Instant.EPOCH, created = Instant.EPOCH, hash = null, mimeType = null)

    @Test
    fun `the mount core host has the engine's guard, options, cache layout and logger`() {
        assertEquals(1, both { it.mountWiring.guard.maxConcurrentTransfers })
        assertEquals(1, both { it.mountWiring.guard.maxConcurrentLargeDownloads })
        both { it.mountWiring.guard.maxConcurrentSmallDownloads }
        assertEquals(64L * 1024 to 32L * 1024, both { h -> h.mountWiring.guard.bandwidth.let { it.download?.maxBytesPerSecond to it.upload?.maxBytesPerSecond } })
        assertEquals(scope, both { it.mountWiring.guard.trackScope })
        assertEquals("/keepLocal/**", both { it.mountWiring.guard.matchingExcludePattern("/keepLocal/a.txt") })
        assertEquals(true, both { it.mountWiring.guard.isExcludedPath("/Documents/build", isDir = true) })
        assertEquals(true, both { it.mountWiring.options.verifyIntegrity })
        assertEquals(root, both { it.mountWiring.options.localRoot })
        both { it.mountWiring.options }
        both { it.mountWiring.cachePathOf("/a/b.txt") }
        // The mount's lines keep the logger name they have always had (docs and log filters read it).
        assertEquals(SyncEngine::class.java.name, both { it.mountWiring.log.name })
        for (host in listOf(engine(), core())) {
            assertSame(trash, host.mountWiring.guard.trash)
            assertSame(backups, host.mountWiring.guard.backups)
            assertSame(inFlight, host.mountWiring.uploadInFlight)
        }
    }

    @Test
    fun `the gather asks the local root for scope roots`() {
        Files.createDirectories(root.resolve("new"))

        assertEquals(setOf("/new"), both { it.mountWiring.gather.creatableScopeRoots() }, "#22: a folder here and no row of the cloud")
    }

    @Test
    fun `#1835 a mount takes the pairs of a converted mirror from its rows and never forms one`() {
        Files.createDirectories(root.resolve("Bilder"))
        val changes = mapOf("/Pictures" to folder("/Pictures"), "/Documents" to folder("/Documents"))
        assertEquals(emptyMap(), both { it.mountWiring.gather.canonicalToLocalTop(changes) }, "a folder in the profile's root is no pair")

        db.upsertEntry(pairRow("/Bilder", "/Pictures"))

        assertEquals("Bilder", both { it.mountWiring.gather.canonicalToLocalTop(changes)["Pictures"] }, "the row is")
    }

    private fun pairRow(
        path: String,
        cloudPath: String,
    ) = SyncEntry(
        path = path, remotePath = cloudPath, remoteId = "id-$cloudPath", remoteHash = null, remoteSize = 0, remoteModified = Instant.EPOCH,
        localMtime = 1, localSize = 0, isFolder = true, isPinned = false, isHydrated = true, lastSynced = Instant.EPOCH,
    )

    @Test
    fun `the case policy asks the local root's file system`() {
        // A case-sensitive provider leaves the decision to the file system. On Windows the folder gets the per-directory
        // flag, so that its answer is not the platform's guess; where the flag does not land the two are the same.
        provider.caseSensitivity = CaseSensitivity.SENSITIVE
        if (Os.isWindows()) {
            runCatching {
                ProcessBuilder("fsutil", "file", "setCaseSensitiveInfo", root.toString(), "enable").redirectErrorStream(true).start().let {
                    it.inputStream.readAllBytes()
                    it.waitFor()
                }
            }
        }

        val folds = NameKey.localFoldsCase(root)
        assertEquals(folds, (engine() as SyncEngine).caseFolds)
        assertEquals(folds, (core() as EngineCoreHost).caseFolds)
    }

    @Test
    fun `an audit log reaches the mount through either host`() {
        for ((name, build) in listOf<Pair<String, (AuditLog) -> MountHost>>("engine" to { engine(it) }, "core" to { core(it) })) {
            val dir = Files.createDirectories(base.resolve("audit-$name"))
            val sink = assertNotNull(build(AuditLog(dir, "profile")).mountWiring.auditLog, name)
            sink.emit(action = "Upload", path = "/a.txt", result = "success", size = 3)
            val written = Files.walk(dir).use { files -> files.filter { Files.isRegularFile(it) }.toList() }.joinToString("") { Files.readString(it) }
            assertTrue("/a.txt" in written && "Upload" in written, "$name: $written")
        }
    }
}
