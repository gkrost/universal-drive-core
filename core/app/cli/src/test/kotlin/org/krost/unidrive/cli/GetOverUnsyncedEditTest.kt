package org.krost.unidrive.cli

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.localfs.LocalFsProvider
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import picocli.CommandLine
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.PrintStream
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** gkrost/universal-drive-core#1781: `get` never replaces local bytes that were never synced. */
class GetOverUnsyncedEditTest {
    private lateinit var configDir: Path

    @AfterTest
    fun tearDown() {
        configDir.toFile().deleteRecursively()
    }

    private class Run(val exit: Int, val out: String, val err: String)

    /** A mirror localfs profile whose remote holds [children] under `/d`, with rows for them, none hydrated. */
    private fun withProfile(
        children: Map<String, ByteArray>,
        body: (profileDir: Path) -> Unit,
    ) {
        configDir = TestScratch.directory("get-edit")
        val remote = Files.createDirectories(configDir.resolve("remote"))
        val syncRoot = Files.createDirectories(configDir.resolve("local"))
        Files.writeString(
            configDir.resolve("config.toml"),
            """
            [providers.test]
            type = "localfs"
            mode = "mirror"
            sync_root = '${syncRoot.toString().replace('\\', '/')}'
            root_path = '${remote.toString().replace('\\', '/')}'
            """.trimIndent() + "\n",
        )
        val profileDir = Files.createDirectories(configDir.resolve("test"))
        children.forEach { (path, bytes) ->
            Files.createDirectories(remote.resolve(path).parent)
            Files.write(remote.resolve(path), bytes)
        }
        StateDatabase(profileDir.resolve("state.db")).also { db ->
            db.initialize()
            try {
                db.upsertEntry(row("/d", isFolder = true, size = 0))
                children.forEach { (path, bytes) -> db.upsertEntry(row("/$path", isFolder = false, size = bytes.size.toLong())) }
            } finally {
                db.close()
            }
        }
        body(profileDir)
    }

    private fun run(vararg args: String): Run {
        val out = ByteArrayOutputStream()
        val err = ByteArrayOutputStream()
        val originalOut = System.out
        val originalErr = System.err
        try {
            System.setOut(PrintStream(out, true, Charsets.UTF_8))
            System.setErr(PrintStream(err, true, Charsets.UTF_8))
            val exit = CommandLine(Main()).execute("-c", configDir.toString(), "-p", "test", "get", *args)
            return Run(exit, out.toString(Charsets.UTF_8), err.toString(Charsets.UTF_8))
        } finally {
            System.setOut(originalOut)
            System.setErr(originalErr)
        }
    }

    private fun row(
        path: String,
        isFolder: Boolean,
        size: Long,
    ) = SyncEntry(
        path = path,
        remoteId = path,
        remoteHash = null,
        remoteSize = size,
        remoteModified = Instant.parse("2026-04-18T12:00:00Z"),
        localMtime = null,
        localSize = null,
        isFolder = isFolder,
        isPinned = false,
        isHydrated = false,
        lastSynced = Instant.parse("2026-04-18T12:00:00Z"),
    )

    private val refusal = "has local changes that were never synced; nothing was downloaded."
    private val cloud = mapOf("d/f.txt" to "cloud".toByteArray(), "d/g.txt" to "cloud".toByteArray())

    private fun local(name: String): Path = configDir.resolve("local/d/$name").also { Files.createDirectories(it.parent) }

    private fun amend(
        profileDir: Path,
        path: String,
        change: (SyncEntry) -> SyncEntry?,
    ) {
        StateDatabase(profileDir.resolve("state.db")).also { db ->
            db.initialize()
            try {
                val next = change(db.getEntry(path)!!)
                if (next == null) db.deleteEntry(path) else db.upsertEntry(next)
            } finally {
                db.close()
            }
        }
    }

    private fun syncedAt(file: Path): (SyncEntry) -> SyncEntry =
        { it.copy(localMtime = Files.getLastModifiedTime(file).toMillis(), localSize = Files.size(file)) }

    private fun staging(): List<Path> =
        Files.walk(configDir.resolve("local")).use { w -> w.filter { it.toString().endsWith(".unidrive-tmp") }.toList() }

    @Test
    fun `get refuses a single file that holds an unsynced edit, names it and exits 1`() {
        withProfile(cloud) {
            Files.writeString(local("f.txt"), "my unsynced edit")
            val run = run("/d/f.txt")
            assertEquals("my unsynced edit", Files.readString(local("f.txt")))
            assertEquals(1, run.exit, run.err)
            assertTrue("get: /d/f.txt $refusal" in run.err, run.err)
            assertFalse("Downloading" in run.out, run.out)
        }
    }

    @Test
    fun `get on a folder keeps an edited file, fetches the others and exits 1`() {
        withProfile(cloud) {
            Files.writeString(local("f.txt"), "my unsynced edit")
            val run = run("/d")
            assertEquals("my unsynced edit", Files.readString(local("f.txt")))
            assertEquals("cloud", Files.readString(local("g.txt")))
            assertEquals(1, run.exit, run.err)
            assertTrue("get: /d/f.txt $refusal" in run.err, run.err)
        }
    }

    @Test
    fun `get keeps an edit made to a file the sync had placed before the cloud changed`() {
        withProfile(cloud) { profileDir ->
            val file = local("f.txt")
            Files.writeString(file, "old")
            amend(profileDir, "/d/f.txt", syncedAt(file))
            Files.writeString(file, "my unsynced edit")
            assertEquals(1, run("/d/f.txt").exit)
            assertEquals(1, run("/d").exit)
            assertEquals("my unsynced edit", Files.readString(file))
        }
    }

    @Test
    fun `get keeps a local file that no row knows about`() {
        withProfile(cloud) { profileDir ->
            amend(profileDir, "/d/f.txt") { null }
            Files.writeString(local("f.txt"), "mine alone")
            val run = run("/d/f.txt")
            assertEquals("mine alone", Files.readString(local("f.txt")))
            assertEquals(1, run.exit, run.err)
        }
    }

    @Test
    fun `get fetches a file no row knows about when nothing is there`() {
        withProfile(cloud) { profileDir ->
            amend(profileDir, "/d/f.txt") { null }
            val run = run("/d/f.txt")
            assertEquals(0, run.exit, run.err)
            assertEquals("cloud", Files.readString(local("f.txt")))
        }
    }

    @Test
    fun `get replaces an unedited older copy`() {
        withProfile(cloud) { profileDir ->
            for (name in listOf("f.txt", "g.txt")) {
                Files.writeString(local(name), "old")
                amend(profileDir, "/d/$name", syncedAt(local(name)))
            }
            val single = run("/d/f.txt")
            val folder = run("/d")
            assertEquals(0, single.exit, single.err)
            assertEquals(0, folder.exit, folder.err)
            assertEquals("cloud", Files.readString(local("f.txt")))
            assertEquals("cloud", Files.readString(local("g.txt")))
            assertEquals(emptyList(), staging())
        }
    }

    @Test
    fun `get fills the engine's empty and sparse stubs`() {
        withProfile(cloud) {
            Files.write(local("f.txt"), ByteArray(0))
            Files.write(local("g.txt"), ByteArray("cloud".length))
            val run = run("/d")
            assertEquals(0, run.exit, run.err)
            assertEquals("cloud", Files.readString(local("f.txt")))
            assertEquals("cloud", Files.readString(local("g.txt")))
        }
    }

    @Test
    fun `get fills a freed stub after the cloud's version grew`() {
        withProfile(cloud) { profileDir ->
            val file = local("f.txt")
            Files.write(file, ByteArray(3))
            amend(profileDir, "/d/f.txt", syncedAt(file))
            val run = run("/d/f.txt")
            assertEquals(0, run.exit, run.err)
            assertEquals("cloud", Files.readString(file))
        }
    }

    private fun fetch(
        target: Path,
        row: SyncEntry,
        download: (destination: Path) -> Long,
    ): Long? {
        val remote = LocalFsProvider(configDir.resolve("remote"))
        val provider =
            object : CloudProvider by remote {
                override suspend fun downloadById(
                    remoteId: String,
                    remotePath: String,
                    destination: Path,
                ): Long = download(destination)
            }
        return runBlocking { fetchKeepingEdits(provider, row.path, target, row) }
    }

    @Test
    fun `get keeps an edit saved while the download runs`() {
        withProfile(cloud) {
            val file = local("f.txt")
            val result =
                fetch(file, row("/d/f.txt", isFolder = false, size = 5)) { destination ->
                    Files.writeString(destination, "cloud")
                    Files.writeString(file, "saved meanwhile")
                    5
                }
            assertNull(result)
            assertEquals("saved meanwhile", Files.readString(file))
            assertEquals(emptyList(), staging())
        }
    }

    @Test
    fun `get leaves the local copy whole when the download fails part way`() {
        withProfile(cloud) {
            val file = local("f.txt")
            Files.writeString(file, "old")
            assertFailsWith<IOException> {
                fetch(file, syncedAt(file)(row("/d/f.txt", isFolder = false, size = 5))) { destination ->
                    Files.writeString(destination, "cl")
                    throw IOException("connection lost")
                }
            }
            assertEquals("old", Files.readString(file))
            assertEquals(emptyList(), staging())
        }
    }
}
