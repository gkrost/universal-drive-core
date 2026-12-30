package org.krost.unidrive.cli

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.HashAlgorithm
import org.krost.unidrive.localfs.LocalFsProvider
import org.krost.unidrive.sync.ConflictLog
import org.krost.unidrive.sync.PlaceholderManager
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.keepAsideAsConflictCopy
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import picocli.CommandLine
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.PrintStream
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.time.Instant
import java.util.HexFormat
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.test.fail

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

    /** An edit of a file whose row records the stats it was synced with. */
    private fun edit(
        profileDir: Path,
        name: String,
    ): Path {
        val file = local(name)
        Files.writeString(file, "old")
        amend(profileDir, "/d/$name", syncedAt(file))
        Files.writeString(file, "my unsynced edit")
        return file
    }

    private fun copies(): List<Path> =
        Files.list(configDir.resolve("local/d")).use { l -> l.filter { ".conflict-local-" in it.fileName.toString() }.sorted().toList() }

    private fun journal(profileDir: Path): List<ConflictLog.Entry> =
        ConflictLog(profileDir.resolve("conflicts.jsonl"), configDir.resolve("unused")).recent()

    @Test
    fun `get refuses a single file that holds an unsynced edit, names it and exits 1`() {
        withProfile(cloud) { profileDir ->
            edit(profileDir, "f.txt")
            val run = run("/d/f.txt")
            assertEquals("my unsynced edit", Files.readString(local("f.txt")))
            assertEquals(1, run.exit, run.err)
            assertTrue("get: /d/f.txt $refusal" in run.err, run.err)
            assertFalse("Downloading" in run.out, run.out)
            assertEquals(emptyList(), copies())
        }
    }

    @Test
    fun `get on a folder keeps an edited file, fetches the others and exits 1`() {
        withProfile(cloud) { profileDir ->
            edit(profileDir, "f.txt")
            val run = run("/d")
            assertEquals("my unsynced edit", Files.readString(local("f.txt")))
            assertEquals("cloud", Files.readString(local("g.txt")))
            assertEquals(1, run.exit, run.err)
            assertTrue("get: /d/f.txt $refusal" in run.err, run.err)
        }
    }

    @Test
    fun `the folder summary counts a kept file, so the line adds up`() {
        withProfile(cloud) { profileDir ->
            edit(profileDir, "f.txt")
            val run = run("/d")
            assertTrue("(1/2 ok, 0 skipped, 1 kept: local changes that were never synced, 0 excluded)" in run.out, run.out)
        }
    }

    @Test
    fun `get keeps a file no baseline vouches for as a conflict copy, names the copy and fetches the cloud's`() {
        withProfile(cloud) { profileDir ->
            Files.writeString(local("f.txt"), "mine, unproven")
            val run = run("/d/f.txt")
            assertEquals(0, run.exit, run.err)
            assertEquals("cloud", Files.readString(local("f.txt")))
            val copy = copies().single()
            assertEquals("mine, unproven", Files.readString(copy))
            assertTrue("/d/${copy.fileName}" in run.err, run.err)
            assertEquals(emptyList(), staging())
        }
    }

    @Test
    fun `get journals the conflict copy as the sync does`() {
        withProfile(cloud) { profileDir ->
            Files.writeString(local("f.txt"), "mine, unproven")
            run("/d/f.txt")
            val entry = journal(profileDir).single()
            assertEquals(listOf("/d/f.txt", "MODIFIED", "MODIFIED", "KEEP_BOTH", null), listOf(entry.path, entry.localState, entry.remoteState, entry.policy, entry.backupFile))
        }
    }

    @Test
    fun `get on a folder keeps every unproven file as a copy and counts it as fetched`() {
        withProfile(cloud) {
            Files.writeString(local("f.txt"), "mine f")
            Files.writeString(local("g.txt"), "mine g")
            val run = run("/d")
            assertEquals(0, run.exit, run.err)
            assertEquals(listOf("cloud", "cloud"), listOf("f.txt", "g.txt").map { Files.readString(local(it)) })
            assertEquals(listOf("mine f", "mine g"), copies().map { Files.readString(it) })
            assertTrue("(2/2 ok, 0 skipped, 0 excluded)" in run.out, run.out)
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
    fun `get keeps a local file that no row knows about as a conflict copy`() {
        withProfile(cloud) { profileDir ->
            amend(profileDir, "/d/f.txt") { null }
            Files.writeString(local("f.txt"), "mine alone")
            val run = run("/d/f.txt")
            assertEquals(0, run.exit, run.err)
            assertEquals("mine alone", Files.readString(copies().single()))
            assertEquals("cloud", Files.readString(local("f.txt")))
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

    /** The real keep-aside on this profile; [after] runs once the copy exists, before the cloud's file is placed. */
    private fun keepAside(
        profileDir: Path,
        after: () -> Unit = {},
    ): KeepAside =
        { path, local ->
            StateDatabase(profileDir.resolve("state.db")).also { it.initialize() }.let { db ->
                try {
                    PlaceholderManager(configDir.resolve("local"))
                        .keepAsideAsConflictCopy(path, local, db, ConflictLog(profileDir.resolve("conflicts.jsonl"), configDir.resolve("unused")))
                        .also { after() }
                } finally {
                    db.close()
                }
            }
        }

    private fun fetch(
        target: Path,
        row: SyncEntry,
        keepAside: KeepAside = { _, _ -> fail("nothing may be moved aside here") },
        algorithm: HashAlgorithm? = null,
        download: (destination: Path) -> Long,
    ): Long? {
        val remote = LocalFsProvider(configDir.resolve("remote"))
        val provider =
            object : CloudProvider by remote {
                override fun hashAlgorithm(): HashAlgorithm? = algorithm

                override suspend fun downloadById(
                    remoteId: String,
                    remotePath: String,
                    destination: Path,
                ): Long = download(destination)
            }
        return runBlocking { fetchKeepingEdits(provider, row.path, target, row, keepAside) }
    }

    private val unbaselined = row("/d/f.txt", isFolder = false, size = 5)

    private fun placeCloud(destination: Path): Long {
        Files.writeString(destination, "cloud")
        return 5
    }

    @Test
    fun `get refuses an edit saved to a synced file while the download runs`() {
        withProfile(cloud) {
            val file = local("f.txt")
            Files.writeString(file, "old")
            val result =
                fetch(file, syncedAt(file)(unbaselined)) { destination ->
                    Files.writeString(file, "saved meanwhile")
                    placeCloud(destination)
                }
            assertNull(result)
            assertEquals("saved meanwhile", Files.readString(file))
            assertEquals(emptyList(), staging())
        }
    }

    @Test
    fun `get keeps a file that appears while the download runs as a conflict copy`() {
        withProfile(cloud) { profileDir ->
            val file = local("f.txt")
            val result =
                fetch(file, unbaselined, keepAside(profileDir)) { destination ->
                    Files.writeString(file, "saved meanwhile")
                    placeCloud(destination)
                }
            assertEquals(5, result)
            assertEquals("cloud", Files.readString(file))
            assertEquals("saved meanwhile", Files.readString(copies().single()))
        }
    }

    @Test
    fun `the conflict copy holds the last bytes saved while the download ran`() {
        withProfile(cloud) { profileDir ->
            val file = local("f.txt")
            Files.writeString(file, "first draft")
            fetch(file, unbaselined, keepAside(profileDir)) { destination ->
                Files.writeString(file, "second, longer draft")
                placeCloud(destination)
            }
            assertEquals("cloud", Files.readString(file))
            assertEquals("second, longer draft", Files.readString(copies().single()))
        }
    }

    @Test
    fun `get leaves the local copy whole when the download fails part way`() {
        withProfile(cloud) {
            val file = local("f.txt")
            Files.writeString(file, "old")
            assertFailsWith<IOException> {
                fetch(file, syncedAt(file)(unbaselined)) { destination ->
                    Files.writeString(destination, "cl")
                    throw IOException("connection lost")
                }
            }
            assertEquals("old", Files.readString(file))
            assertEquals(emptyList(), staging())
        }
    }

    @Test
    fun `a failed download leaves an unproven file at its path, with no copy, no journal line and no staging file`() {
        withProfile(cloud) { profileDir ->
            val file = local("f.txt")
            Files.writeString(file, "mine, unproven")
            assertFailsWith<IOException> {
                fetch(file, unbaselined, keepAside(profileDir)) { destination ->
                    Files.writeString(destination, "cl")
                    throw IOException("connection lost")
                }
            }
            assertEquals("mine, unproven", Files.readString(file))
            assertEquals(emptyList(), copies())
            assertEquals(emptyList(), journal(profileDir))
            assertEquals(emptyList(), staging())
        }
    }

    @Test
    fun `a file that cannot be moved aside stays at its path and is not replaced`() {
        withProfile(cloud) {
            val file = local("f.txt")
            Files.writeString(file, "mine, unproven")
            assertFailsWith<IOException> { fetch(file, unbaselined, { _, _ -> throw IOException("in use") }, download = ::placeCloud) }
            assertEquals("mine, unproven", Files.readString(file))
            assertEquals(emptyList(), staging())
        }
    }

    @Test
    fun `a stop between the copy and the placement loses nothing and the next get fetches the cloud's file`() {
        withProfile(cloud) { profileDir ->
            val file = local("f.txt")
            Files.writeString(file, "mine, unproven")
            assertFailsWith<IOException> {
                fetch(file, unbaselined, keepAside(profileDir) { throw IOException("stopped here") }, download = ::placeCloud)
            }
            assertEquals("mine, unproven", Files.readString(copies().single()))
            val next = run("/d/f.txt")
            assertEquals(0, next.exit, next.err)
            assertEquals("cloud", Files.readString(file))
            assertEquals("mine, unproven", Files.readString(copies().single()))
        }
    }

    @Test
    fun `get refuses a file without a baseline whose content was compared and differs`() {
        withProfile(cloud) {
            val file = local("f.txt")
            val hashed = unbaselined.copy(remoteHash = sha256("cloud"))
            for (mine in listOf("MINE!", "mine, longer")) {
                Files.writeString(file, mine)
                assertNull(fetch(file, hashed, algorithm = HashAlgorithm.Sha256Hex) { fail("nothing may be downloaded") })
                assertEquals(mine, Files.readString(file))
            }
        }
    }

    private fun sha256(text: String): String = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.toByteArray()))
}
