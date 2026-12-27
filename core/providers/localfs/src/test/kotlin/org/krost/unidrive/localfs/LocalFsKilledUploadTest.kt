package org.krost.unidrive.localfs

import com.sun.nio.file.ExtendedOpenOption
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.testing.TestScratch
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * #1613: the staging file of a killed engine goes at once, however young, and that of a live one never. The two are told
 * apart by the lock on the upload's record in the profile folder; without these tests either half regresses silently.
 */
class LocalFsKilledUploadTest {
    private val root = TestScratch.directory("localfs-killed-root")
    private val profileDir = TestScratch.directory("localfs-killed-profile")
    private val records = profileDir.resolve("localfs-staging")

    private fun provider() = LocalFsProvider(root, profileDir.resolve(LocalFsProviderFactory.ROOT_SEEN_MARKER))

    private fun names(dir: Path): List<String> = Files.list(dir).use { files -> files.map { it.fileName.toString() }.sorted().toList() }

    private fun source(): Path = Files.writeString(TestScratch.directory("localfs-killed-src").resolve("src.bin"), "payload")

    @Test
    fun `the next start removes the young staging file of a killed engine and the upload leaves one copy`() =
        runTest {
            StagedUploadChild(root, profileDir).use { it.kill() }

            val p = provider()
            p.authenticate()
            assertEquals(emptyList(), names(root), "the leftover is seconds old, but its writer is dead")

            p.upload(source(), "/real.bin", null, null, null)
            assertEquals(listOf("real.bin"), names(root))
            assertEquals(emptyList(), names(records), "neither the dead upload nor the finished one leaves a record")
        }

    @Test
    fun `an upload of a running engine removes the young staging file another engine was killed with`() =
        runTest {
            val p = provider()
            p.authenticate()
            StagedUploadChild(root, profileDir).use { it.kill() }

            p.upload(source(), "/other.bin", null, null, null)

            assertEquals(listOf("other.bin"), names(root))
        }

    @Test
    fun `the staging file of a live upload in another process survives a start and an upload of the same name`() =
        runTest {
            StagedUploadChild(root, profileDir).use { child ->
                val p = provider()
                p.authenticate()
                p.upload(source(), "/other.bin", null, null, null)

                assertTrue(Files.exists(child.staging), "a live upload keeps its staging file")
                assertEquals(0, child.finish(), "the live upload completes")
            }
            assertEquals(listOf("other.bin", "real.bin"), names(root))
            assertEquals("half", Files.readString(root.resolve("real.bin")))
        }

    // On POSIX, closing any handle of a file drops every lock the process has on it: an engine that swept its own live
    // record would unlock it, and the next process would take the upload for a dead one.
    @Test
    fun `an engine that sweeps during its own upload keeps that upload protected from other processes`() =
        runTest {
            StagedUploadChild(root, profileDir, reloadMidUpload = true).use { child ->
                provider().authenticate()

                assertTrue(Files.exists(child.staging), "the engine's own sweep did not give up its lock")
            }
        }

    @Test
    fun `a failed upload leaves neither a staging file nor a record`() =
        runTest {
            Files.writeString(root.resolve("taken.bin"), "somebody's")
            val p = provider()
            p.authenticate()

            assertFailsWith<RemoteConflictException> { p.upload(source(), "/taken.bin", null, null, null) }

            assertEquals(listOf("taken.bin"), names(root))
            assertEquals(emptyList(), names(records))
        }

    @Test
    fun `a record never removes anything but a staging file under the root`() =
        runTest {
            val outside = Files.writeString(TestScratch.directory("localfs-killed-outside").resolve("a.bin.0a1b2c3d.unidrive-tmp"), "not ours")
            val userFile = Files.writeString(root.resolve("user.bin"), "mine")
            val folder = Files.createDirectories(root.resolve("old.bin.0a1b2c3d.unidrive-tmp"))
            Files.createDirectories(records)
            Files.writeString(records.resolve("outside"), outside.toString())
            Files.writeString(records.resolve("user"), userFile.toString())
            Files.writeString(records.resolve("climbs"), root.resolve("..").resolve(outside.parent.fileName).resolve(outside.fileName).toString())
            Files.writeString(records.resolve("empty"), "")
            Files.writeString(records.resolve("folder"), folder.toString())

            provider().authenticate()

            assertTrue(Files.exists(outside))
            assertTrue(Files.exists(userFile))
            assertTrue(Files.isDirectory(folder), "a folder with a staging name is a staging file no more than a user file is")
            assertEquals(emptyList(), names(records), "a dead record that names no staging file is dropped")
        }

    // The record helps the sweep; it is never a condition of the upload. Where none can be written (here something
    // else occupies its folder), the upload goes through without one, and its staging file keeps the one-hour rule.
    @Test
    fun `an upload goes through when no record can be written`() =
        runTest {
            Files.writeString(records, "not a folder")
            val p = provider()
            p.authenticate()

            p.upload(source(), "/real.bin", null, null, null)

            assertEquals(listOf("real.bin"), names(root))
            assertEquals("payload", Files.readString(root.resolve("real.bin")))
            assertTrue(Files.isRegularFile(records), "what occupies the place is left alone")
        }

    // The record goes only after its staging file: one that cannot be removed yet (a scanner may hold it on Windows)
    // keeps its record, so that the next sweep tries again rather than leaving the file to the one-hour rule.
    @Test
    fun `a dead record stays until its staging file could be removed`() =
        runTest {
            StagedUploadChild(root, profileDir).use { it.kill() }
            val sweep = StagingRecords(records, root)
            // Windows removes a file by the file's own rights, whatever its folder denies: there it is held open without delete sharing.
            val restore =
                if (isWindows()) {
                    val held = FileChannel.open(root.resolve(names(root).single()), StandardOpenOption.READ, ExtendedOpenOption.NOSHARE_DELETE)
                    ({ held.close() })
                } else {
                    denyWrite(root)
                }
            org.junit.Assume.assumeTrue("this platform cannot deny a removal", restore != null)

            try {
                sweep.sweep()
                assertEquals(1, names(root).size, "the leftover is still there: its removal is refused")
                assertEquals(1, names(records).size, "and so is the record that names it")
            } finally {
                restore?.invoke()
            }

            sweep.sweep()
            assertEquals(emptyList(), names(root))
            assertEquals(emptyList(), names(records))
        }

    @Test
    fun `a young staging file without a record stays`() =
        runTest {
            val unknown = Files.writeString(root.resolve("a.bin.0a1b2c3d.unidrive-tmp"), "an older engine may be writing this")

            provider().authenticate()

            assertTrue(Files.exists(unknown), "nothing proves its writer dead, so only its age can")
        }
}
