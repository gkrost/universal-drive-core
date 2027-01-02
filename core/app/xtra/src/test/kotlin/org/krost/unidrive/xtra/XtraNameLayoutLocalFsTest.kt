package org.krost.unidrive.xtra

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.localfs.LocalFsProvider
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.walk
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class XtraNameLayoutLocalFsTest {
    private fun harness(threshold: Int = XtraNameCodec.DEFAULT_SHORTEN_THRESHOLD): Triple<Path, XtraNameLayout, InMemoryXtraDirIdCache> {
        val dir = TestScratch.directory("xtra-name-localfs")
        val cloud = dir.resolve("cloud")
        Files.createDirectories(cloud)
        val provider = LocalFsProvider(cloud).also { runBlocking { it.authenticate() } }
        val ks = XtraSymmetricKeyStore(dir.resolve("xtra-sym.key"))
        ks.generate("testpassphrase123".toCharArray())
        val codec = XtraNameCodec(XtraNameKeys.deriveFrom(ks), shortenThreshold = threshold)
        val cache = InMemoryXtraDirIdCache()
        return Triple(cloud, XtraNameLayout(provider, codec, cache), cache)
    }

    @Test
    fun `no cleartext names or folder depth appear on localfs`() =
        runBlocking {
            val (cloud, layout, _) = harness()
            layout.createFolder("/taxes")
            layout.createFolder("/taxes/2026")
            layout.createFolder("/taxes/2026/receipts")
            layout.putFile("/taxes/2026/receipts/secret-invoice.pdf", "encrypted-body".toByteArray())

            val allRel = cloud.walk().filter { it != cloud }.map { cloud.relativize(it).toString() }.toList()
            assertTrue(allRel.isNotEmpty())
            for (rel in allRel) {
                assertFalse(rel.contains("taxes"), "cleartext leaked: $rel")
                assertFalse(rel.contains("2026"), "cleartext leaked: $rel")
                assertFalse(rel.contains("receipts"), "cleartext leaked: $rel")
                assertFalse(rel.contains("secret-invoice"), "cleartext leaked: $rel")
                assertTrue(rel == "d" || rel.startsWith("d/"), "unexpected top-level entry: $rel")
            }
            assertEquals("secret-invoice.pdf", layout.listChildren("/taxes/2026/receipts").single().name)
            assertContentEquals("encrypted-body".toByteArray(), layout.getFile("/taxes/2026/receipts/secret-invoice.pdf"))
        }

    @Test
    fun `identical filenames in different folders produce distinct ciphertext nodes`() =
        runBlocking {
            val (_, layout, _) = harness()
            layout.createFolder("/folderA")
            layout.createFolder("/folderB")
            val remoteA = layout.putFile("/folderA/notes.txt", "a".toByteArray())
            val remoteB = layout.putFile("/folderB/notes.txt", "b".toByteArray())
            assertNotEquals(remoteA.substringAfterLast('/'), remoteB.substringAfterLast('/'))
        }

    @Test
    fun `folder move rewrites one node only and leaves child buckets untouched`() =
        runBlocking {
            val (cloud, layout, _) = harness()
            layout.createFolder("/projects")
            layout.createFolder("/projects/alpha")
            val alphaDirId = layout.resolveDirId("/projects/alpha")
            val alphaBucket = cloud.resolve(layout.codec.bucketPath(alphaDirId))
            layout.putFile("/projects/alpha/file1.bin", "one".toByteArray())
            layout.putFile("/projects/alpha/file2.bin", "two".toByteArray())
            val filesBefore = alphaBucket.walk().filter { it != alphaBucket }.map { it to Files.getLastModifiedTime(it) }.toMap()

            layout.moveFolder("/projects/alpha", "/projects/beta")

            assertEquals(alphaDirId, layout.resolveDirId("/projects/beta"))
            val filesAfter = alphaBucket.walk().filter { it != alphaBucket }.map { it to Files.getLastModifiedTime(it) }.toMap()
            assertEquals(filesBefore, filesAfter)
            assertEquals(listOf("file1.bin", "file2.bin"), layout.listChildren("/projects/beta").map { it.name })
            assertEquals(listOf("beta"), layout.listChildren("/projects").map { it.name })
        }

    @Test
    fun `long name round trips cleanly across create list read and delete`() =
        runBlocking {
            val (cloud, layout, _) = harness(threshold = 60)
            val longName = "very-long-document-name-" + "x".repeat(90) + ".txt"
            val remotePath = layout.putFile("/$longName", "long-content".toByteArray())
            assertTrue(remotePath.contains(".c9s/contents.c9r"), "expected shortened path, got $remotePath")
            val shortDir = cloud.resolve(remotePath.removePrefix("/")).parent
            assertTrue(Files.exists(shortDir.resolve(XtraNameCodec.NAME_FILE)))
            assertEquals(listOf(longName), layout.listChildren("/").map { it.name })
            assertContentEquals("long-content".toByteArray(), layout.getFile("/$longName"))
            layout.deleteFile("/$longName")
            assertTrue(layout.listChildren("/").isEmpty())
        }

    @Test
    fun `dirid backup recovers a missing dir node`() =
        runBlocking {
            val (cloud, layout, cache) = harness()
            layout.createFolder("/docs")
            val docsDirId = layout.resolveDirId("/docs")
            layout.putFile("/docs/hello.txt", "world".toByteArray())

            val rootBucket = cloud.resolve(layout.codec.bucketPath(XtraNameCodec.ROOT_DIR_ID))
            val docsNode = rootBucket.resolve(layout.codec.encryptName("docs", XtraNameCodec.ROOT_DIR_ID))
            Files.delete(docsNode.resolve(XtraNameCodec.DIR_FILE))
            cache.invalidateSubtree("/docs")

            val before = layout.scanAndRepair(repairFromBackup = false)
            assertFalse(before.isHealthy)
            assertTrue(before.issues.any { it.kind == XtraNameIssueKind.MISSING_DIR_NODE })
            assertTrue(before.issues.any { it.kind == XtraNameIssueKind.ORPHAN_BUCKET })

            val repaired = layout.scanAndRepair(repairFromBackup = true)
            assertEquals(1, repaired.repairedCount)
            assertTrue(repaired.isHealthy)
            assertEquals(docsDirId, layout.resolveDirId("/docs"))
            assertContentEquals("world".toByteArray(), layout.getFile("/docs/hello.txt"))
        }

    @Test
    fun `conflict copy surfaces safely in directory listing`() =
        runBlocking {
            val (cloud, layout, _) = harness()
            layout.putFile("/note.txt", "orig".toByteArray())
            val rootBucket = cloud.resolve(layout.codec.bucketPath(XtraNameCodec.ROOT_DIR_ID))
            val enc = layout.codec.encryptName("note.txt", XtraNameCodec.ROOT_DIR_ID)
            val conflictName = enc.removeSuffix(".c9r") + " (1).c9r"
            Files.write(rootBucket.resolve(conflictName), "copy".toByteArray())

            val entries = layout.listChildren("/")
            assertEquals(listOf("note (1).txt", "note.txt"), entries.map { it.name })
            assertEquals(" (1)", entries.first().conflictSuffix)
        }

    @Test
    fun `corrupted dir node fails safely and is reported by scan`() =
        runBlocking {
            val (cloud, layout, cache) = harness()
            layout.createFolder("/bad")
            val rootBucket = cloud.resolve(layout.codec.bucketPath(XtraNameCodec.ROOT_DIR_ID))
            val node = rootBucket.resolve(layout.codec.encryptName("bad", XtraNameCodec.ROOT_DIR_ID))
            Files.write(node.resolve(XtraNameCodec.DIR_FILE), byteArrayOf(1, 2, 3, 4))
            cache.invalidateSubtree("/bad")

            assertFailsWith<XtraNameFormatException> { layout.resolveDirId("/bad") }
            val report = layout.scanAndRepair()
            assertTrue(report.issues.any { it.kind == XtraNameIssueKind.CORRUPT_DIR_NODE })
        }

    @Test
    fun `invalid name c9s fails safely and is reported by scan`() =
        runBlocking {
            val (cloud, layout, _) = harness(threshold = 60)
            val longName = "z".repeat(80) + ".txt"
            val remotePath = layout.putFile("/$longName", "data".toByteArray())
            val nameFile = cloud.resolve(remotePath.removePrefix("/")).parent.resolve(XtraNameCodec.NAME_FILE)
            Files.writeString(nameFile, "tampered-name.c9r")

            assertFailsWith<XtraNameFormatException> { layout.listChildren("/") }
            val report = layout.scanAndRepair()
            assertTrue(report.issues.any { it.kind == XtraNameIssueKind.INVALID_NAME_FILE })
        }

    @Test
    fun `collision refuses to overwrite existing entry`() =
        runBlocking {
            val (_, layout, _) = harness()
            layout.createFolder("/dup")
            layout.putFile("/dup/keep.txt", "safe".toByteArray())

            assertFailsWith<XtraNameCollisionException> { layout.createFolder("/dup") }
            assertFailsWith<XtraNameCollisionException> { layout.putFile("/dup", "bad".toByteArray()) }
            assertContentEquals("safe".toByteArray(), layout.getFile("/dup/keep.txt"))
        }

    @Test
    fun `stale cached dir id fails safely and invalidates cache entry`() =
        runBlocking {
            val (_, layout, cache) = harness()
            layout.ensureRoot()
            cache.put("/ghost", "00000000-0000-0000-0000-000000000000")

            assertFailsWith<XtraNameFormatException> { layout.resolveDirId("/ghost") }
            assertNull(cache.get("/ghost"))
        }
}
