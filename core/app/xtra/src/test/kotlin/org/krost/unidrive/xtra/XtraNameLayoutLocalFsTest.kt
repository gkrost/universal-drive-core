package org.krost.unidrive.xtra

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.ProviderException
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
    /** A provider whose lookups fail like a 503 for the paths a test names. */
    private class FlakyProvider(
        private val inner: CloudProvider,
    ) : CloudProvider by inner {
        var failMetadata: (String) -> Boolean = { false }
        var failListing: (String) -> Boolean = { false }

        override suspend fun getMetadata(path: String): CloudItem = if (failMetadata(path)) throw ProviderException("503") else inner.getMetadata(path)

        override suspend fun listChildren(path: String): List<CloudItem> = if (failListing(path)) throw ProviderException("503") else inner.listChildren(path)
    }

    private fun harness(
        threshold: Int = XtraNameCodec.DEFAULT_SHORTEN_THRESHOLD,
        wrap: (CloudProvider) -> CloudProvider = { it },
    ): Triple<Path, XtraNameLayout, InMemoryXtraDirIdCache> {
        val dir = TestScratch.directory("xtra-name-localfs")
        val cloud = dir.resolve("cloud")
        Files.createDirectories(cloud)
        val provider = LocalFsProvider(cloud).also { runBlocking { it.authenticate() } }
        val ks = XtraSymmetricKeyStore(dir.resolve("xtra-sym.key"))
        ks.generate("testpassphrase123".toCharArray())
        val codec = XtraNameCodec(XtraNameKeys.deriveFrom(ks), shortenThreshold = threshold)
        val cache = InMemoryXtraDirIdCache()
        return Triple(cloud, XtraNameLayout(wrap(provider), codec, cache), cache)
    }

    private fun flakyHarness(threshold: Int = XtraNameCodec.DEFAULT_SHORTEN_THRESHOLD): Triple<Path, XtraNameLayout, FlakyProvider> {
        lateinit var flaky: FlakyProvider
        val (cloud, layout, _) = harness(threshold) { FlakyProvider(it).also { wrapped -> flaky = wrapped } }
        return Triple(cloud, layout, flaky)
    }

    private fun rootNode(
        cloud: Path,
        layout: XtraNameLayout,
        name: String,
    ): Path = cloud.resolve(layout.codec.bucketPath(XtraNameCodec.ROOT_DIR_ID)).resolve(layout.codec.encryptName(name, XtraNameCodec.ROOT_DIR_ID))

    private suspend fun lostAndFoundFiles(layout: XtraNameLayout): List<String> =
        layout.listChildren("/lost+found").flatMap { folder -> layout.listChildren(folder.cleartextPath).map { it.name } }

    @Test
    fun `no cleartext names or folder depth appear on localfs`() =
        runBlocking<Unit> {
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
        runBlocking<Unit> {
            val (_, layout, _) = harness()
            layout.createFolder("/folderA")
            layout.createFolder("/folderB")
            val remoteA = layout.putFile("/folderA/notes.txt", "a".toByteArray())
            val remoteB = layout.putFile("/folderB/notes.txt", "b".toByteArray())
            assertNotEquals(remoteA.substringAfterLast('/'), remoteB.substringAfterLast('/'))
        }

    @Test
    fun `folder move rewrites one node only and leaves child buckets untouched`() =
        runBlocking<Unit> {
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
        runBlocking<Unit> {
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
    fun `a folder whose dir node is lost comes back under lost and found`() =
        runBlocking<Unit> {
            val (cloud, layout, cache) = harness()
            layout.createFolder("/docs")
            val docsDirId = layout.resolveDirId("/docs")
            layout.putFile("/docs/hello.txt", "world".toByteArray())
            Files.delete(rootNode(cloud, layout, "docs").resolve(XtraNameCodec.DIR_FILE))
            cache.invalidateSubtree("/docs")

            val before = layout.scanAndRepair(repairFromBackup = false)
            assertTrue(before.issues.any { it.kind == XtraNameIssueKind.MISSING_DIR_NODE })
            assertTrue(before.issues.any { it.kind == XtraNameIssueKind.ORPHAN_BUCKET })

            val repaired = layout.scanAndRepair(repairFromBackup = true)
            assertEquals(1, repaired.repairedCount)
            val adopted = layout.listChildren("/lost+found").single()
            assertEquals(docsDirId, layout.resolveDirId(adopted.cleartextPath))
            assertContentEquals("world".toByteArray(), layout.getFile("${adopted.cleartextPath}/hello.txt"))
            assertEquals(0, layout.scanAndRepair(repairFromBackup = true).repairedCount)
        }

    @Test
    fun `repair never puts a deleted folder's files into another folder`() =
        runBlocking<Unit> {
            val (cloud, layout, _) = harness()
            layout.createFolder("/deleted")
            layout.putFile("/deleted/old-secret.txt", "old".toByteArray())
            layout.deleteFolder("/deleted")
            // A move to /pictures that stopped before it wrote dir.c9r: one such node, and one orphan bucket that is not its own.
            Files.createDirectory(rootNode(cloud, layout, "pictures"))
            val picturesNode = rootNode(cloud, layout, "pictures").resolve(XtraNameCodec.DIR_FILE)

            val report = layout.scanAndRepair(repairFromBackup = true)

            assertFalse(Files.exists(picturesNode), "repair must not guess which bucket a node belongs to")
            assertTrue(report.issues.any { it.kind == XtraNameIssueKind.MISSING_DIR_NODE })
            assertTrue("old-secret.txt" in lostAndFoundFiles(layout))
        }

    @Test
    fun `a bucket listing that fails aborts the repair`() =
        runBlocking<Unit> {
            val (cloud, layout, flaky) = flakyHarness()
            layout.createFolder("/live")
            layout.createFolder("/live/inner")
            layout.putFile("/live/inner/keep.txt", "keep".toByteArray())
            val liveBucket = "/" + layout.codec.bucketPath(layout.resolveDirId("/live"))
            flaky.failListing = { it == liveBucket }
            val before = cloud.walk().map { cloud.relativize(it).toString() }.sorted().toList()

            assertFailsWith<ProviderException> { layout.scanAndRepair(repairFromBackup = true) }

            assertEquals(before, cloud.walk().map { cloud.relativize(it).toString() }.sorted().toList())
        }

    @Test
    fun `repair leaves an empty orphan bucket alone`() =
        runBlocking<Unit> {
            val (_, layout, _) = harness()
            layout.createFolder("/empty")
            layout.deleteFolder("/empty")

            assertEquals(0, layout.scanAndRepair(repairFromBackup = true).repairedCount)
            assertTrue(layout.listChildren("/").isEmpty())
        }

    @Test
    fun `a folder with an unreadable long name is not adopted a second time`() =
        runBlocking<Unit> {
            val (cloud, layout, _) = harness(threshold = 60)
            val longName = "folder-" + "y".repeat(80)
            layout.createFolder("/$longName")
            layout.putFile("/$longName/a.txt", "a".toByteArray())
            val root = cloud.resolve(layout.codec.bucketPath(XtraNameCodec.ROOT_DIR_ID))
            val shortDir = Files.list(root).use { entries -> entries.filter { it.toString().endsWith(XtraNameCodec.SHORT_SUFFIX) }.findFirst().get() }
            Files.writeString(shortDir.resolve(XtraNameCodec.NAME_FILE), "tampered-name.c9r")

            val report = layout.scanAndRepair(repairFromBackup = true)

            assertEquals(0, report.repairedCount)
            assertTrue(report.issues.any { it.kind == XtraNameIssueKind.INVALID_NAME_FILE })
        }

    @Test
    fun `a transient error never lets deleteFile remove a folder`() =
        runBlocking<Unit> {
            val (_, layout, flaky) = flakyHarness()
            layout.createFolder("/d")
            layout.putFile("/d/keep.txt", "keep".toByteArray())
            flaky.failMetadata = { it.endsWith("/" + XtraNameCodec.DIR_FILE) }

            assertFailsWith<ProviderException> { layout.deleteFile("/d") }

            flaky.failMetadata = { false }
            assertContentEquals("keep".toByteArray(), layout.getFile("/d/keep.txt"))
        }

    @Test
    fun `a transient error never shows a folder as a file`() =
        runBlocking<Unit> {
            val (_, layout, flaky) = flakyHarness()
            layout.createFolder("/d")
            flaky.failMetadata = { it.endsWith("/" + XtraNameCodec.DIR_FILE) }

            assertFailsWith<ProviderException> { layout.listChildren("/") }
        }

    @Test
    fun `a transient error never makes the scan report a healthy drive`() =
        runBlocking<Unit> {
            val (_, layout, flaky) = flakyHarness()
            layout.createFolder("/d")
            flaky.failMetadata = { it == "/" + XtraNameCodec.DATA_DIR }

            assertFailsWith<ProviderException> { layout.scanAndRepair() }
        }

    @Test
    fun `a transient error never reports a long file as empty`() =
        runBlocking<Unit> {
            val (_, layout, flaky) = flakyHarness(threshold = 60)
            layout.putFile("/" + "z".repeat(80), "data".toByteArray())
            flaky.failMetadata = { it.endsWith("/" + XtraNameCodec.CONTENTS_FILE) }

            assertFailsWith<ProviderException> { layout.listChildren("/") }
        }

    @Test
    fun `a trailing space names a different file`() =
        runBlocking<Unit> {
            val (_, layout, _) = harness()
            layout.putFile("/report", "plain".toByteArray())
            layout.putFile("/report ", "spaced".toByteArray())

            layout.deleteFile("/report ")

            assertEquals(listOf("report"), layout.listChildren("/").map { it.name })
            assertContentEquals("plain".toByteArray(), layout.getFile("/report"))
        }

    @Test
    fun `the in-memory cache keeps a trailing space apart`() {
        val cache = InMemoryXtraDirIdCache()
        cache.put("/docs ", "spaced")

        assertNull(cache.get("/docs"))
        assertEquals("spaced", cache.get("/docs "))
    }

    @Test
    fun `moving a folder into its own subtree is refused and loses nothing`() =
        runBlocking<Unit> {
            val (_, layout, _) = harness()
            layout.createFolder("/a")
            layout.createFolder("/a/sub")
            layout.putFile("/a/keep.txt", "keep".toByteArray())

            for (target in listOf("/a/b", "/a/sub/b", "//a/b")) {
                assertFailsWith<IllegalArgumentException>(target) { layout.moveFolder("/a", target) }
            }

            assertEquals(listOf("a"), layout.listChildren("/").map { it.name })
            assertContentEquals("keep".toByteArray(), layout.getFile("/a/keep.txt"))
        }

    @Test
    fun `conflict copy surfaces safely in directory listing`() =
        runBlocking<Unit> {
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
        runBlocking<Unit> {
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
        runBlocking<Unit> {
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
        runBlocking<Unit> {
            val (_, layout, _) = harness()
            layout.createFolder("/dup")
            layout.putFile("/dup/keep.txt", "safe".toByteArray())

            assertFailsWith<XtraNameCollisionException> { layout.createFolder("/dup") }
            assertFailsWith<XtraNameCollisionException> { layout.putFile("/dup", "bad".toByteArray()) }
            assertContentEquals("safe".toByteArray(), layout.getFile("/dup/keep.txt"))
        }

    @Test
    fun `stale cached dir id fails safely and invalidates cache entry`() =
        runBlocking<Unit> {
            val (_, layout, cache) = harness()
            layout.ensureRoot()
            cache.put("/ghost", "00000000-0000-0000-0000-000000000000")

            assertFailsWith<XtraNameFormatException> { layout.resolveDirId("/ghost") }
            assertNull(cache.get("/ghost"))
        }
}
