package org.krost.unidrive.xtra

import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.ProviderException
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.RemoteContentRefusedDownloadException
import org.krost.unidrive.RemoteContentRefusedForVersionException
import org.krost.unidrive.http.StagingDrops
import org.krost.unidrive.sync.FakeCloudProvider
import java.io.InputStream
import java.io.OutputStream
import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.HexFormat
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

class XtraEncryptedProviderTest {

    private fun keys(dir: Path): Lazy<XtraKeyManager> {
        val km = XtraKeyManager(dir.resolve("xtra.key"))
        km.generate("testpass1234".toCharArray())
        return lazy { km }
    }

    // The chain the CLI wires: the listings decorator (plaintext sizes) below the cipher.
    private fun provider(
        inner: CloudProvider,
        keys: Lazy<XtraKeyManager>,
    ): CloudProvider = provider(inner, AesGcmStrategy(keys))

    private fun provider(
        inner: CloudProvider,
        strategy: XtraEncryptionStrategy,
    ): CloudProvider = XtraEncryptedProvider(XtraPlaintextListings(inner, strategy), strategy)

    @Test
    fun `a fresh ciphertext stage cannot resume a previous call`() {
        val resumable = object : CloudProvider by FakeCloudProvider() {
            override val resumesDownloads = true
        }
        val wrapper = provider(resumable, lazy { error("no key needed for capabilities") })
        assertEquals(false, wrapper.resumesDownloads)
    }

    @Test
    fun `upload encrypts and download decrypts round-trip`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))

        val localFile = tmpDir.resolve("test.txt")
        Files.writeString(localFile, "Hello, X-tra!")

        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/test.txt") }

        // The stored bytes carry the XTRA header, not the plaintext.
        val stored = storage["/test.txt"]!!
        assertEquals("XTRA", String(stored.copyOfRange(0, 4)))

        val dest = tmpDir.resolve("downloaded.txt")
        kotlinx.coroutines.runBlocking { xtra.download("/test.txt", dest) }
        assertEquals("Hello, X-tra!", Files.readString(dest))
    }

    // gkrost/unidrive-cli#1018 item 16: an inner provider that hashes the bytes its upload read (Internxt's encrypt pass) hashes
    // the ciphertext this layer hands it. The engines record the answer's digest as what was sent and compare a later download's
    // plaintext digest with it, so the answer must name the plaintext's.
    @Test
    fun `the upload answer names the SHA-256 of the plaintext it encrypted, not the inner provider's of the ciphertext`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val inner = FakeCloudProvider().apply { reportSentSha256 = { bytes -> sha256Hex(bytes) } }
        val xtra = provider(inner, keys(tmpDir))
        val localFile = tmpDir.resolve("sent.txt")
        val original = "the bytes that were sent".toByteArray()
        Files.write(localFile, original)

        val answer = kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/sent.txt") }

        assertEquals(sha256Hex(original), answer.sentSha256)
    }

    private fun sha256Hex(bytes: ByteArray): String = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))

    @Test
    fun `downloadWithHash answers the plaintext bytes and digest`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))

        val localFile = tmpDir.resolve("hashed.txt")
        val original = "hash me".toByteArray()
        Files.write(localFile, original)
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/hashed.txt") }

        val dest = tmpDir.resolve("hashed-dl.txt")
        val receipt = kotlinx.coroutines.runBlocking { xtra.downloadWithHash("/hashed.txt", dest) }
        assertEquals(original.size.toLong(), receipt.bytesWritten)
        assertEquals(
            HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(original)),
            receipt.plaintextSha256,
        )
        assertContentEquals(original, Files.readAllBytes(dest))
    }

    // #1512: the inner provider's digest would name the ciphertext; the wrapper answers the plaintext's, so the inner one is not asked for.
    @Test
    fun `the inner download of an encrypted file is not asked for a digest it would discard`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val inner = DigestAskedInner(InMemoryProvider(storage))
        val xtra = provider(inner, keys(tmpDir))
        val localFile = tmpDir.resolve("asked.txt")
        val original = "hash me once".toByteArray()
        Files.write(localFile, original)
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/asked.txt") }

        val byPath = kotlinx.coroutines.runBlocking { xtra.downloadWithHash("/asked.txt", tmpDir.resolve("asked-1.txt")) }
        val byId = kotlinx.coroutines.runBlocking { xtra.downloadByIdWithHash("id-1", "/asked.txt", tmpDir.resolve("asked-2.txt")) }

        assertEquals(listOf(false, false), inner.asked)
        val plain = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(original))
        assertEquals(plain, byPath.plaintextSha256, "the wrapper still answers the plaintext's digest")
        assertEquals(plain, byId.plaintextSha256)
    }

    @Test
    fun `downloadById and downloadByIdWithHash also decrypt`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))

        val localFile = tmpDir.resolve("byid.txt")
        Files.writeString(localFile, "ById test")
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/byid.txt") }

        val dest = tmpDir.resolve("byid-dl.txt")
        kotlinx.coroutines.runBlocking { xtra.downloadById("id-1", "/byid.txt", dest) }
        assertEquals("ById test", Files.readString(dest))

        val dest2 = tmpDir.resolve("byid-dl2.txt")
        val receipt = kotlinx.coroutines.runBlocking { xtra.downloadByIdWithHash("id-1", "/byid.txt", dest2) }
        assertEquals("ById test", Files.readString(dest2))
        assertEquals(9L, receipt.bytesWritten)
    }

    @Test
    fun `a plain remote file is a permanent content refusal telling the user what to do`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        storage["/plain.txt"] = "not encrypted".toByteArray()
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))

        val dest = tmpDir.resolve("plain.txt")
        val refused =
            assertFailsWith<RemoteContentRefusedDownloadException> {
                kotlinx.coroutines.runBlocking { xtra.download("/plain.txt", dest) }
            }
        assertEquals("not encrypted; upload it again under X-tra or turn X-tra off", refused.reason)
        assertEquals(true, refused.message!!.startsWith(refused.reason), refused.message)
    }

    // gkrost/unidrive-cli#1322: the upload zeroes its per-file key in a finally; the download's unwrapped key must
    // not outlive its decrypt either. The double keeps the reference of every array the decrypt was handed, so the
    // tests answer whether the provider zeroed it once the decrypt answered. If these tests are removed or loosened,
    // the unwrapped file key of every download stays in the heap for the rest of the process.
    @Test
    fun `the download zeroes the file key it unwrapped once the decrypt answered`() {
        val tmpDir = TestScratch.directory("xtra-provider-key-zero")
        val storage = mutableMapOf<String, ByteArray>()
        val strategy = RecordingStrategy(AesGcmStrategy(keys(tmpDir)))
        val xtra = provider(InMemoryProvider(storage), strategy)
        val localFile = tmpDir.resolve("zero.txt")
        Files.writeString(localFile, "zero me after the download")
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/zero.txt") }

        val dest = tmpDir.resolve("zero-out.txt")
        kotlinx.coroutines.runBlocking { xtra.download("/zero.txt", dest) }
        assertEquals("zero me after the download", Files.readString(dest))

        assertEquals(1, strategy.handedToDecrypt.size)
        assertTrue(
            strategy.handedToDecrypt.single().all { it == 0.toByte() },
            "the unwrapped file key is zeroed after the decrypt answered",
        )
    }

    @Test
    fun `a download whose decrypt fails its integrity check still zeroes the file key it unwrapped`() {
        val tmpDir = TestScratch.directory("xtra-provider-key-zero-fail")
        val storage = mutableMapOf<String, ByteArray>()
        val strategy = RecordingStrategy(AesGcmStrategy(keys(tmpDir)))
        val xtra = provider(InMemoryProvider(storage), strategy)
        val localFile = tmpDir.resolve("tampered.txt")
        Files.writeString(localFile, "fail the tag")
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/tampered.txt") }
        // The stored payload's last byte is inside the final segment's tag: the decrypt fails mid-stream.
        storage["/tampered.txt"] = storage["/tampered.txt"]!!.also {
            it[it.size - 1] = (it[it.size - 1].toInt() xor 0x5A).toByte()
        }

        val dest = tmpDir.resolve("tampered-out.txt")
        assertFailsWith<RemoteContentRefusedDownloadException> {
            kotlinx.coroutines.runBlocking { xtra.download("/tampered.txt", dest) }
        }

        assertEquals(1, strategy.handedToDecrypt.size)
        assertTrue(
            strategy.handedToDecrypt.single().all { it == 0.toByte() },
            "the unwrapped file key is zeroed even when the decrypt throws",
        )
    }

    @Test
    fun `a plain remote file refusal holds for the version of the object, not for a time`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        storage["/plain.txt"] = "not encrypted".toByteArray()
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))

        assertFailsWith<RemoteContentRefusedForVersionException> {
            kotlinx.coroutines.runBlocking { xtra.download("/plain.txt", tmpDir.resolve("plain.txt")) }
        }
    }

    @Test
    fun `empty file round-trip`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))

        val emptyFile = tmpDir.resolve("empty.dat")
        Files.createFile(emptyFile)

        kotlinx.coroutines.runBlocking { xtra.upload(emptyFile, "/empty.dat") }

        val stored = storage["/empty.dat"]!!
        assertEquals("XTRA", String(stored.copyOfRange(0, 4)))

        val dest = tmpDir.resolve("empty-dl.dat")
        kotlinx.coroutines.runBlocking { xtra.download("/empty.dat", dest) }
        assertEquals(0L, Files.size(dest))
    }

    @Test
    fun `large file round-trip`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))

        val localFile = tmpDir.resolve("large.bin")
        val original = ByteArray(500_000).also { java.security.SecureRandom().nextBytes(it) }
        Files.write(localFile, original)

        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/large.bin") }
        val dest = tmpDir.resolve("large-dl.bin")
        kotlinx.coroutines.runBlocking { xtra.download("/large.bin", dest) }
        assertContentEquals(original, Files.readAllBytes(dest))
    }

    // windows/cli#722: the decryption used to open the real destination, so a ciphertext that failed its tag in a later
    // segment left the earlier segments' plaintext behind, in place of the file the user had.
    private fun stageAndDecryptFails(
        corrupt: (ByteArray) -> ByteArray,
    ) {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))
        val original = ByteArray(200_000) { (it * 31 + 7).toByte() }
        val localFile = tmpDir.resolve("src.bin")
        Files.write(localFile, original)
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/f.bin") }
        storage["/f.bin"] = corrupt(storage.getValue("/f.bin"))

        val destDir = Files.createDirectory(tmpDir.resolve("dest"))
        val dest = destDir.resolve("f.bin")
        val previous = "the previous content".toByteArray()
        Files.write(dest, previous)

        val failure = assertFailsWith<RemoteContentRefusedDownloadException> {
            kotlinx.coroutines.runBlocking { xtra.download("/f.bin", dest) }
        }
        assertEquals("authentication failed", failure.reason)
        assertContentEquals(previous, Files.readAllBytes(dest), "the failed download must leave the previous file")
        assertEquals(listOf("f.bin"), Files.list(destDir).use { l -> l.map { it.fileName.toString() }.toList() }, "no staging file is left")

        // The WithHash variants stage the same way.
        assertFailsWith<RemoteContentRefusedDownloadException> {
            kotlinx.coroutines.runBlocking { xtra.downloadWithHash("/f.bin", dest) }
        }
        assertContentEquals(previous, Files.readAllBytes(dest))
        assertEquals(listOf("f.bin"), Files.list(destDir).use { l -> l.map { it.fileName.toString() }.toList() })
    }

    @Test
    fun `a truncated ciphertext leaves the previous destination untouched and no staging file`() =
        stageAndDecryptFails { it.copyOf(it.size - 20_000) }

    @Test
    fun `a tag failure in the first segment leaves the previous destination untouched`() =
        stageAndDecryptFails { stored -> stored.copyOf().also { it[300] = (it[300].toInt() xor 0x55).toByte() } }

    // #1407: a streamed read watches the destination and counts the drops of its staging file (StagingDrops).
    private fun dropsOfADownload(
        corrupt: (ByteArray) -> ByteArray,
        outcome: (download: () -> Unit) -> Unit,
    ): Int {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))
        val localFile = tmpDir.resolve("src.bin")
        Files.write(localFile, ByteArray(200_000) { (it * 31 + 7).toByte() })
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/f.bin") }
        storage["/f.bin"] = corrupt(storage.getValue("/f.bin"))
        val dest = Files.createDirectory(tmpDir.resolve("dest")).resolve("f.bin")
        var n = 0
        val count = { n++; Unit }
        StagingDrops.watch(dest, count)
        try {
            outcome { kotlinx.coroutines.runBlocking { xtra.download("/f.bin", dest) } }
        } finally {
            StagingDrops.unwatch(dest, count)
        }
        return n
    }

    @Test
    fun `a decrypt that fails after writing plaintext tells a streamed reader that its staging file is gone`() {
        // The earlier segments authenticate and are written; the cut one fails its tag.
        val n = dropsOfADownload({ it.copyOf(it.size - 20_000) }) { assertFailsWith<RemoteContentRefusedDownloadException> { it() } }

        assertEquals(1, n)
    }

    @Test
    fun `a decrypt that fails before any plaintext and a good one drop nothing`() {
        val firstSegment = { stored: ByteArray -> stored.copyOf().also { it[300] = (it[300].toInt() xor 0x55).toByte() } }
        assertEquals(0, dropsOfADownload(firstSegment) { assertFailsWith<RemoteContentRefusedDownloadException> { it() } })

        assertEquals(0, dropsOfADownload({ it }) { it() })
    }

    @Test
    fun `a good download replaces the destination and leaves no staging file`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))
        val original = ByteArray(200_000) { (it * 17).toByte() }
        val localFile = tmpDir.resolve("src.bin")
        Files.write(localFile, original)
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/g.bin") }

        val destDir = Files.createDirectory(tmpDir.resolve("dest"))
        val dest = destDir.resolve("g.bin")
        Files.write(dest, "old".toByteArray())
        assertEquals(200_000L, kotlinx.coroutines.runBlocking { xtra.download("/g.bin", dest) })
        assertContentEquals(original, Files.readAllBytes(dest))
        val receipt = kotlinx.coroutines.runBlocking { xtra.downloadWithHash("/g.bin", dest, 1_700_000_000_000L) }
        assertEquals(200_000L, receipt.bytesWritten)
        assertEquals(1_700_000_000_000L, Files.getLastModifiedTime(dest).toMillis())
        assertEquals(listOf("g.bin"), Files.list(destDir).use { l -> l.map { it.fileName.toString() }.toList() })
    }

    // windows/cli#722 review: the staging file is owner-only from the first byte on, and the replacement takes the
    // permissions of the file it replaces instead of the staging file's — the previous file's modes must survive the
    // download. POSIX modes only; Windows has no mode bits to assert (there the staging file is owner-restricted and
    // the moved file keeps that).
    private fun posix(): Boolean = FileSystems.getDefault().supportedFileAttributeViews().contains("posix")

    private fun downloadOver(
        dest: Path,
        previousPerms: String?,
    ) {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))
        val original = ByteArray(50_000) { (it * 3).toByte() }
        val localFile = tmpDir.resolve("src.bin")
        Files.write(localFile, original)
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/h.bin") }

        Files.write(dest, "the previous content".toByteArray())
        if (previousPerms != null) {
            Files.setPosixFilePermissions(dest, java.nio.file.attribute.PosixFilePermissions.fromString(previousPerms))
        }
        kotlinx.coroutines.runBlocking { xtra.download("/h.bin", dest) }
        assertContentEquals(original, Files.readAllBytes(dest))
        assertEquals(listOf(dest.fileName.toString()), Files.list(dest.parent).use { l -> l.map { it.fileName.toString() }.toList() })
    }

    @Test
    fun `the replacement keeps the previous file's permissions instead of the staging file's`() {
        if (!posix()) return
        val dest = TestScratch.directory("xtra-provider-test").resolve("h.bin")

        downloadOver(dest, "rw-------")

        assertEquals(
            java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"),
            Files.getPosixFilePermissions(dest),
            "a download must not widen the file it replaces",
        )
    }

    @Test
    fun `the replacement keeps a wider destination's modes`() {
        if (!posix()) return
        val dest = TestScratch.directory("xtra-provider-test").resolve("h.bin")

        downloadOver(dest, "rw-rw-r--")

        assertEquals(
            java.nio.file.attribute.PosixFilePermissions.fromString("rw-rw-r--"),
            Files.getPosixFilePermissions(dest),
            "the staged file's owner-only modes are not final when the previous file was wider",
        )
    }

    @Test
    fun `a download to a destination that does not exist yet lands owner-only`() {
        if (!posix()) return
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))
        val original = ByteArray(50_000) { (it * 11).toByte() }
        val localFile = tmpDir.resolve("src.bin")
        Files.write(localFile, original)
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/i.bin") }

        val dest = tmpDir.resolve("fresh").resolve("i.bin")
        kotlinx.coroutines.runBlocking { xtra.download("/i.bin", dest) }
        assertContentEquals(original, Files.readAllBytes(dest))
        assertEquals(
            java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"),
            Files.getPosixFilePermissions(dest),
            "the plaintext of the encrypted layer has no previous file to take its permissions from: owner-only",
        )
    }

    @Test
    fun `the key loads lazily, a listing never touches it`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        var loaded = false
        val keys = lazy {
            loaded = true
            XtraKeyManager(tmpDir.resolve("xtra.key")).also { it.generate("testpass1234".toCharArray()) }
        }
        val xtra = provider(InMemoryProvider(storage), keys)

        kotlinx.coroutines.runBlocking { xtra.listChildren("/") }
        assertEquals(false, loaded)

        // A download of bytes without the header refuses before any key demand: the failure needs no secret.
        storage["/plain.txt"] = "not encrypted".toByteArray()
        assertFailsWith<ProviderException> {
            kotlinx.coroutines.runBlocking { xtra.download("/plain.txt", tmpDir.resolve("out")) }
        }
        assertEquals(false, loaded)

        // The first content operation that keys the content — the wrap of an upload — demands it.
        val localFile = tmpDir.resolve("keyed.txt")
        Files.writeString(localFile, "demand it")
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/keyed.txt") }
        assertEquals(true, loaded)
    }

    @Test
    fun `upload forwards the replace and conditional-write parameters`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val inner = InMemoryProvider(mutableMapOf<String, ByteArray>())
        val xtra = provider(inner, keys(tmpDir))

        val localFile = tmpDir.resolve("fwd.txt")
        Files.writeString(localFile, "forwarded")

        val item = kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/fwd.txt", existingRemoteId = "uuid-7", ifMatchETag = "etag-9") }
        assertEquals("uuid-7", item.id)
        assertEquals("etag-9", inner.lastUploadIfMatch)
    }

    // The engines' size contracts hold what a listing said against the bytes a download writes (#80, the mirror's
    // completeness check, the warm-cache size match): every item crossing the wrapper up answers the plaintext size.
    @Test
    fun `listings and metadata answer the plaintext size`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val inner = FakeCloudProvider()
        val xtra = provider(inner, keys(tmpDir))

        val localFile = tmpDir.resolve("sized.txt")
        val original = "Hello, sized world!"
        Files.writeString(localFile, original)

        // The upload's answer is already plaintext-sized; what the cloud lists for the stored object is not:
        // its own size is the ciphertext's, and its hash names those bytes.
        val uploaded = kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/sized.txt") }
        val listed = uploaded.copy(size = inner.files.getValue("/sized.txt").size.toLong())
        assertTrue(listed.size > original.length, "the test means something only if the wrapper adds bytes: ${listed.size}")
        inner.deltaItems = listOf(listed)
        inner.childrenByParent["/"] = listOf(listed)

        kotlinx.coroutines.runBlocking {
            assertEquals(original.length.toLong(), xtra.getMetadata("/sized.txt").size)
            assertEquals(original.length.toLong(), xtra.delta(null).items.single().size)
            assertEquals(original.length.toLong(), xtra.listChildren("/").single().size)
            assertEquals(original.length.toLong(), xtra.upload(localFile, "/sized.txt").size)
        }
    }

    // The mirror restores the mtime itself only when the receipt says the provider did not apply it; the
    // decryption lands the plaintext in a fresh file, so the wrapper applies the target and says so.
    @Test
    fun `the hash variants apply the target mtime and answer the decrypted stats`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val inner = FakeCloudProvider()
        val xtra = provider(inner, keys(tmpDir))

        val localFile = tmpDir.resolve("mtime.txt")
        val original = "timed content"
        Files.write(localFile, original.toByteArray())
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/mtime.txt") }

        val target = 1_700_000_000_000L
        val dest = tmpDir.resolve("mtime-dl.txt")
        val receipt = kotlinx.coroutines.runBlocking { xtra.downloadWithHash("/mtime.txt", dest, target) }

        assertEquals(target, Files.getLastModifiedTime(dest).toMillis())
        assertEquals(original.length.toLong(), receipt.bytesWritten)
        assertEquals(receipt.bytesWritten, receipt.stagedSize)
        assertEquals(target, receipt.stagedMtimeMillis)
        assertEquals(true, receipt.mtimeAppliedBeforePlacement)
        assertContentEquals(original.toByteArray(), Files.readAllBytes(dest))
    }

    // The provider's hash answers name the ciphertext, while the bytes the engines see are the plaintext: the
    // wrapper answers "cannot tell" for all of them (the seal's AEAD tag is the integrity check; a tampered
    // stream fails its decrypt, and a content id would name bytes the client does not hold).
    @Test
    fun `the hash answers cross the boundary as cannot tell`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val inner = FakeCloudProvider()
        inner.hashAlgorithmOverride = org.krost.unidrive.HashAlgorithm.Sha256Hex
        val xtra = provider(inner, keys(tmpDir))

        assertEquals(null, xtra.hashAlgorithm())
        assertEquals(false, xtra.reportsContentIds)
        kotlinx.coroutines.runBlocking {
            assertEquals(null, xtra.contentMatchesLocal("id-1", "/a.txt", tmpDir.resolve("a.txt")))
        }
    }

    // A share link would serve the stored object, which is the ciphertext — unreadable to whoever follows it.
    // The layer refuses instead of creating one; links that already exist stay listable and revocable.
    @Test
    fun `share refuses instead of handing out a link to ciphertext`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        val supporting = object : CloudProvider by FakeCloudProvider() {
            override suspend fun share(
                path: String,
                expiryHours: Int,
                password: String?,
            ): CapabilityResult<String> = CapabilityResult.Success("https://share")
        }
        val xtra = provider(supporting, keys(tmpDir))

        val answer = kotlinx.coroutines.runBlocking { xtra.share("/a.txt", 24) }
        assertTrue(answer is CapabilityResult.Unsupported, "$answer")
        assertTrue(answer.reason.contains("X-tra"), answer.reason)
    }

    // #968: the inner provider would answer the ciphertext's item for a time change; the layer neither lists the capability
    // nor hands the change on, so the time rides the next upload.
    @Test
    fun `a time change is unsupported and never reaches the stored object`() {
        val tmpDir = TestScratch.directory("xtra-provider-test")
        var reached = false
        val supporting = object : CloudProvider by FakeCloudProvider() {
            override fun capabilities(): Set<org.krost.unidrive.Capability> = setOf(org.krost.unidrive.Capability.SetModifiedTime)

            override suspend fun setModifiedTime(
                remoteId: String,
                remotePath: String,
                modified: java.time.Instant,
                ifMatch: String?,
            ): CapabilityResult<org.krost.unidrive.CloudItem> {
                reached = true
                error("not reached")
            }
        }
        val xtra = provider(supporting, keys(tmpDir))

        val answer = kotlinx.coroutines.runBlocking { xtra.setModifiedTime("id", "/a.txt", java.time.Instant.EPOCH, null) }
        assertTrue(answer is CapabilityResult.Unsupported, "$answer")
        assertTrue(org.krost.unidrive.Capability.SetModifiedTime !in xtra.capabilities())
        assertTrue(!reached)
    }

    // gkrost/universal-drive-core#1623: a precondition dropped here would let a rename carry another device's bytes.
    @Test
    fun `a move hands its precondition to the inner provider`() {
        val fake = FakeCloudProvider().apply { files["/a.txt"] = byteArrayOf(1) }
        val xtra = provider(fake, keys(TestScratch.directory("xtra-provider-test")))

        kotlinx.coroutines.runBlocking {
            xtra.move("/a.txt", "/b.txt", "etag-1")
            xtra.moveById("id", "/b.txt", "/c.txt", "etag-2")
        }

        assertEquals(listOf<String?>("etag-1", "etag-2"), fake.moveIfMatch)
    }

    // ── The age-v1 algorithm (xtra_algorithm = "age-v1", AgeV1Strategy) through the same decorator ──

    // An age-v1 profile owns no RSA material at all: no key file is generated here, none may be demanded —
    // the identity store is the only key material the algorithm has.
    private fun ageProvider(
        inner: CloudProvider,
        dir: Path,
    ): CloudProvider {
        val store = XtraAgeKeyStore(dir.resolve("xtra-age.key"))
        store.generate("testpass1234".toCharArray())
        val strategy = AgeV1Strategy(lazy { store }, { "testpass1234".toCharArray() })
        return provider(inner, strategy)
    }

    @Test
    fun `age-v1 upload encrypts and download decrypts round-trip`() {
        val tmpDir = TestScratch.directory("xtra-age-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = ageProvider(InMemoryProvider(storage), tmpDir)

        val localFile = tmpDir.resolve("age.txt")
        Files.writeString(localFile, "Hello from age-v1!")
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/age.txt") }

        // The stored bytes carry the XTRA header, and under it a standard age file — not the plaintext.
        val stored = storage["/age.txt"]!!
        assertEquals("XTRA", String(stored.copyOfRange(0, 4)))
        assertTrue(
            String(stored, Charsets.ISO_8859_1).substringAfter("XTRA").contains("age-encryption.org/v1"),
            "the body must be a standard age file",
        )

        val dest = tmpDir.resolve("age-dl.txt")
        kotlinx.coroutines.runBlocking { xtra.download("/age.txt", dest) }
        assertEquals("Hello from age-v1!", Files.readString(dest))
    }

    @Test
    fun `age-v1 tampered ciphertext refuses the download and keeps the previous file`() {
        val tmpDir = TestScratch.directory("xtra-age-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = ageProvider(InMemoryProvider(storage), tmpDir)
        val original = ByteArray(200_000) { (it * 29 + 5).toByte() }
        val localFile = tmpDir.resolve("src.bin")
        Files.write(localFile, original)
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/a.bin") }
        val stored = storage.getValue("/a.bin")
        stored[stored.size / 2] = (stored[stored.size / 2].toInt() xor 0x55).toByte()

        val dest = tmpDir.resolve("a.bin")
        Files.write(dest, "the previous content".toByteArray())
        val failure = assertFailsWith<RemoteContentRefusedDownloadException> {
            kotlinx.coroutines.runBlocking { xtra.download("/a.bin", dest) }
        }
        assertEquals("authentication failed", failure.reason)
        assertContentEquals("the previous content".toByteArray(), Files.readAllBytes(dest))
    }

    @Test
    fun `age-v1 listings answer the plaintext size`() {
        val tmpDir = TestScratch.directory("xtra-age-provider-test")
        val inner = FakeCloudProvider()
        val xtra = ageProvider(inner, tmpDir)

        val localFile = tmpDir.resolve("sized.txt")
        val original = "Hello, aged world!"
        Files.writeString(localFile, original)
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/sized.txt") }

        // The stored object's size is the ciphertext's (XTRA header + age file); the listing must answer the
        // plaintext size the engines' size contracts hold downloads against.
        val ciphertextSize = inner.files.getValue("/sized.txt").size.toLong()
        assertTrue(ciphertextSize > original.length, "the test means something only if the wrapper adds bytes: $ciphertextSize")
        inner.deltaItems = listOf(
            org.krost.unidrive.CloudItem("id-sized", "sized.txt", "/sized.txt", ciphertextSize, false, null, null, null, null),
        )
        val listed = kotlinx.coroutines.runBlocking { xtra.getMetadata("/sized.txt") }
        assertEquals(original.length.toLong(), listed.size)
    }

    // ── A file of the other algorithm (#710 review): refused off the header, before any key demand ──

    private fun ageStrategy(dir: Path): AgeV1Strategy {
        val store = XtraAgeKeyStore(dir.resolve("xtra-age.key"))
        store.generate("testpass1234".toCharArray())
        return AgeV1Strategy(lazy { store }, { "testpass1234".toCharArray() })
    }

    // The strategies a profile switched away from its files' algorithm wires: any key demand fails the test.
    private fun aesGcmDemandingNoKey() = AesGcmStrategy(lazy { error("the RSA key manager was demanded for a file of another algorithm") })

    private fun ageV1DemandingNoKey() =
        AgeV1Strategy(lazy { error("the age identity was demanded for a file of another algorithm") }, { error("a passphrase was demanded") })

    private fun seedThrough(
        strategy: XtraEncryptionStrategy,
        storage: MutableMap<String, ByteArray>,
        dir: Path,
        content: String,
    ): ByteArray {
        val localFile = dir.resolve("seed-${strategy.algorithmId}.txt")
        Files.writeString(localFile, content)
        kotlinx.coroutines.runBlocking { provider(InMemoryProvider(storage), strategy).upload(localFile, "/f.txt") }
        return storage.getValue("/f.txt")
    }

    private fun assertRefusedAsOtherAlgorithm(
        xtra: CloudProvider,
        dir: Path,
        stored: Byte,
        configured: Byte,
    ) {
        val destDir = Files.createDirectories(dir.resolve("dest"))
        val dest = destDir.resolve("f.txt")
        Files.writeString(dest, "the previous content")
        val downloads =
            listOf<suspend () -> Unit>(
                { xtra.download("/f.txt", dest) },
                { xtra.downloadById("id", "/f.txt", dest) },
                { xtra.downloadWithHash("/f.txt", dest) },
                { xtra.downloadByIdWithHash("id", "/f.txt", dest) },
            )
        for (download in downloads) {
            val failure = assertFailsWith<XtraAlgorithmMismatchException> { kotlinx.coroutines.runBlocking { download() } }
            assertEquals(stored, failure.storedAlgorithmId)
            assertEquals(configured, failure.configuredAlgorithmId)
            // Not a permanent failure: the mirror quarantines those until the item changes, and this one must come back.
            assertTrue(!org.krost.unidrive.PermanentDownloadFailureException::class.java.isInstance(failure))
            assertEquals("the previous content", Files.readString(dest))
            assertEquals(listOf("f.txt"), Files.list(destDir).use { l -> l.map { it.fileName.toString() }.toList() })
        }
    }

    @Test
    fun `an age-v1 file under aes-gcm is refused and no RSA key or passphrase is demanded`() {
        val tmpDir = TestScratch.directory("xtra-mismatch-test")
        val storage = mutableMapOf<String, ByteArray>()
        seedThrough(ageStrategy(tmpDir), storage, tmpDir, "aged")

        assertRefusedAsOtherAlgorithm(provider(InMemoryProvider(storage), aesGcmDemandingNoKey()), tmpDir, stored = 2, configured = 1)
    }

    @Test
    fun `an aes-gcm file under age-v1 is refused and no age identity is demanded`() {
        val tmpDir = TestScratch.directory("xtra-mismatch-test")
        val storage = mutableMapOf<String, ByteArray>()
        seedThrough(AesGcmStrategy(keys(tmpDir)), storage, tmpDir, "sealed")

        assertRefusedAsOtherAlgorithm(provider(InMemoryProvider(storage), ageV1DemandingNoKey()), tmpDir, stored = 1, configured = 2)
    }

    @Test
    fun `the same stored file downloads again once the profile names its algorithm again`() {
        val tmpDir = TestScratch.directory("xtra-mismatch-test")
        val storage = mutableMapOf<String, ByteArray>()
        val age = ageStrategy(tmpDir)
        val aes = AesGcmStrategy(keys(tmpDir))
        val ageFile = seedThrough(age, storage, tmpDir, "written under age-v1")
        val aesFile = seedThrough(aes, storage, tmpDir, "written under aes-gcm")
        val dest = tmpDir.resolve("dl.txt")

        // Switched to aes-gcm, the age file is refused; switched back, the same bytes download.
        storage["/f.txt"] = ageFile
        assertFailsWith<XtraAlgorithmMismatchException> {
            kotlinx.coroutines.runBlocking { provider(InMemoryProvider(storage), aes).download("/f.txt", dest) }
        }
        kotlinx.coroutines.runBlocking { provider(InMemoryProvider(storage), age).download("/f.txt", dest) }
        assertEquals("written under age-v1", Files.readString(dest))

        // And the other way round.
        storage["/f.txt"] = aesFile
        assertFailsWith<XtraAlgorithmMismatchException> {
            kotlinx.coroutines.runBlocking { provider(InMemoryProvider(storage), age).download("/f.txt", dest) }
        }
        kotlinx.coroutines.runBlocking { provider(InMemoryProvider(storage), aes).download("/f.txt", dest) }
        assertEquals("written under aes-gcm", Files.readString(dest))
    }

    // ── The refusal memory (#822): one download per refused object version, then fail fast while its metadata holds ──

    @Test
    fun `a second sync pass and a second mount read of a refused file download nothing`() {
        val tmpDir = TestScratch.directory("xtra-mismatch-memory-test")
        val storage = mutableMapOf<String, ByteArray>()
        seedThrough(ageStrategy(tmpDir), storage, tmpDir, "written under age-v1")
        val inner = InMemoryProvider(storage)
        val xtra = provider(inner, aesGcmDemandingNoKey())
        val dest = tmpDir.resolve("dl.txt")

        // One download for the object, whichever call shape asks first: the sync pass addresses by id with the
        // listing's mtime, the mount read by id alone, and both name the same object.
        assertFailsWith<XtraAlgorithmMismatchException> {
            kotlinx.coroutines.runBlocking { xtra.downloadByIdWithHash("id", "/f.txt", dest, 1_000L) }
        }
        assertFailsWith<XtraAlgorithmMismatchException> {
            kotlinx.coroutines.runBlocking { xtra.downloadById("id", "/f.txt", dest) }
        }
        assertEquals(1, inner.downloads)

        // Every later attempt of the same run fails fast with the same exception and transfers nothing.
        repeat(3) {
            assertFailsWith<XtraAlgorithmMismatchException> {
                kotlinx.coroutines.runBlocking { xtra.downloadByIdWithHash("id", "/f.txt", dest, 1_000L) }
            }
            assertFailsWith<XtraAlgorithmMismatchException> {
                kotlinx.coroutines.runBlocking { xtra.downloadById("id", "/f.txt", dest) }
            }
        }
        assertEquals(1, inner.downloads)
    }

    @Test
    fun `a replacement under the same id that keeps its mtime is downloaded again`() {
        val tmpDir = TestScratch.directory("xtra-mismatch-memory-test")
        val storage = mutableMapOf<String, ByteArray>()
        val aes = AesGcmStrategy(keys(tmpDir))
        seedThrough(ageStrategy(tmpDir), storage, tmpDir, "written under age-v1")
        val inner = InMemoryProvider(storage)
        val xtra = provider(inner, aes)
        val dest = tmpDir.resolve("dl.txt")

        assertFailsWith<XtraAlgorithmMismatchException> {
            kotlinx.coroutines.runBlocking { xtra.downloadByIdWithHash("id", "/f.txt", dest, 1_000L) }
        }

        // The object is replaced under the same id with its mtime kept (a restore, a copy that preserves times, a
        // client-set OneDrive fileSystemInfo): the call names the very same version, only the bytes changed.
        seedThrough(aes, storage, tmpDir, "replaced under aes-gcm")
        kotlinx.coroutines.runBlocking { xtra.downloadByIdWithHash("id", "/f.txt", dest, 1_000L) }
        assertEquals("replaced under aes-gcm", Files.readString(dest))
        assertEquals(2, inner.downloads)
    }

    @Test
    fun `an id-only mount read answers a same-id replacement in the same run`() {
        val tmpDir = TestScratch.directory("xtra-mismatch-memory-test")
        val storage = mutableMapOf<String, ByteArray>()
        val aes = AesGcmStrategy(keys(tmpDir))
        seedThrough(ageStrategy(tmpDir), storage, tmpDir, "written under age-v1")
        val inner = InMemoryProvider(storage)
        val xtra = provider(inner, aes)
        val dest = tmpDir.resolve("dl.txt")

        // The mount read names no version; the refusal is remembered and replayed while the object is unchanged.
        repeat(2) {
            assertFailsWith<XtraAlgorithmMismatchException> {
                kotlinx.coroutines.runBlocking { xtra.downloadById("id", "/f.txt", dest) }
            }
        }
        assertEquals(1, inner.downloads)

        // Another device re-saves the file under the profile's algorithm, keeping its id: the next read answers it.
        seedThrough(aes, storage, tmpDir, "re-saved under aes-gcm elsewhere")
        kotlinx.coroutines.runBlocking { xtra.downloadById("id", "/f.txt", dest) }
        assertEquals("re-saved under aes-gcm elsewhere", Files.readString(dest))
        assertEquals(2, inner.downloads)
    }

    @Test
    fun `the refusal memory is bounded and forgets the least recently asked object first`() {
        val memory = XtraAlgorithmMismatchMemory(configuredAlgorithmId = 1, capacity = 2)
        var downloads = 0
        fun refuse(id: String) =
            assertFailsWith<XtraAlgorithmMismatchException> {
                kotlinx.coroutines.runBlocking {
                    memory.rememberingRefusal(
                        id,
                        "/$id",
                        { CloudItem(id, id, "/$id", 1, false, null, null, "h-$id", null) },
                    ) {
                        downloads++
                        throw mismatchRefusal(2, 1, "/$id")
                    }
                }
            }

        refuse("a")
        refuse("b")
        refuse("a") // replayed, and now the most recently asked
        refuse("c") // evicts b, the least recently asked
        assertEquals(2, memory.size())
        assertEquals(3, downloads)
        refuse("a") // still remembered
        assertEquals(3, downloads)
        refuse("b") // evicted: downloaded again
        assertEquals(4, downloads)
    }

    @Test
    fun `a fresh provider run downloads the file its previous run refused`() {
        val tmpDir = TestScratch.directory("xtra-mismatch-memory-test")
        val storage = mutableMapOf<String, ByteArray>()
        val age = ageStrategy(tmpDir)
        seedThrough(age, storage, tmpDir, "written under age-v1")
        val inner = InMemoryProvider(storage)
        val xtra = provider(inner, aesGcmDemandingNoKey())
        val dest = tmpDir.resolve("dl.txt")

        assertFailsWith<XtraAlgorithmMismatchException> {
            kotlinx.coroutines.runBlocking { xtra.download("/f.txt", dest) }
        }
        assertFailsWith<XtraAlgorithmMismatchException> {
            kotlinx.coroutines.runBlocking { xtra.download("/f.txt", dest) }
        }
        assertEquals(1, inner.downloads)

        // The restart a switch-back requires: a fresh provider stack of the file's algorithm starts with no memory.
        kotlinx.coroutines.runBlocking { provider(inner, age).download("/f.txt", dest) }
        assertEquals("written under age-v1", Files.readString(dest))
    }

    @Test
    fun `an upload that replaces a refused file clears the remembered refusal`() {
        val tmpDir = TestScratch.directory("xtra-mismatch-memory-test")
        val storage = mutableMapOf<String, ByteArray>()
        seedThrough(ageStrategy(tmpDir), storage, tmpDir, "written under age-v1")
        val inner = InMemoryProvider(storage)
        val xtra = provider(inner, keys(tmpDir))
        val dest = tmpDir.resolve("dl.txt")

        assertFailsWith<XtraAlgorithmMismatchException> {
            kotlinx.coroutines.runBlocking { xtra.download("/f.txt", dest) }
        }
        assertFailsWith<XtraAlgorithmMismatchException> {
            kotlinx.coroutines.runBlocking { xtra.download("/f.txt", dest) }
        }
        assertEquals(1, inner.downloads)

        val replacement = tmpDir.resolve("replacement.txt")
        Files.writeString(replacement, "replaced through the provider")
        kotlinx.coroutines.runBlocking { xtra.upload(replacement, "/f.txt") }
        kotlinx.coroutines.runBlocking { xtra.download("/f.txt", dest) }
        assertEquals("replaced through the provider", Files.readString(dest))
    }

    // ── The header bound to the aes-gcm seal (#710 review): a changed header byte never yields plaintext ──

    // The stored aes-gcm layout: magic(4) ‖ version(1) ‖ algorithmId(1) ‖ wrappedKeyLen(2) ‖ wrappedKey(256) ‖
    // ivLen(2) ‖ iv(12) ‖ segments.
    private val ivStart = 4 + 1 + 1 + 2 + 256 + 2
    private val headerEnd = ivStart + 12

    private fun flippedDownload(
        index: Int,
        stored: ByteArray,
        xtra: CloudProvider,
        storage: MutableMap<String, ByteArray>,
        dest: Path,
    ): Throwable {
        storage["/f.txt"] = stored.copyOf().also { it[index] = (it[index].toInt() xor 0x01).toByte() }
        Files.writeString(dest, "the previous content")
        val failure = runCatching { kotlinx.coroutines.runBlocking { xtra.download("/f.txt", dest) } }.exceptionOrNull()
        assertEquals("the previous content", Files.readString(dest), "header byte $index: no plaintext may land")
        return checkNotNull(failure) { "header byte $index changed, yet the download succeeded" }
    }

    private fun storedAesGcmFile(
        tmpDir: Path,
        storage: MutableMap<String, ByteArray>,
    ): Pair<CloudProvider, ByteArray> {
        val xtra = provider(InMemoryProvider(storage), keys(tmpDir))
        val localFile = tmpDir.resolve("src.txt")
        Files.writeString(localFile, "header-bound content")
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/f.txt") }
        return xtra to storage.getValue("/f.txt")
    }

    @Test
    fun `a changed byte anywhere in an aes-gcm header fails the download and keeps the previous file`() {
        val tmpDir = TestScratch.directory("xtra-header-binding-test")
        val storage = mutableMapOf<String, ByteArray>()
        val (xtra, stored) = storedAesGcmFile(tmpDir, storage)

        for (index in 0 until headerEnd) flippedDownload(index, stored, xtra, storage, tmpDir.resolve("dl.txt"))
    }

    // Owner decision on #821: every header byte that can be told apart from a legitimately different file is a
    // permanent content refusal — the wrapped-key slot and the length prefixes included. The two exceptions are
    // the magic (a file without it is not this layer's) and the algorithm id (a changed one IS a file of another
    // algorithm as far as anyone can tell, and must come back after the switch back). If this test is loosened,
    // a damaged header silently becomes a retry-forever failure.
    @Test
    fun `a changed aes-gcm header byte is a content refusal, except the magic and the algorithm id`() {
        val tmpDir = TestScratch.directory("xtra-header-binding-test")
        val storage = mutableMapOf<String, ByteArray>()
        val (xtra, stored) = storedAesGcmFile(tmpDir, storage)
        val algorithmByte = 5

        for (index in 4 until headerEnd) {
            if (index == algorithmByte) continue
            val failure = flippedDownload(index, stored, xtra, storage, tmpDir.resolve("dl.txt"))
            assertIs<org.krost.unidrive.RemoteContentRefusedDownloadException>(failure, "header byte $index: $failure")
        }
        assertIs<XtraAlgorithmMismatchException>(flippedDownload(algorithmByte, stored, xtra, storage, tmpDir.resolve("dl.txt")))
    }

    @Test
    fun `a wrong passphrase stays a key error, never a content refusal`() {
        val tmpDir = TestScratch.directory("xtra-header-binding-test")
        val storage = mutableMapOf<String, ByteArray>()
        storedAesGcmFile(tmpDir, storage)
        val wrong = provider(
            InMemoryProvider(storage),
            AesGcmStrategy(lazy { XtraKeyManager(tmpDir.resolve("xtra.key")).also { it.load("not-the-passphrase".toCharArray()) } }),
        )
        val dest = tmpDir.resolve("dl.txt")
        Files.writeString(dest, "the previous content")

        val failure = runCatching { kotlinx.coroutines.runBlocking { wrong.download("/f.txt", dest) } }.exceptionOrNull()
        checkNotNull(failure) { "a wrong passphrase decrypted the file" }
        assertTrue(failure !is org.krost.unidrive.RemoteContentRefusedDownloadException, "wrong passphrase quarantines content: $failure")
        assertEquals("the previous content", Files.readString(dest))
    }

    // #1037: the same rule for the algorithms whose key file loads lazily. A key file the passphrase does not open
    // fails its own GCM tag, the same AEADBadTagException a failed content seal raises, so the load must not run
    // where the provider reads that exception as damaged content.
    private fun assertWrongPassphraseIsAKeyError(
        storage: MutableMap<String, ByteArray>,
        wrong: XtraEncryptionStrategy,
        dest: Path,
    ) {
        Files.writeString(dest, "the previous content")
        val failure = runCatching {
            kotlinx.coroutines.runBlocking { provider(InMemoryProvider(storage), wrong).download("/f.txt", dest) }
        }.exceptionOrNull()
        checkNotNull(failure) { "a wrong passphrase decrypted the file" }
        // The key file's own tag failure, unmapped: any other type would mean the load ran somewhere else.
        assertIs<javax.crypto.AEADBadTagException>(failure, "wrong passphrase is not the key file's tag failure: $failure")
        assertEquals("the previous content", Files.readString(dest))
    }

    @Test
    fun `an age-v1 wrong passphrase stays a key error, never a content refusal`() {
        val tmpDir = TestScratch.directory("xtra-age-passphrase-test")
        val storage = mutableMapOf<String, ByteArray>()
        seedThrough(ageStrategy(tmpDir), storage, tmpDir, "aged")
        val store = XtraAgeKeyStore(tmpDir.resolve("xtra-age.key"))

        assertWrongPassphraseIsAKeyError(storage, AgeV1Strategy(lazy { store }, { "not-the-passphrase".toCharArray() }), tmpDir.resolve("dl.txt"))
    }

    // The slot without its "TKID" magic names no keyset, so the unwrap has nothing to check; the keyset still loads
    // there, not in the decrypt. With the right passphrase such a slot is a damaged header and stays a refusal.
    @Test
    fun `a tink wrong passphrase stays a key error, never a content refusal, with or without the key id`() {
        val tmpDir = TestScratch.directory("xtra-tink-passphrase-test")
        val storage = mutableMapOf<String, ByteArray>()
        val stored = seedThrough(tinkStrategy(tmpDir), storage, tmpDir, "tinked")
        val store = XtraTinkKeyStore(tmpDir.resolve("xtra-tink.key"))
        val wrong = { TinkStreamingStrategy(lazy { store }, { "not-the-passphrase".toCharArray() }) }
        val dest = tmpDir.resolve("dl.txt")

        assertWrongPassphraseIsAKeyError(storage, wrong(), dest)
        storage["/f.txt"] = stored.copyOf().also { it.fill(0, 8, 12) }
        assertWrongPassphraseIsAKeyError(storage, wrong(), dest)
        assertIs<org.krost.unidrive.RemoteContentRefusedDownloadException>(
            runCatching { kotlinx.coroutines.runBlocking { provider(InMemoryProvider(storage), tinkStrategy(tmpDir)).download("/f.txt", dest) } }
                .exceptionOrNull(),
        )
    }

    @Test
    fun `a changed IV byte of an aes-gcm file is a content refusal, the bytes the nonce overwrites included`() {
        val tmpDir = TestScratch.directory("xtra-header-binding-test")
        val storage = mutableMapOf<String, ByteArray>()
        val (xtra, stored) = storedAesGcmFile(tmpDir, storage)

        // Bytes 4..11 of the IV are replaced by the segment counter and the last-segment flag in every nonce, so
        // only the header binding notices a change there.
        for (index in ivStart until headerEnd) {
            val failure = flippedDownload(index, stored, xtra, storage, tmpDir.resolve("dl.txt"))
            val refused = assertIs<org.krost.unidrive.RemoteContentRefusedDownloadException>(failure, "IV byte ${index - ivStart}")
            assertEquals("authentication failed", refused.reason)
        }
    }

    // ── The Tink algorithm (TinkStreamingStrategy) through the same decorator ──

    // A Tink profile owns exactly one key material: the keyset store. The recovery test below restores it alone
    // into a fresh state directory — the backup requirement this prototype documents.
    private fun tinkStrategy(
        dir: Path,
        keyFile: String = "xtra-tink.key",
    ): TinkStreamingStrategy {
        val store = XtraTinkKeyStore(dir.resolve(keyFile))
        if (!store.exists()) store.generate("testpass1234".toCharArray())
        return TinkStreamingStrategy(lazy { store }, { "testpass1234".toCharArray() })
    }

    private fun tinkProvider(
        inner: CloudProvider,
        dir: Path,
    ): CloudProvider = provider(inner, tinkStrategy(dir))

    @Test
    fun `tink upload encrypts and download decrypts round-trip`() {
        val tmpDir = TestScratch.directory("xtra-tink-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = tinkProvider(InMemoryProvider(storage), tmpDir)

        val localFile = tmpDir.resolve("tink.txt")
        Files.writeString(localFile, "Hello from Tink!")
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/tink.txt") }

        // The stored bytes carry the XTRA header with the prototype's algorithm byte, not the plaintext.
        val stored = storage["/tink.txt"]!!
        assertEquals("XTRA", String(stored.copyOfRange(0, 4)))
        assertEquals(3.toByte(), stored[5], "the header names the strategy that decrypts the file")
        assertTrue(!String(stored, Charsets.ISO_8859_1).contains("Hello from Tink!"))

        val dest = tmpDir.resolve("tink-dl.txt")
        kotlinx.coroutines.runBlocking { xtra.download("/tink.txt", dest) }
        assertEquals("Hello from Tink!", Files.readString(dest))
    }

    @Test
    fun `tink tampered ciphertext refuses the download and keeps the previous file`() {
        val tmpDir = TestScratch.directory("xtra-tink-provider-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = tinkProvider(InMemoryProvider(storage), tmpDir)
        val original = ByteArray(200_000) { (it * 23 + 9).toByte() }
        val localFile = tmpDir.resolve("src.bin")
        Files.write(localFile, original)
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/t.bin") }
        val stored = storage.getValue("/t.bin")
        stored[stored.size / 2] = (stored[stored.size / 2].toInt() xor 0x55).toByte()

        val dest = tmpDir.resolve("t.bin")
        Files.write(dest, "the previous content".toByteArray())
        val failure = assertFailsWith<RemoteContentRefusedDownloadException> {
            kotlinx.coroutines.runBlocking { xtra.download("/t.bin", dest) }
        }
        assertEquals("authentication failed", failure.reason)
        assertContentEquals("the previous content".toByteArray(), Files.readAllBytes(dest))
    }

    // The whole XTRA header (magic through IV, the "TKID" key-id slot included) is the Tink stream's associated
    // data: a changed byte anywhere in it fails the download and leaves the previous file.
    @Test
    fun `a changed byte anywhere in a tink header fails the download and keeps the previous file`() {
        val dir = TestScratch.directory("xtra-tink-header-test")
        val storage = mutableMapOf<String, ByteArray>()
        val xtra = tinkProvider(InMemoryProvider(storage), dir)
        val source = dir.resolve("source.txt")
        Files.writeString(source, "sealed with this header")
        kotlinx.coroutines.runBlocking { xtra.upload(source, "/f.txt") }
        val stored = storage.getValue("/f.txt")
        val tinkHeaderEnd = 4 + 1 + 1 + 2 + 256 + 2

        // One provider for every flip, as in a run: each flip is another version of the object under the path, which
        // the refusal memory's version token tells apart, so no flip is answered from another flip's refusal.
        for (index in 0 until tinkHeaderEnd) flippedDownload(index, stored, xtra, storage, dir.resolve("dl.txt"))
        // Past the key id, the slot's filler bytes reach no key check: only the header binding refuses them.
        for (index in 4 + 1 + 1 + 2 + 8 until 4 + 1 + 1 + 2 + 256) {
            val refused = assertIs<org.krost.unidrive.RemoteContentRefusedDownloadException>(
                flippedDownload(index, stored, xtra, storage, dir.resolve("dl.txt")),
                "slot byte $index",
            )
            assertEquals("authentication failed", refused.reason)
        }
    }

    // ── A file of another algorithm against the Tink strategy (#710 review): refused before any key demand ──

    private fun tinkDemandingNoKey() =
        TinkStreamingStrategy(lazy { error("the Tink keyset was demanded for a file of another algorithm") }, { error("a passphrase was demanded") })

    @Test
    fun `a tink file under aes-gcm or age-v1 is refused and no RSA key, age identity or passphrase is demanded`() {
        val tmpDir = TestScratch.directory("xtra-tink-mismatch-test")
        val storage = mutableMapOf<String, ByteArray>()
        seedThrough(tinkStrategy(tmpDir), storage, tmpDir, "tinked")

        assertRefusedAsOtherAlgorithm(provider(InMemoryProvider(storage), aesGcmDemandingNoKey()), tmpDir, stored = 3, configured = 1)
        assertRefusedAsOtherAlgorithm(provider(InMemoryProvider(storage), ageV1DemandingNoKey()), tmpDir, stored = 3, configured = 2)
    }

    @Test
    fun `an aes-gcm or age-v1 file under tink is refused and no keyset or passphrase is demanded`() {
        val tmpDir = TestScratch.directory("xtra-tink-mismatch-test")
        val storage = mutableMapOf<String, ByteArray>()
        // One reader for both objects: the second seeding replaces the object under the path, and the refusal memory
        // must answer the new object's own algorithm, not replay the first object's refusal.
        val reader = provider(InMemoryProvider(storage), tinkDemandingNoKey())

        seedThrough(AesGcmStrategy(keys(tmpDir)), storage, tmpDir, "sealed")
        assertRefusedAsOtherAlgorithm(reader, tmpDir, stored = 1, configured = 3)
        seedThrough(ageStrategy(tmpDir), storage, tmpDir, "aged")
        assertRefusedAsOtherAlgorithm(reader, tmpDir, stored = 2, configured = 3)
    }

    @Test
    fun `tink listings answer the plaintext size`() {
        val tmpDir = TestScratch.directory("xtra-tink-provider-test")
        val inner = FakeCloudProvider()
        val xtra = tinkProvider(inner, tmpDir)

        val localFile = tmpDir.resolve("sized.txt")
        val original = "Hello, tinked world!"
        Files.writeString(localFile, original)
        kotlinx.coroutines.runBlocking { xtra.upload(localFile, "/sized.txt") }

        val ciphertextSize = inner.files.getValue("/sized.txt").size.toLong()
        assertTrue(ciphertextSize > original.length, "the test means something only if the wrapper adds bytes: $ciphertextSize")
        inner.deltaItems = listOf(
            org.krost.unidrive.CloudItem("id-sized", "sized.txt", "/sized.txt", ciphertextSize, false, null, null, null, null),
        )
        val listed = kotlinx.coroutines.runBlocking { xtra.getMetadata("/sized.txt") }
        assertEquals(original.length.toLong(), listed.size)
    }

    // Recovery: the keyset store is this algorithm's only key material. A fresh instance set (nothing shared
    // with the writer's) restores it from a backup copy into a new state directory and decrypts the stored
    // file — this is the backup requirement the prototype documents (the standard tool of age-v1 has no
    // equivalent here: Tink code is required to read a Tink stream).
    @Test
    fun `a fresh installation restores the keyset alone and decrypts the stored file`() {
        val writeDir = TestScratch.directory("xtra-tink-recovery-write")
        val backupDir = TestScratch.directory("xtra-tink-recovery-backup")
        val storage = mutableMapOf<String, ByteArray>()
        val writer = tinkProvider(InMemoryProvider(storage), writeDir)
        val original = ByteArray(300_000) { (it * 13 + 1).toByte() }
        val localFile = writeDir.resolve("r.bin")
        Files.write(localFile, original)
        kotlinx.coroutines.runBlocking { writer.upload(localFile, "/r.bin") }

        Files.copy(writeDir.resolve("xtra-tink.key"), backupDir.resolve("xtra-tink.key"))

        val restoreDir = TestScratch.directory("xtra-tink-recovery-restore")
        Files.copy(backupDir.resolve("xtra-tink.key"), restoreDir.resolve("xtra-tink.key"))
        val reader = provider(InMemoryProvider(storage), tinkStrategy(restoreDir))

        val dest = restoreDir.resolve("r.bin")
        kotlinx.coroutines.runBlocking { reader.download("/r.bin", dest) }
        assertContentEquals(original, Files.readAllBytes(dest))
    }

    // Tink reports a foreign keyset with the same message as a damaged header. A wrong or replaced keyset must
    // not quarantine every file as tampered: it is this installation's key problem, and the file stays readable
    // once the keyset that sealed it is back.
    @Test
    fun `tink file sealed by another keyset is a key mismatch, not a content refusal`() {
        val storage = mutableMapOf<String, ByteArray>()
        val writerDir = TestScratch.directory("xtra-tink-mismatch-write")
        val writer = tinkProvider(InMemoryProvider(storage), writerDir)
        val localFile = writerDir.resolve("m.txt")
        Files.writeString(localFile, "sealed by the first keyset")
        kotlinx.coroutines.runBlocking { writer.upload(localFile, "/m.txt") }

        val otherDir = TestScratch.directory("xtra-tink-mismatch-other")
        val reader = tinkProvider(InMemoryProvider(storage), otherDir)
        val dest = otherDir.resolve("m.txt")
        Files.writeString(dest, "the previous content")
        val failure = assertFailsWith<XtraKeysetMismatchException> {
            kotlinx.coroutines.runBlocking { reader.download("/m.txt", dest) }
        }
        assertTrue(failure.message!!.contains(otherDir.resolve("xtra-tink.key").toString()), failure.message)
        assertEquals("the previous content", Files.readString(dest))
    }
}

// gkrost/unidrive-cli#1322: the strategy double of the zeroing tests. It delegates everything and records the
// reference of every file key a decrypt was handed, so the test can answer whether the provider zeroed the key
// after the decrypt answered.
private class RecordingStrategy(private val inner: XtraEncryptionStrategy) : XtraEncryptionStrategy by inner {
    val handedToDecrypt = mutableListOf<ByteArray>()

    override fun decrypt(
        input: InputStream,
        output: OutputStream,
        fileKey: ByteArray,
        iv: ByteArray,
        header: ByteArray,
    ) {
        handedToDecrypt += fileKey
        inner.decrypt(input, output, fileKey, iv, header)
    }
}

/** The inner provider of the tests: a byte-array store behind the current [CloudProvider] SPI. */
private class InMemoryProvider(private val storage: MutableMap<String, ByteArray>) : CloudProvider {
    override val id = "test"
    override val displayName = "Test"
    override var isAuthenticated = true
    var lastUploadIfMatch: String? = null
    var downloads = 0
        private set

    override fun capabilities() = emptySet<Capability>()
    override suspend fun authenticate() {}
    override suspend fun listChildren(path: String) = emptyList<CloudItem>()
    // Like a real listing, the metadata names the stored version: its size and a hash of its bytes.
    override suspend fun getMetadata(path: String): CloudItem {
        val data = storage[path] ?: throw ProviderException("Not found: $path")
        return CloudItem("id-$path", path, path, data.size.toLong(), false, null, null, data.contentHashCode().toString(), null)
    }

    override suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long {
        downloads++
        val data = storage[remotePath] ?: throw ProviderException("Not found: $remotePath")
        Files.write(destination, data)
        return data.size.toLong()
    }

    override suspend fun downloadById(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): Long = download(remotePath, destination)

    override suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem = upload(org.krost.unidrive.PathUploadSource(localPath), remotePath, existingRemoteId, ifMatchETag, onProgress)

    // GHSA-2gr6 item 2: X-tra hands the inner provider a source that no file holds.
    override suspend fun upload(
        source: org.krost.unidrive.UploadSource,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem {
        lastUploadIfMatch = ifMatchETag
        storage[remotePath] = source.open(0).use { it.readAllBytes() }
        return CloudItem(existingRemoteId ?: "new-id", remotePath.substringAfterLast('/'), remotePath, source.length, false, null, null, null, null)
    }

    override suspend fun delete(remotePath: String, ifMatchETag: String?) {
        storage.remove(remotePath)
    }

    override suspend fun createFolder(path: String) = item(path, 0).let { CloudItem("d-$path", path, path, 0, true, null, null, null, null) }
    override suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem = item(toPath, 0)

    override suspend fun delta(
        cursor: String?,
        onPageProgress: ((Int) -> Unit)?,
        scanContext: org.krost.unidrive.ScanContext?,
    ): DeltaPage = DeltaPage(emptyList(), "", false)

    override suspend fun quota() = QuotaInfo(0, 0, 0)

    private fun item(
        path: String,
        size: Long,
    ) = CloudItem("id-$path", path, path, size, false, null, null, null, null)
}

/** [inner], noting for each hash download whether its caller wants the receipt's SHA-256. */
private class DigestAskedInner(private val inner: CloudProvider) : CloudProvider by inner {
    val asked = mutableListOf<Boolean>()

    override suspend fun downloadWithHash(remotePath: String, destination: Path, targetMtimeMillis: Long?): org.krost.unidrive.DownloadReceipt {
        asked += org.krost.unidrive.plaintextDigestWanted()
        return inner.downloadWithHash(remotePath, destination, targetMtimeMillis)
    }

    override suspend fun downloadByIdWithHash(remoteId: String, remotePath: String, destination: Path, targetMtimeMillis: Long?): org.krost.unidrive.DownloadReceipt {
        asked += org.krost.unidrive.plaintextDigestWanted()
        return inner.downloadByIdWithHash(remoteId, remotePath, destination, targetMtimeMillis)
    }
}
