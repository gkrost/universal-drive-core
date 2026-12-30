package org.krost.unidrive.xtra

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.Assume.assumeTrue
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.sync.FakeCloudProvider
import org.krost.unidrive.testing.TestScratch
import java.io.InputStream
import java.io.OutputStream
import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermissions
import java.security.MessageDigest
import java.util.HexFormat
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1713: `unidrive sync` runs its transfers on one thread. A decrypt on the caller's thread stops every other
 * transfer for as long as it runs, and the receipt's digest read the whole plaintext a second time.
 */
class XtraDecryptOffLoopTest {
    private val dir: Path = TestScratch.directory("xtra-off-loop")
    private val original = ByteArray(300_001) { (it * 17 + it / 251).toByte() }

    @AfterTest
    fun cleanUp() {
        dir.toFile().deleteRecursively()
    }

    private class OnDecrypt(private val inner: XtraEncryptionStrategy, private val before: () -> Unit) : XtraEncryptionStrategy by inner {
        override fun decrypt(input: InputStream, output: OutputStream, fileKey: ByteArray, iv: ByteArray, header: ByteArray) {
            before()
            inner.decrypt(input, output, fileKey, iv, header)
        }
    }

    private fun stored(before: () -> Unit): CloudProvider {
        val keys = XtraKeyManager(dir.resolve("xtra.key")).also { it.generate("testpass1234".toCharArray()) }
        val strategy = OnDecrypt(AesGcmStrategy(lazy { keys }), before)
        val xtra = XtraEncryptedProvider(FakeCloudProvider(), strategy)
        val source = dir.resolve("src.bin").also { Files.write(it, original) }
        runBlocking { xtra.upload(source, "/f.bin") }
        return xtra
    }

    private fun otherTransferRunsDuring(download: suspend CloudProvider.(Path) -> Unit) {
        val decrypting = CompletableDeferred<Unit>()
        val otherRan = CountDownLatch(1)
        var ranInTime = false
        val xtra =
            stored {
                decrypting.complete(Unit)
                ranInTime = otherRan.await(5, TimeUnit.SECONDS)
            }
        val dest = dir.resolve("out.bin")

        runBlocking {
            launch { xtra.download(dest) }
            launch {
                decrypting.await()
                otherRan.countDown()
            }
        }

        assertTrue(ranInTime, "the other transfer on this thread went on while the first one decrypted")
        assertContentEquals(original, Files.readAllBytes(dest))
    }

    @Test
    fun `another transfer on the same thread goes on while download decrypts`() = otherTransferRunsDuring { download("/f.bin", it) }

    @Test
    fun `another transfer on the same thread goes on while downloadById decrypts`() = otherTransferRunsDuring { downloadById("/f.bin", "/f.bin", it) }

    @Test
    fun `another transfer on the same thread goes on while downloadWithHash decrypts`() = otherTransferRunsDuring { downloadWithHash("/f.bin", it) }

    @Test
    fun `another transfer on the same thread goes on while downloadByIdWithHash decrypts`() =
        otherTransferRunsDuring { downloadByIdWithHash("/f.bin", "/f.bin", it) }

    @Test
    fun `the receipt's digest is the plaintext's and is taken without opening the finished file`() {
        assumeTrue("needs POSIX modes", FileSystems.getDefault().supportedFileAttributeViews().contains("posix"))
        val xtra = stored {}
        // The download keeps the modes of the file it replaces: a write-only one refuses whoever opens the result to read it.
        val dest = dir.resolve("out.bin").also { Files.write(it, byteArrayOf(1)) }
        Files.setPosixFilePermissions(dest, PosixFilePermissions.fromString("-w-------"))
        assumeTrue("root reads any file", !Files.isReadable(dest))

        val receipt = runBlocking { xtra.downloadWithHash("/f.bin", dest) }

        assertEquals(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(original)), receipt.plaintextSha256)
        assertEquals(original.size.toLong(), receipt.bytesWritten)
        Files.setPosixFilePermissions(dest, PosixFilePermissions.fromString("rw-------"))
        assertContentEquals(original, Files.readAllBytes(dest))
    }
}
