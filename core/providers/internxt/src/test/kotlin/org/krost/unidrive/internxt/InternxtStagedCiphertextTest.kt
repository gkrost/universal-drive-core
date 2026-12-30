package org.krost.unidrive.internxt

import io.ktor.http.HttpStatusCode
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1719: the staged ciphertext is not forced to disk, the record that vouches for it is. After a power loss
 * the file can have the recorded size and other bytes (zeroed blocks): a resume must not send it, and must not encrypt again under the
 * pinned key stream.
 */
class InternxtStagedCiphertextTest {
    private val tmp: Path = TestScratch.directory("ud-staged-enc-")
    private val store = UploadTombstoneStore(tmp.resolve("upload-tombstones"))
    private val crypto = InternxtCrypto()
    private val content = ByteArray(2_500_000) { ((it * 31 + it / 7) % 251).toByte() }
    private val local: Path = tmp.resolve("doc.bin").also { Files.write(it, content) }
    private val key = UploadTombstoneStore.pathHash(local.toAbsolutePath().toString())
    private val drive = UploadDrive()

    private val inParts: (InternxtConfig) -> InternxtConfig = { it.copy(uploadCutoffMb = 0, uploadChunkMb = 1, uploadConcurrency = 1) }

    @AfterTest
    fun cleanUp() {
        tmp.toFile().deleteRecursively()
    }

    private suspend fun upload(tune: (InternxtConfig) -> InternxtConfig) {
        val provider = rootedInternxtProvider(tmp, drive.engine, smallUploadMaxBytes = 0, tune = tune)
        try {
            provider.upload(local, "/doc.bin", existingRemoteId = null, onProgress = null)
        } finally {
            provider.close()
        }
    }

    /** One upload that fails on [drive]'s faults, then the faults and the request log are cleared. Returns the record it left. */
    private suspend fun failedUpload(tune: (InternxtConfig) -> InternxtConfig): UploadTombstone {
        assertFails { upload(tune) }
        drive.shardPutFault = null
        drive.finishFault = null
        drive.createFault = null
        drive.shardPutBodies.clear()
        drive.finishBodies.clear()
        return store.read(key) ?: error("the failed upload left no record")
    }

    /** The power loss: the staged file keeps its size and loses its blocks. */
    private fun zeroStagedFile(record: UploadTombstone) {
        val staged = store.ciphertextPath(key)
        assertEquals(record.encryptedSize, Files.size(staged), "setup: the staged file has the recorded size")
        Files.write(staged, ByteArray(content.size))
    }

    private fun finishedIndex() = drive.finishBodies.last()["index"]!!.jsonPrimitive.content

    // AES-CTR: the encrypting cipher decrypts too.
    private fun decrypt(ciphertext: ByteArray, indexHex: String): ByteArray {
        val mnemonic = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about"
        val index = InternxtCrypto.hexToBytes(indexHex)
        val bucketKey = crypto.deriveBucketKey(crypto.mnemonicToSeed(mnemonic), "6928426c1a2316b856c9ab81")
        return crypto.createContentEncryptCipher(crypto.deriveFileKey(bucketKey, index), index.copyOfRange(0, 16)).doFinal(ciphertext)
    }

    private fun assertStartedOver(damaged: UploadTombstone) {
        assertTrue(drive.shardPutBodies.none { sent -> sent.all { it == 0.toByte() } }, "the damaged file is never sent")
        assertNotEquals(damaged.indexBytesHex, finishedIndex(), "a fresh key stream, not the pinned one a second time")
        val sent = drive.shardPutBodies.reduce { a, b -> a + b }
        assertContentEquals(content, decrypt(sent, finishedIndex()), "the cloud holds the file")
    }

    @Test
    fun `a resume before the PUT does not send a staged file of the right size and the wrong content`() =
        runTest {
            drive.shardPutFault = { HttpStatusCode.InternalServerError }
            val record = failedUpload { it }
            assertEquals(UploadTombstone.Stage.PUT_PENDING, record.stage)
            zeroStagedFile(record)

            upload { it }

            assertStartedOver(record)
        }

    @Test
    fun `a resume after the PUT whose bridge session is lost does not send the damaged staged file`() =
        runTest {
            drive.finishFault = { HttpStatusCode.InternalServerError }
            val record = failedUpload { it }
            assertEquals(UploadTombstone.Stage.PUT_DONE, record.stage)
            zeroStagedFile(record)
            // The bridge forgot the session: the first finish is refused, and the shard is PUT again in a new one.
            drive.finishFaultMessage = "MissingUploadsError: shard upload missing for finish"
            drive.finishFault = { HttpStatusCode.Conflict.takeIf { drive.finishBodies.size == 1 } }

            upload { it }

            assertEquals(2, drive.finishBodies.size, "setup: the session was lost once")
            assertTrue(drive.shardPutBodies.none { sent -> sent.all { it == 0.toByte() } }, "the damaged file is never sent")
            assertNotEquals(record.indexBytesHex, finishedIndex(), "a fresh key stream, not the pinned one a second time")
            assertContentEquals(content, decrypt(drive.shardPutBodies.last(), finishedIndex()), "the cloud holds the file")
        }

    @Test
    fun `a resume after the PUT finishes without the staged file while the bridge still knows the session`() =
        runTest {
            drive.finishFault = { HttpStatusCode.InternalServerError }
            val record = failedUpload { it }
            assertEquals(UploadTombstone.Stage.PUT_DONE, record.stage)
            zeroStagedFile(record)

            upload { it }

            assertEquals(0, drive.shardPutBodies.size, "nothing is sent again: the object is in the bucket")
            assertEquals(1, drive.finishBodies.size, "the finish is asked once")
            assertEquals(1, drive.files.size, "and the file lands")
            assertEquals(record.indexBytesHex, finishedIndex(), "under the index the object was PUT with")
        }

    @Test
    fun `a resume after the PUT whose session is lost PUTs an intact staged file again, as it is`() =
        runTest {
            drive.finishFault = { HttpStatusCode.InternalServerError }
            val record = failedUpload { it }
            val staged = Files.readAllBytes(store.ciphertextPath(key))
            // The bridge forgot the session: the first finish is refused, and the shard is PUT again in a new one.
            drive.finishFaultMessage = "MissingUploadsError: shard upload missing for finish"
            drive.finishFault = { HttpStatusCode.Conflict.takeIf { drive.finishBodies.size == 1 } }

            upload { it }

            assertEquals(1, drive.shardPutBodies.size, "the shard is PUT again")
            assertContentEquals(staged, drive.shardPutBodies.single(), "as it is, not encrypted again")
            assertEquals(record.indexBytesHex, finishedIndex(), "under the index it was encrypted with")
        }

    @Test
    fun `a resume in parts does not add parts of a damaged staged file to those that landed`() =
        runTest {
            drive.shardPutFault = { call -> HttpStatusCode.InternalServerError.takeIf { call > 1 } }
            val record = failedUpload(inParts)
            assertEquals(1, record.multipart?.parts?.size, "setup: one part landed")
            zeroStagedFile(record)

            upload(inParts)

            assertEquals(3, drive.shardPutBodies.size, "every part is sent again")
            assertStartedOver(record)
        }

    @Test
    fun `a resume at FINISH_DONE without the bridge file id does not send a staged file of the right size and the wrong content`() =
        runTest {
            drive.finishFault = { HttpStatusCode.InternalServerError }
            val record = failedUpload { it }
            assertEquals(UploadTombstone.Stage.PUT_DONE, record.stage)
            // archive#1203: an older build wrote FINISH_DONE without the file id, in the crash window between the
            // finish's answer and its write. Such a record stays hashed: its lost session leads to a re-PUT.
            store.write(key, record.copy(stage = UploadTombstone.Stage.FINISH_DONE))
            zeroStagedFile(record)
            // The bridge forgot the record's session: the first finish is refused, and the shard is PUT again in a new one.
            drive.finishFaultMessage = "MissingUploadsError: shard upload missing for finish"
            drive.finishFault = { HttpStatusCode.Conflict.takeIf { drive.finishBodies.size == 1 } }

            upload { it }

            assertTrue(drive.shardPutBodies.none { sent -> sent.all { it == 0.toByte() } }, "the damaged file is never sent")
            assertNotEquals(record.indexBytesHex, finishedIndex(), "a fresh key stream, not the pinned one a second time")
            assertContentEquals(content, decrypt(drive.shardPutBodies.last(), finishedIndex()), "the cloud holds the file")
        }

    @Test
    fun `a resume with an intact staged file sends it as it is`() =
        runTest {
            drive.shardPutFault = { HttpStatusCode.InternalServerError }
            val record = failedUpload { it }
            val staged = Files.readAllBytes(store.ciphertextPath(key))

            upload { it }

            assertContentEquals(staged, drive.shardPutBodies.single())
            assertEquals(record.indexBytesHex, finishedIndex())
        }

    @Test
    fun `a resume after the finish sends nothing again, whatever the staged file holds`() =
        runTest {
            for (tune in listOf<(InternxtConfig) -> InternxtConfig>({ it }, inParts)) {
                drive.files.clear()
                drive.createFault = { _, _ -> HttpStatusCode.BadRequest }
                val record = failedUpload(tune)
                assertEquals(UploadTombstone.Stage.FINISH_DONE, record.stage)
                zeroStagedFile(record)

                upload(tune)

                assertEquals(0, drive.shardPutBodies.size, "the object is in the cloud already")
                assertEquals(0, drive.finishBodies.size)
                assertEquals(1, drive.files.size)
            }
        }
}
