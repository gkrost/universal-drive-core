package org.krost.unidrive.internxt

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import org.krost.unidrive.ContentProof
import org.krost.unidrive.internxt.model.BridgeFileInfo
import org.krost.unidrive.internxt.model.InternxtFile
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest

/**
 * Proves without a download that a local file holds the bytes of an Internxt file. The content is AES-256-CTR under a
 * key from the bucket key and the file's 32-byte `index` (first 16 bytes the IV), and the network records a hash of the
 * CIPHERTEXT (see [ShardHashExpectation]). CTR is deterministic and keeps the length, so encrypting the local file and
 * hashing it gives the recorded hash exactly when the plaintext is the stored one.
 *
 * True: the hash matches. False: the declared size or a checkable hash differs. Null: no proof (several parts, unknown
 * hash shape, malformed index, other encryption version, another object), never "different"; the caller downloads.
 * No hash, key or index reaches a log or message.
 */
internal class InternxtLocalContentProof(
    private val getFileMeta: suspend (String) -> InternxtFile,
    private val getBridgeFileInfo: suspend (String, String) -> BridgeFileInfo,
    private val fileKeyFor: suspend (bucket: String, index: ByteArray) -> ByteArray,
    private val crypto: InternxtCrypto,
) {
    suspend fun prove(
        fileUuid: String,
        local: Path,
    ): ContentProof? {
        val meta = getFileMeta(fileUuid)
        val declared = meta.size?.toLongOrNull()?.takeIf { it >= 0L } ?: return null
        val localSize = withContext(Dispatchers.IO) { Files.size(local) }
        val bucket = meta.bucket
        val fileId = meta.fileId
        if (bucket.isNullOrBlank() || fileId.isNullOrBlank()) {
                        // An empty file has no stored object, so the sizes decide; one that declares bytes and has none is broken.
            if (declared != 0L) return null
            return ContentProof(same = localSize == 0L, method = METHOD_EMPTY)
        }
                // Declared size 0 WITH a file id is the older "size unknown" shape.
        if (declared > 0L && localSize != declared) return ContentProof(same = false, method = METHOD_SIZE)
        if ((meta.encryptVersion ?: SUPPORTED_ENCRYPT_VERSION) != SUPPORTED_ENCRYPT_VERSION) return null

        val info = getBridgeFileInfo(bucket, fileId)
        if (info.bucket != bucket || info.id != fileId) return null
        val index =
            try {
                InternxtCrypto.hexToBytes(info.index)
            } catch (_: IllegalArgumentException) {
                return null
            }
        if (index.size < IV_BYTES) return null
                // One hash per shard; a part's hash says nothing about a multi-shard whole.
        val shard = info.shards.singleOrNull() ?: return null
        val expectation = ShardHashExpectation.parse(shard.hash) as? ShardHashExpectation.Checkable ?: return null

        val fileKey = fileKeyFor(bucket, index)
        val sha256 = ciphertextSha256(local, fileKey, index.copyOfRange(0, IV_BYTES), crypto)
        return ContentProof(same = expectation.matches(sha256), method = METHOD_SHARD_HASH)
    }

    companion object {
        const val METHOD_SIZE = "size"
        const val METHOD_EMPTY = "empty"
        const val METHOD_SHARD_HASH = "internxt-shard-hash"

        private const val SUPPORTED_ENCRYPT_VERSION = "03-aes"
        private const val IV_BYTES = 16
        private const val CHUNK_BYTES = 256 * 1024

                /** Streamed in chunks and cancellable between them. */
        internal suspend fun ciphertextSha256(
            local: Path,
            fileKey: ByteArray,
            iv: ByteArray,
            crypto: InternxtCrypto,
        ): ByteArray =
            withContext(Dispatchers.IO) {
                val context = currentCoroutineContext()
                val cipher = crypto.createContentEncryptCipher(fileKey, iv)
                val digest = MessageDigest.getInstance("SHA-256")
                val buffer = ByteArray(CHUNK_BYTES)
                Files.newInputStream(local).use { input ->
                    while (true) {
                        context.ensureActive()
                        val read = input.read(buffer)
                        if (read < 0) break
                        cipher.update(buffer, 0, read)?.let { digest.update(it) }
                    }
                }
                cipher.doFinal()?.let { digest.update(it) }
                digest.digest()
            }
    }
}
