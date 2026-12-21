package org.krost.unidrive.xtra

import org.krost.unidrive.UploadSource
import org.krost.unidrive.UploadSourceChangedException
import java.io.InputStream
import java.nio.ByteBuffer
import java.nio.file.Path
import java.security.MessageDigest
import java.util.HexFormat

/**
 * How one file is sealed segment by segment: [seal] of segment `index` of the plaintext, the last one flagged, under
 * the file's key, IV and header. A strategy hands one out only when the same segment under the same index always seals
 * to the same bytes (AES-GCM, [AesGcmStrategy.segmentSealer]), so the ciphertext can be derived again at any offset
 * instead of being kept in a file.
 */
class XtraSegmentSealer(
    val segmentSize: Int,
    val tagBytes: Int,
    private val sealer: (index: Long, last: Boolean, plaintext: ByteArray) -> ByteArray,
) {
    fun segments(plaintextLength: Long): Long = if (plaintextLength == 0L) 1L else (plaintextLength + segmentSize - 1) / segmentSize

    fun seal(
        index: Long,
        last: Boolean,
        plaintext: ByteArray,
    ): ByteArray = sealer(index, last, plaintext)
}

/**
 * The ciphertext of [plain] as an [UploadSource] that no file holds (docs/dev/specs/xtra-streaming.md): the [header],
 * then the sealed segments, derived again on every [open] at any offset. Nothing is staged in a shared temp folder, so
 * nobody can swap the bytes between the encrypt and the upload.
 *
 * Nonce safety: a re-read seals a segment under a nonce used before, which is safe only for the same plaintext.
 * Construction reads [plain] once and keeps a 64-bit digest per segment (128 MiB for a 1 TiB file); every later read
 * seals only bytes that matched that digest. Any difference (or a changed size or mtime) throws
 * [UploadSourceChangedException] before a byte is sealed, and the caller starts over with a new file key and IV. The
 * same pass answers [plaintextSha256], the digest the engines record as sent.
 *
 * Times are the plaintext's; [resumeKey] and [localPath] are null (an interrupted upload starts over under a new key,
 * and a provider can only read through [open]).
 */
class XtraCiphertextSource(
    private val plain: UploadSource,
    private val header: ByteArray,
    private val sealer: XtraSegmentSealer,
) : UploadSource {
    private val plainLength = plain.length
    private val segmentCount = sealer.segments(plainLength)
    private val segmentDigests: LongArray
    private val ciphertextSegment = sealer.segmentSize.toLong() + sealer.tagBytes

    val plaintextSha256: String

    init {
        require(segmentCount <= Int.MAX_VALUE) { "a plaintext of $plainLength bytes has too many segments to track" }
        segmentDigests = LongArray(segmentCount.toInt())
        val whole = MessageDigest.getInstance("SHA-256")
        plain.open(0).use { input ->
            for (index in 0 until segmentCount) {
                val segment = readSegment(input, index)
                whole.update(segment)
                segmentDigests[index.toInt()] = digestOf(segment)
            }
        }
        plain.ensureUnchanged()
        plaintextSha256 = HexFormat.of().formatHex(whole.digest())
    }

    override val length: Long = header.size + plainLength + segmentCount * sealer.tagBytes

    override val modifiedMillis: Long get() = plain.modifiedMillis

    override val createdMillis: Long? get() = plain.createdMillis

    override val resumeKey: String? get() = null

    override val localPath: Path? get() = null

    override fun open(offset: Long): InputStream {
        require(offset in 0..length) { "offset $offset outside 0..$length" }
        plain.ensureUnchanged()
        return CiphertextStream(offset)
    }

    override fun ensureUnchanged() = plain.ensureUnchanged()

    private fun readSegment(
        input: InputStream,
        index: Long,
    ): ByteArray {
        val expected = minOf(sealer.segmentSize.toLong(), plainLength - index * sealer.segmentSize).toInt()
        val bytes = input.readNBytes(expected)
        if (bytes.size != expected) {
            throw UploadSourceChangedException("the plaintext ended inside segment $index ($plainLength bytes expected)")
        }
        return bytes
    }

    private fun digestOf(segment: ByteArray): Long = ByteBuffer.wrap(MessageDigest.getInstance("SHA-256").digest(segment)).long

    // The ciphertext from an offset on: the header's rest, then segments, each sealed only after its plaintext matched
    // the first pass.
    private inner class CiphertextStream(
        offset: Long,
    ) : InputStream() {
        private var buffer: ByteArray
        private var position: Int
        private var nextIndex: Long
        private var plaintext: InputStream? = null

        init {
            if (offset < header.size) {
                buffer = header
                position = offset.toInt()
                nextIndex = 0
            } else {
                val index = (offset - header.size) / ciphertextSegment
                nextIndex = index
                buffer =
                    if (index < segmentCount) {
                        runCatching { sealNext() }.onFailure { runCatching { plaintext?.close() } }.getOrThrow()
                    } else {
                        ByteArray(0)
                    }
                position = ((offset - header.size) - index * ciphertextSegment).toInt()
            }
        }

        private fun sealNext(): ByteArray {
            val index = nextIndex
            val input = plaintext ?: plain.open(index * sealer.segmentSize).also { plaintext = it }
            val segment = readSegment(input, index)
            if (digestOf(segment) != segmentDigests[index.toInt()]) {
                throw UploadSourceChangedException("the plaintext of segment $index changed since the first pass")
            }
            nextIndex = index + 1
            return sealer.seal(index, last = index == segmentCount - 1, segment)
        }

        private fun fill(): Boolean {
            while (position >= buffer.size) {
                if (nextIndex >= segmentCount) return false
                buffer = sealNext()
                position = 0
            }
            return true
        }

        override fun read(): Int = if (fill()) buffer[position++].toInt() and 0xFF else -1

        override fun read(
            b: ByteArray,
            off: Int,
            len: Int,
        ): Int {
            if (len == 0) return 0
            if (!fill()) return -1
            val n = minOf(len, buffer.size - position)
            System.arraycopy(buffer, position, b, off, n)
            position += n
            return n
        }

        override fun close() {
            plaintext?.close()
        }
    }
}
