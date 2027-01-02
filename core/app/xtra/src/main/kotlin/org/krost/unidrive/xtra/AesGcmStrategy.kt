package org.krost.unidrive.xtra

import java.io.InputStream
import java.io.OutputStream
import javax.crypto.BadPaddingException
import javax.crypto.Cipher
import javax.crypto.IllegalBlockSizeException
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

/**
 * AES-256-GCM over independent [SEGMENT_SIZE]-byte segments, a 128-bit tag each: the on-disk format of algorithms 1 and
 * 4 (a format change needs a new algorithm id). Segmenting bounds memory to two segments, since the JDK's GCM decrypt
 * cannot release unauthenticated plaintext, and makes a truncated or spliced stream fail its tag.
 *
 * The algorithms differ only in the per-file key wrap; the key store is lazy, so the passphrase demand waits for the
 * first content operation:
 * - 1, `aes-gcm`: RSA-OAEP ([XtraKeyManager]) into a 256-byte slot.
 * - 4, `aes-gcm-sym` ([symmetric]): AES-256-GCM under [XtraSymmetricKeyStore]'s master key into a 60-byte slot. No
 *   public-key operation, so nothing stored falls to a quantum attacker.
 *
 * Every segment binds the serialized [XtraHeader] as associated data, so a changed header byte fails the first tag.
 * The nonce is the header's IV with bytes 4..10 the big-endian segment index (checked against 2^56 before every
 * segment) and byte 11 the last-segment flag, so reordered, dropped or truncated segments fail their tags.
 */
class AesGcmStrategy private constructor(
    override val algorithmId: Byte,
    override val wrappedKeyLength: Int,
    private val wrap: (ByteArray) -> ByteArray,
    private val unwrapper: () -> (ByteArray) -> ByteArray,
) : XtraEncryptionStrategy {
    constructor(keys: Lazy<XtraKeyManager>) : this(
        ALGORITHM_RSA,
        RSA_WRAPPED_KEY_LENGTH,
        { keys.value.wrapKey(it) },
        { keys.value.let { manager -> manager::unwrapKey } },
    )

    override val ivLength: Int = 12

    override fun wrapFileKey(fileKey: ByteArray): ByteArray = wrap(fileKey)

    // A slot that does not unwrap is refused like a failed seal: RSA-OAEP and the AES-GCM wrap cannot tell a changed
    // slot from another installation's key. The key-store load stays outside: a wrong passphrase is this installation's
    // error.
    override fun unwrapFileKey(wrapped: ByteArray): ByteArray {
        val unwrap = unwrapper()
        try {
            val fileKey = unwrap(wrapped)
            // Only 32-byte file keys are ever written; another length would select AES-128/-192. The slot did unwrap.
            if (fileKey.size != FILE_KEY_BYTES) {
                val length = fileKey.size
                fileKey.fill(0)
                throw XtraFileKeyRefusedException("X-tra file key is $length bytes, not $FILE_KEY_BYTES")
            }
            return fileKey
        } catch (e: BadPaddingException) {
            throw XtraFileKeyRefusedException("X-tra file key does not unwrap: ${e.message}", e)
        } catch (e: IllegalBlockSizeException) {
            throw XtraFileKeyRefusedException("X-tra file key does not unwrap: ${e.message}", e)
        }
    }

    override fun plaintextSizeOf(ciphertextSize: Long): Long? {
        val fixed = headerFixedBytes() + wrappedKeyLength + ivLength
        val body = ciphertextSize - fixed
        if (body < TAG_BYTES) return null
        // body = plaintext + TAG_BYTES * segments, segments = max(1, ceil(plaintext / SEGMENT_SIZE)); the count is unique,
        // and each candidate is checked, so a size no well-formed file could have answers null.
        val guess = (body + SEGMENT_SIZE + TAG_BYTES - 1) / (SEGMENT_SIZE + TAG_BYTES)
        for (segments in longArrayOf(guess - 1, guess, guess + 1)) {
            if (segments < 1L) continue
            val plaintext = body - segments * TAG_BYTES
            if (plaintext < 0L) continue
            val required = if (plaintext == 0L) 1L else (plaintext + SEGMENT_SIZE - 1) / SEGMENT_SIZE
            if (segments == required) return plaintext
        }
        return null
    }

    override fun encrypt(
        input: InputStream,
        output: OutputStream,
        fileKey: ByteArray,
        iv: ByteArray,
        header: ByteArray,
    ) {
        var segment = input.readNBytes(SEGMENT_SIZE)
        var index = 0L
        while (segment.isNotEmpty()) {
            val next = input.readNBytes(SEGMENT_SIZE)
            output.write(cipher(fileKey, nonce(iv, index, last = next.isEmpty()), header, Cipher.ENCRYPT_MODE).doFinal(segment))
            index++
            segment = next
        }
        // An empty plaintext is one final empty segment, so a zero-byte file is a header and a tag.
        if (index == 0L) output.write(cipher(fileKey, nonce(iv, 0, last = true), header, Cipher.ENCRYPT_MODE).doFinal(ByteArray(0)))
    }

    override fun segmentSealer(
        fileKey: ByteArray,
        iv: ByteArray,
        header: ByteArray,
    ): XtraSegmentSealer =
        XtraSegmentSealer(SEGMENT_SIZE, TAG_BYTES) { index, last, plaintext ->
            cipher(fileKey, nonce(iv, index, last), header, Cipher.ENCRYPT_MODE).doFinal(plaintext)
        }

    override fun decrypt(
        input: InputStream,
        output: OutputStream,
        fileKey: ByteArray,
        iv: ByteArray,
        header: ByteArray,
    ) {
        var segment = input.readNBytes(SEGMENT_SIZE + TAG_BYTES)
        var index = 0L
        while (segment.isNotEmpty()) {
            val next = input.readNBytes(SEGMENT_SIZE + TAG_BYTES)
            // One segment ahead, so a full-size final segment is decrypted under its last-segment nonce; a stream
            // that stops early fails its tag instead of yielding short plaintext.
            val plaintext = cipher(fileKey, nonce(iv, index, last = next.isEmpty()), header, Cipher.DECRYPT_MODE).doFinal(segment)
            output.write(plaintext)
            index++
            segment = next
        }
        if (index == 0L) throw javax.crypto.AEADBadTagException("no segment: the stream holds no sealed content")
    }

    private fun cipher(
        fileKey: ByteArray,
        nonce: ByteArray,
        header: ByteArray,
        mode: Int,
    ): Cipher =
        Cipher.getInstance("AES/GCM/NoPadding").also {
            it.init(mode, SecretKeySpec(fileKey, "AES"), GCMParameterSpec(TAG_BITS, nonce))
            it.updateAAD(header)
        }

    // The IV is the nonce template: bytes 4..10 segment index, byte 11 last-segment flag. The first 4 bytes are a
    // random per-file prefix, only 32 bits, so prefixes collide across files (birthday bound about 2^16 files per key).
    private fun nonce(
        iv: ByteArray,
        index: Long,
        last: Boolean,
    ): ByteArray {
        require(iv.size == ivLength) { "the strategy's IV length is $ivLength, got ${iv.size}" }
        require(index in 0 until (1L shl 56)) { "segment index out of range: $index" }
        return iv.copyOf().also {
            for (i in 0 until 7) it[4 + i] = (index ushr ((6 - i) * 8)).toByte()
            it[ivLength - 1] = if (last) 1 else 0
        }
    }

    private fun headerFixedBytes(): Int = 4 + 1 + 1 + 2 + 2

    companion object {
        const val ALGORITHM_RSA: Byte = 1

        const val ALGORITHM_SYMMETRIC: Byte = 4

        const val ALGORITHM_HYBRID_PQ: Byte = 5

        private const val RSA_WRAPPED_KEY_LENGTH = 256

        private const val FILE_KEY_BYTES = 32

        fun symmetric(keys: Lazy<XtraSymmetricKeyStore>): AesGcmStrategy =
            AesGcmStrategy(
                ALGORITHM_SYMMETRIC,
                XtraSymmetricKeyStore.WRAPPED_KEY_LENGTH,
                { keys.value.wrapKey(it) },
                { keys.value.let { store -> store::unwrapKey } },
            )

        fun hybridPq(keys: Lazy<XtraHybridKeyStore>): AesGcmStrategy =
            AesGcmStrategy(
                ALGORITHM_HYBRID_PQ,
                XtraHybridKeyStore.WRAPPED_KEY_LENGTH,
                { keys.value.wrapKey(it) },
                { keys.value.let { store -> store::unwrapKey } },
            )

        private const val TAG_BITS = 128
        private const val TAG_BYTES = TAG_BITS / 8
        private const val SEGMENT_SIZE = 64 * 1024
    }
}
