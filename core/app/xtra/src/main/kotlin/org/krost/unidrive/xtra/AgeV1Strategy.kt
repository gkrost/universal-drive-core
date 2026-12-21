package org.krost.unidrive.xtra

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.io.OutputStream
import javax.crypto.AEADBadTagException
import kage.Age
import kage.Identity
import kage.Recipient
import kage.crypto.stream.RandomAccessSource
import kage.crypto.x25519.X25519Identity
import org.bouncycastle.crypto.InvalidCipherTextException
import org.krost.unidrive.ProviderException

/**
 * The age v1 content algorithm (`xtra_algorithm = "age-v1"`): a stored body is a complete standard age file whose own
 * header wraps a fresh file key to the installation's X25519 identity ([XtraAgeKeyStore]); the payload is a 16-byte
 * nonce plus 64 KiB ChaCha20-Poly1305 STREAM chunks. The [XtraHeader]'s wrapped-key slot is vestigial: zero-filled,
 * consumed by nothing, its length kept because [plaintextSizeOf] inverts the stored layout.
 *
 * Against [AesGcmStrategy] it has ~4x lower raw throughput (still >100x the engines' transfer rates), but every stored
 * object decrypts offline with the standard `age` tool from the identity alone, and the chunk layout supports seekable
 * decryption ([rangedReader]). The identity loads lazily, so listings-only commands never touch the key store.
 *
 * Limit: age has no associated data, so the [XtraHeader] is not bound to the seal (`header` is ignored; binding it
 * would break `age -d`). Only the algorithm byte is consumed, checked by the provider before any key demand; a changed
 * slot byte changes nothing the decrypt reads, a changed length prefix shifts the age file out of its parse, and the
 * age header MAC and chunk seals authenticate every content byte. Trade-off recorded beside README.md's algorithm table.
 */
class AgeV1Strategy(
    keyStore: Lazy<XtraAgeKeyStore>,
    private val passphrase: () -> CharArray,
) : XtraEncryptionStrategy {
    // The passphrase is zeroed after the load, also when it throws.
    private val identity: Lazy<X25519Identity> = lazy {
        val phrase = passphrase()
        try {
            keyStore.value.load(phrase)
        } finally {
            phrase.fill('\u0000')
        }
    }

    override val algorithmId: Byte = 2

    override val ivLength: Int = 0

    override val wrappedKeyLength: Int = RSA_WRAPPED_KEY_LENGTH

    override fun wrapFileKey(fileKey: ByteArray): ByteArray = ByteArray(wrappedKeyLength)

    // The key demand sits here, not in [decrypt]: a key file the passphrase does not open fails its GCM tag with an
    // AEADBadTagException, which the provider reads as damaged content and refuses for good. Loaded first, a wrong
    // passphrase stays this installation's error.
    override fun unwrapFileKey(wrapped: ByteArray): ByteArray {
        identity.value
        return ByteArray(0)
    }

    // The age file's constant overhead: the header of one X25519 stanza plus the 16-byte payload nonce, measured from a
    // zero-byte encrypt to a throwaway recipient (independent of the installation identity and its passphrase), minus
    // the empty payload's final chunk tag.
    private val ageFileOverhead: Long by lazy {
        val out = ByteArrayOutputStream()
        Age.encryptStream(listOf(X25519Identity.Companion.new().recipient()), ByteArrayInputStream(ByteArray(0)), out, false)
        out.size().toLong() - TAG_BYTES
    }

    private fun recipient(): Recipient = identity.value.recipient()

    override fun plaintextSizeOf(ciphertextSize: Long): Long? {
        val fixed = HEADER_FIXED_BYTES + wrappedKeyLength + ivLength
        val body = ciphertextSize - fixed - ageFileOverhead
        if (body < TAG_BYTES) return null
        // Same arithmetic as AesGcmStrategy.plaintextSizeOf.
        val guess = (body + SEGMENT_BYTES + TAG_BYTES - 1) / (SEGMENT_BYTES + TAG_BYTES)
        for (segments in longArrayOf(guess - 1, guess, guess + 1)) {
            if (segments < 1L) continue
            val plaintext = body - segments * TAG_BYTES
            if (plaintext < 0L) continue
            val required = if (plaintext == 0L) 1L else (plaintext + SEGMENT_BYTES - 1) / SEGMENT_BYTES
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
        // fileKey and iv are AesGcmStrategy's parameters; the age format draws and wraps its own file key.
        Age.encryptStream(listOf(recipient()), input, CloseShield(output), false)
    }

    // kage throws unchecked exceptions across its layers; the cause chain decides integrity refusal or rethrow.
    @Suppress("TooGenericExceptionCaught")
    override fun decrypt(
        input: InputStream,
        output: OutputStream,
        fileKey: ByteArray,
        iv: ByteArray,
        header: ByteArray,
    ) {
        try {
            Age.decryptStream(listOf<Identity>(identity.value), input, CloseShield(output))
        } catch (e: Exception) {
            throw authenticationRefusal(e)
        }
    }

    /**
     * Opens [AgeV1RangedReader] over one stored object: [source] serves the stored bytes (X-tra header included),
     * [storedSize] is the size the listing answered. The header gets the same checks as the whole-file download
     * ([validHeaderFor]): another algorithm is [XtraAlgorithmMismatchException], a damaged header a content refusal.
     * kage's seekable decrypt authenticates the last chunk up front, so a truncated or tail-tampered object fails the
     * open ([AEADBadTagException]). The sizes must agree with the listings, which the engines hold reads against. Any
     * other failure is a [ProviderException]. The identity is demanded only after the header and size checks.
     */
    @Suppress("ThrowsCount", "TooGenericExceptionCaught") // the open's integrity verdict arrives as kage's own unchecked types
    fun rangedReader(
        source: RangedCiphertextSource,
        storedSize: Long,
    ): AgeV1RangedReader {
        val headerLength = (HEADER_FIXED_BYTES + wrappedKeyLength + ivLength).toInt()
        validHeaderFor(this, XtraHeader.read(ByteArrayInputStream(headOf(source, headerLength))), "stored object")
        val expectedSize = plaintextSizeOf(storedSize)
            ?: throw ProviderException("stored size holds no well-formed file of this algorithm: $storedSize")
        // Before the try, as in unwrapFileKey: a key file the passphrase does not open is not bad content.
        val installed = identity.value
        return try {
            val seekable = Age.decryptSeekable(
                listOf<Identity>(installed),
                RandomAccessSource { ciphertext, destOffset, length, sourceOffset ->
                    source.readAt(headerLength + sourceOffset, ciphertext, destOffset, length)
                },
                storedSize - headerLength,
            )
            if (seekable.plaintextSize != expectedSize) {
                throw ProviderException(
                    "the stored size and the age payload disagree: $storedSize stored answers ${seekable.plaintextSize} plaintext, expected $expectedSize",
                )
            }
            AgeV1RangedReader(seekable)
        } catch (e: Exception) {
            throw rangedFailure(e)
        }
    }

    // kage closes the stream it is handed when its copy ends, but the caller's stream must outlive the call (the
    // provider syncs the staging file's fd after the decrypt): the shield's close is a flush, not a close.
    private class CloseShield(output: OutputStream) : java.io.FilterOutputStream(output) {
        override fun close() {
            out.flush()
        }

        override fun write(
            b: ByteArray,
            off: Int,
            len: Int,
        ) {
            out.write(b, off, len)
        }
    }

    companion object {
        private const val HEADER_FIXED_BYTES = 10L
        private const val SEGMENT_BYTES = 64L * 1024
        private const val TAG_BYTES = 16L
        private const val RSA_WRAPPED_KEY_LENGTH = 256
    }
}

// The provider maps AEADBadTagException to the permanent content refusal; kage surfaces a failed seal as BouncyCastle's
// InvalidCipherTextException in the cause chain (its own type is internal), so that translates and the rest rethrows.
internal fun authenticationRefusal(e: Exception): Exception =
    if (carriesAuthenticationFailure(e)) {
        AEADBadTagException(e.message ?: "age payload failed its authentication").also { it.initCause(e) }
    } else {
        e
    }

// The ranged paths' translation: an authentication failure is the refusal and a ProviderException stays; anything
// else (kage's StreamException when the source ends early, say) becomes one, so no kage type leaves the module.
internal fun rangedFailure(e: Exception): Exception =
    when (val translated = authenticationRefusal(e)) {
        is AEADBadTagException, is ProviderException -> translated
        else -> ProviderException("age ranged read failed: ${e.message}", e)
    }

private fun carriesAuthenticationFailure(e: Throwable): Boolean =
    generateSequence(e as Throwable?) { it.cause }.any { it is InvalidCipherTextException }

// The stored object's first bytes over short reads; a source that answers no byte leaves a truncated head, which the
// header read refuses.
private fun headOf(
    source: RangedCiphertextSource,
    length: Int,
): ByteArray {
    val head = ByteArray(length)
    var filled = 0
    while (filled < length) {
        val n = source.readAt(filled.toLong(), head, filled, length - filled)
        if (n <= 0) break
        filled += n
    }
    return head.copyOf(filled)
}
