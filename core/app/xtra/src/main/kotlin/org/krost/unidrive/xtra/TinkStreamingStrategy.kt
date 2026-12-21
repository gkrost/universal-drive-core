package org.krost.unidrive.xtra

import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.nio.ByteBuffer
import javax.crypto.AEADBadTagException
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.StreamingAead
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import org.krost.unidrive.FrozenNames

/**
 * The Tink content algorithm (algorithm 3, `xtra_algorithm = "tink-aes-gcm"`): Tink's AES-GCM-HKDF streaming
 * ([XtraTinkKeyStore.PARAMETERS]: 256-bit content keys, SHA-256 HKDF, 64 KiB ciphertext segments) under the associated
 * data [AAD_PREFIX] ‖ the serialized XTRA header (the wrapped-key slot with its "TKID" key id included), so a changed
 * header byte fails the seal like a changed body byte. A stored body is a Tink stream: a constant-size header (random
 * salt + nonce prefix), then segments whose tags ride inside the segment size (see [plaintextSizeOf]).
 *
 * The header's wrapped-key slot carries no key but names the sealing keyset's primary key id, so a file sealed by
 * another keyset is told apart from a tampered one (Tink reports both with the same message).
 *
 * Fastest of the candidates (520–675 MiB/s streaming, ~28 ms per ranged MiB on a seekable channel, idle hardware), but
 * a stored file decrypts only with Tink code, unlike age-v1. The keyset loads lazily, so listings-only commands never
 * demand a passphrase.
 */
class TinkStreamingStrategy(
    private val keyStore: Lazy<XtraTinkKeyStore>,
    private val passphrase: () -> CharArray,
) : XtraEncryptionStrategy {
    private val handle: Lazy<KeysetHandle> = lazy {
        val phrase = passphrase()
        try {
            keyStore.value.load(phrase)
        } finally {
            phrase.fill('\u0000')
        }
    }

    private val streamingAead: StreamingAead by lazy { handle.value.getPrimitive(RegistryConfiguration.get(), StreamingAead::class.java) }

    override val algorithmId: Byte = 3

    override val ivLength: Int = 0

    override val wrappedKeyLength: Int = VESTIGIAL_KEY_LENGTH

    // No key material: [FINGERPRINT_MAGIC] ‖ the primary key id (big-endian) ‖ zeros.
    override fun wrapFileKey(fileKey: ByteArray): ByteArray =
        ByteBuffer.allocate(wrappedKeyLength).put(FINGERPRINT_MAGIC).putInt(handle.value.primary.id).array()

    // Tink answers a foreign keyset with the same "No matching key" message as a damaged header, which the provider
    // refuses for good as content. Checked here, a wrong keyset is a key problem of this installation instead: the file
    // is fine and decrypts once the right keyset is back. The slot's key id is read before anything is authenticated,
    // so editing it yields "wrong keyset" rather than "tampered" (accepted).
    override fun unwrapFileKey(wrapped: ByteArray): ByteArray {
        // The keyset loads first, magic or not: a key file the passphrase does not open fails its GCM tag, and inside
        // the decrypt that AEADBadTagException would be refused as damaged content.
        val keyset = handle.value
        // A slot without the magic names no keyset; the decrypt then answers for the file.
        val prefix = FINGERPRINT_MAGIC.size + Int.SIZE_BYTES
        if (wrapped.size < prefix || !wrapped.copyOfRange(0, FINGERPRINT_MAGIC.size).contentEquals(FINGERPRINT_MAGIC)) {
            return ByteArray(0)
        }
        val sealedBy = ByteBuffer.wrap(wrapped, FINGERPRINT_MAGIC.size, Int.SIZE_BYTES).getInt()
        val held = (0 until keyset.size()).map { keyset.getAt(it).id }
        if (sealedBy !in held) {
            throw XtraKeysetMismatchException(
                "X-tra Tink file was sealed by key id ${sealedBy.toUInt()}, which the keyset in ${keyStore.value.path} " +
                    "does not hold: restore the keyset that wrote it",
            )
        }
        return ByteArray(0)
    }

    // The stream's constant header, measured from a zero-byte encrypt with a throwaway keyset minus the empty
    // payload's final chunk tag, so the arithmetic follows a Tink header change instead of a hard-coded constant.
    private val headerBytes: Long by lazy {
        val throwaway = KeysetHandle.generateNew(XtraTinkKeyStore.PARAMETERS, RegistryConfiguration.get())
        val out = ByteArrayOutputStream()
        throwaway.getPrimitive(RegistryConfiguration.get(), StreamingAead::class.java).newEncryptingStream(out, AAD_PREFIX).use { stream ->
            stream.write(ByteArray(0))
        }
        out.size().toLong() - TAG_BYTES
    }

    // Probed: the header rides inside the first segment's budget, so a plaintext takes ceil((plaintext + header) /
    // (SEGMENT_SIZE − TAG)) segments, zero included.
    override fun plaintextSizeOf(ciphertextSize: Long): Long? {
        val fixed = HEADER_FIXED_BYTES + wrappedKeyLength + ivLength
        if (ciphertextSize < fixed) return null
        val remaining = ciphertextSize - fixed
        if (remaining < headerBytes + TAG_BYTES) return null
        val segments = (remaining + SEGMENT_SIZE - 1) / SEGMENT_SIZE
        val plaintext = remaining - headerBytes - TAG_BYTES * segments
        if (plaintext < 0L) return null
        // The forward check rejects the unreachable gaps between segment jumps (e.g. remaining 65 537..65 552).
        val forward = plaintext + headerBytes + TAG_BYTES * segmentsOf(plaintext)
        return if (forward == remaining) plaintext else null
    }

    private fun segmentsOf(plaintext: Long): Long {
        val units = plaintext + headerBytes
        if (units <= 0L) return 1L
        return (units + SEGMENT_CAPACITY_PLAIN - 1) / SEGMENT_CAPACITY_PLAIN
    }

    override fun encrypt(
        input: InputStream,
        output: OutputStream,
        fileKey: ByteArray,
        iv: ByteArray,
        header: ByteArray,
    ) {
        // fileKey and iv are AesGcmStrategy's parameters; the keys live in the keyset. Closing the Tink stream emits
        // the final segment's tag, required or the decrypt refuses.
        streamingAead.newEncryptingStream(CloseShield(output), associatedData(header)).use { stream ->
            val buffer = ByteArray(COPY_BUFFER)
            var read: Int
            while (input.read(buffer).also { read = it } != -1) stream.write(buffer, 0, read)
        }
    }

    // Tink reports its seal failures (wrong keyset, tampered or truncated header or segments, wrong associated data) as
    // IOExceptions with its own messages ("No matching key found for the ciphertext in the stream.", "Tag mismatch | …").
    // It cannot tell a local read error apart: once the header is parsed, Tink swallows a source IOException and raises
    // its own integrity message (probed). So the guards around our streams decide: what our source or output threw is
    // the true, retryable cause and is rethrown; only an IOException with an authentication cause (or Tink's header
    // message) and no guard failure becomes the AEADBadTagException the provider refuses for good.
    override fun decrypt(
        input: InputStream,
        output: OutputStream,
        fileKey: ByteArray,
        iv: ByteArray,
        header: ByteArray,
    ) {
        val source = GuardedSource(input)
        val sink = GuardedOutput(output)
        val decrypting = streamingAead.newDecryptingStream(source, associatedData(header))
        val buffer = ByteArray(COPY_BUFFER)
        try {
            var read: Int
            while (decrypting.read(buffer).also { read = it } != -1) sink.write(buffer, 0, read)
        } catch (e: IOException) {
            source.failure?.let { throw it }
            sink.failure?.let { throw it }
            if (isIntegrityFailure(e)) {
                val refused = AEADBadTagException(e.message)
                refused.initCause(e)
                throw refused
            }
            throw e
        }
        // Deliberately not closed: that would close the staged ciphertext stream, which the caller owns.
    }

    // Remembers the first IOException its stream raised, so the true local cause can be rethrown when Tink swallows it.
    private class GuardedSource(private val inner: InputStream) : java.io.FilterInputStream(inner) {
        var failure: IOException? = null

        override fun read(b: ByteArray, off: Int, len: Int): Int {
            failure?.let { throw it }
            try {
                return super.read(b, off, len)
            } catch (e: IOException) {
                if (failure == null) failure = e
                throw e
            }
        }

        override fun read(): Int {
            failure?.let { throw it }
            try {
                return super.read()
            } catch (e: IOException) {
                if (failure == null) failure = e
                throw e
            }
        }
    }

    private class GuardedOutput(private val inner: OutputStream) : OutputStream() {
        var failure: IOException? = null

        override fun write(b: Int) {
            failure?.let { throw it }
            try {
                inner.write(b)
            } catch (e: IOException) {
                if (failure == null) failure = e
                throw e
            }
        }

        override fun write(
            b: ByteArray,
            off: Int,
            len: Int,
        ) {
            failure?.let { throw it }
            try {
                inner.write(b, off, len)
            } catch (e: IOException) {
                if (failure == null) failure = e
                throw e
            }
        }
    }

    // Tink closes the stream it wraps when its own stream closes (probed), but the caller's output must outlive the
    // call (the provider syncs the staging file's fd afterwards): the shield's close is a flush.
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
        // See XtraTinkKeyStore: the registry must be populated in every process, not only the one that generated.
        init {
            StreamingAeadConfig.register()
        }

        private val FINGERPRINT_MAGIC = FrozenNames.XTRA_TINK_KEY_ID_MAGIC.toByteArray()

        private const val VESTIGIAL_KEY_LENGTH = 256
        private const val HEADER_FIXED_BYTES = 10L
        private const val TAG_BYTES = 16L
        private const val SEGMENT_SIZE = 64L * 1024
        private const val SEGMENT_CAPACITY_PLAIN = SEGMENT_SIZE - TAG_BYTES
        private const val COPY_BUFFER = 64 * 1024

        // Domain separation: the header bytes alone could in principle be another context's associated data.
        private val AAD_PREFIX = FrozenNames.XTRA_TINK_AAD_PREFIX.toByteArray()

        private fun associatedData(header: ByteArray): ByteArray = AAD_PREFIX + header
        private const val NO_MATCHING_KEY_MESSAGE = "No matching key found for the ciphertext in the stream."

        // SunJCE supplies a typed cause for segment tags; Tink's header refusal has no typed cause.
        internal fun isIntegrityFailure(error: IOException): Boolean =
            generateSequence<Throwable>(error) { it.cause }.any { it is AEADBadTagException } ||
                error.message == NO_MATCHING_KEY_MESSAGE
    }
}

/** A Tink file sealed by a keyset this installation does not hold: a key problem here, not damaged content. */
class XtraKeysetMismatchException(
    message: String,
) : IllegalStateException(message)
