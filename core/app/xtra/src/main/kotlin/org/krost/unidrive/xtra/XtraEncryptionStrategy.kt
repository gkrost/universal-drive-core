package org.krost.unidrive.xtra

import java.io.InputStream
import java.io.OutputStream

/**
 * One content-encryption algorithm of the X-tra layer (`xtra_encryption`): [encrypt] and [decrypt] a stream under a
 * per-file key, and the strategy owns that key material end-to-end. It answers the header's wrapped-key slot itself
 * ([wrapFileKey], [unwrapFileKey]), so no key manager exists outside it and an algorithm whose format carries no key
 * through the header (age wraps its own) demands no key store but its own.
 *
 * Size contract: the provider stores the header plus the sealed content, and [plaintextSizeOf] inverts that for a
 * well-formed file, so a listing can answer the plaintext size the engines hold downloads against. Null for a size no
 * well-formed file of this algorithm could have (the item is left alone; its download fails closed on the header).
 */
interface XtraEncryptionStrategy {
    /** The header's algorithm byte; identifies the strategy that must decrypt the file. */
    val algorithmId: Byte

    val ivLength: Int

    val wrappedKeyLength: Int

    /** The plaintext size a stored file of [ciphertextSize] bytes holds, or null when no well-formed file has that size. */
    fun plaintextSizeOf(ciphertextSize: Long): Long?

    /**
     * What the header's wrapped-key slot holds for a file sealed under [fileKey]. The key store loads here, on the
     * first content operation, so commands that only list never demand a passphrase.
     */
    fun wrapFileKey(fileKey: ByteArray): ByteArray

    /**
     * The file key the slot carries for [decrypt]. Called only on a valid header of this strategy's [algorithmId] (the
     * provider refuses any other before a key is demanded).
     */
    fun unwrapFileKey(wrapped: ByteArray): ByteArray

    /**
     * Seals [input] into [output] under [fileKey] and [iv]. A strategy whose format carries associated data binds
     * [header] (the serialized [XtraHeader]), so a changed header byte fails the seal; one whose format cannot (age-v1)
     * ignores it and says so in its KDoc.
     */
    fun encrypt(
        input: InputStream,
        output: OutputStream,
        fileKey: ByteArray,
        iv: ByteArray,
        header: ByteArray,
    )

    /**
     * The segment sealer of one file, for a strategy whose same segment under the same index always seals to the same
     * bytes: the upload then derives the ciphertext again at any offset ([XtraCiphertextSource]) instead of staging it.
     * Null (the default) for a strategy that draws fresh randomness per run (age-v1, Tink).
     */
    fun segmentSealer(
        fileKey: ByteArray,
        iv: ByteArray,
        header: ByteArray,
    ): XtraSegmentSealer? = null

    /** The inverse of [encrypt]; [header] is the header as read ([XtraHeader.ReadResult.Valid.bytes]). */
    fun decrypt(
        input: InputStream,
        output: OutputStream,
        fileKey: ByteArray,
        iv: ByteArray,
        header: ByteArray,
    )
}
