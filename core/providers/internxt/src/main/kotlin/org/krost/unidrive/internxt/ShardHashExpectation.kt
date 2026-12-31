package org.krost.unidrive.internxt

import java.security.MessageDigest
import java.util.HexFormat

/**
 * The hash the network recorded for a shard (`shards[].hash`), parsed by its shape:
 *  - 40 hex: RIPEMD-160(SHA-256(ciphertext)), what every official client sends in `files/finish` and so do the uploads
 *    of this engine;
 *  - 64 hex: SHA-256(ciphertext), what this engine's earlier uploads recorded.
 * Anything else is [Unrecognised]. The recorded value never appears in a message.
 */
internal sealed interface ShardHashExpectation {
        /** The shape, never the value. */
    val description: String

        /** A shape that can be checked. */
    sealed interface Checkable : ShardHashExpectation {
                /** For messages. */
        val algorithm: String

                /** Matches the SHA-256 digest of the whole downloaded ciphertext against the recorded hash. */
        fun matches(ciphertextSha256: ByteArray): Boolean
    }

    class Sha256(
        private val expected: ByteArray,
    ) : Checkable {
        override val algorithm: String = "SHA-256"
        override val description: String = "length 64, hex"

        override fun matches(ciphertextSha256: ByteArray): Boolean = MessageDigest.isEqual(expected, ciphertextSha256)
    }

    class Ripemd160OfSha256(
        private val expected: ByteArray,
    ) : Checkable {
        override val algorithm: String = "RIPEMD-160(SHA-256)"
        override val description: String = "length 40, hex"

        override fun matches(ciphertextSha256: ByteArray): Boolean = MessageDigest.isEqual(expected, Ripemd160.digest(ciphertextSha256))
    }

        /** Carries only length and character class. */
    class Unrecognised(
        val length: Int,
        val characterClass: String,
    ) : ShardHashExpectation {
        override val description: String = "length $length, $characterClass"
    }

    companion object {
        private const val SHA256_HEX_LENGTH = 64
        private const val RIPEMD160_HEX_LENGTH = 40

        fun parse(recorded: String): ShardHashExpectation =
            when {
                recorded.isHex() && recorded.length == SHA256_HEX_LENGTH -> Sha256(InternxtCrypto.hexToBytes(recorded))
                recorded.isHex() && recorded.length == RIPEMD160_HEX_LENGTH -> Ripemd160OfSha256(InternxtCrypto.hexToBytes(recorded))
                else -> Unrecognised(recorded.length, characterClassOf(recorded))
            }

                // Only 0-9, a-f, A-F; Character.digit also accepts digits of other scripts.
        private fun String.isHex(): Boolean = isNotEmpty() && all { HexFormat.isHexDigit(it.code) }

        private fun characterClassOf(value: String): String =
            when {
                value.isEmpty() -> "empty"
                value.isHex() -> "hex"
                value.all { it.isBase64Character() } -> "base64"
                else -> "other"
            }

        private fun Char.isBase64Character(): Boolean = this in 'A'..'Z' || this in 'a'..'z' || this in '0'..'9' || this in "+/=-_"
    }
}
