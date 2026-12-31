package org.krost.unidrive.internxt

import java.util.HexFormat

/**
 * The shard hash an upload records in `files/finish`: RIPEMD-160(SHA-256(ciphertext)), 40 hex, as every official client
 * records and compares; [ShardHashExpectation] also reads the plain SHA-256 of older uploads. The encrypt pass and the
 * tombstone keep the SHA-256, so the wire value is derived when sent (no second pass, older tombstones included).
 */
internal object ShardHashWire {
    private const val SHA256_HEX_LENGTH = 64

        /**
     * From the ciphertext's SHA-256 as 64 hex. Anything else (an already converted 40-hex value) is returned as is.
     */
    fun forFinish(ciphertextSha256Hex: String): String {
        if (ciphertextSha256Hex.length != SHA256_HEX_LENGTH || !ciphertextSha256Hex.all { HexFormat.isHexDigit(it.code) }) return ciphertextSha256Hex
        return HexFormat.of().formatHex(Ripemd160.digest(InternxtCrypto.hexToBytes(ciphertextSha256Hex)))
    }
}
