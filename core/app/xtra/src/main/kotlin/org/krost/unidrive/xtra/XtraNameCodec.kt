package org.krost.unidrive.xtra

import com.google.crypto.tink.subtle.AesSiv
import java.io.IOException
import java.security.GeneralSecurityException
import java.security.MessageDigest
import java.text.Normalizer
import java.util.Base64

class XtraNameFormatException(
    message: String,
    cause: Throwable? = null,
) : IOException(message, cause)

class XtraNameKeys private constructor(
    val encKey: ByteArray,
    val macKey: ByteArray,
    val dirIdKey: ByteArray,
) {
    fun sivKeyBytes(): ByteArray = macKey + encKey

    fun zero() {
        encKey.fill(0)
        macKey.fill(0)
        dirIdKey.fill(0)
    }

    companion object {
        const val SUBKEY_LENGTH = 32
        const val ENC_KEY_LABEL = "unidrive-xtra-names aes-siv enc v1"
        const val MAC_KEY_LABEL = "unidrive-xtra-names aes-siv mac v1"
        const val DIR_ID_KEY_LABEL = "unidrive-xtra-names dir-id v1"

        fun deriveFrom(keyStore: XtraSymmetricKeyStore): XtraNameKeys =
            XtraNameKeys(
                encKey = keyStore.deriveSubkey(ENC_KEY_LABEL.toByteArray(Charsets.US_ASCII), SUBKEY_LENGTH),
                macKey = keyStore.deriveSubkey(MAC_KEY_LABEL.toByteArray(Charsets.US_ASCII), SUBKEY_LENGTH),
                dirIdKey = keyStore.deriveSubkey(DIR_ID_KEY_LABEL.toByteArray(Charsets.US_ASCII), SUBKEY_LENGTH),
            )

        fun fromRaw(
            encKey: ByteArray,
            macKey: ByteArray,
            dirIdKey: ByteArray = encKey.copyOf(),
        ): XtraNameKeys {
            require(encKey.size == macKey.size && (encKey.size == 16 || encKey.size == SUBKEY_LENGTH)) {
                "AES-SIV encKey and macKey must both be 16 or 32 bytes"
            }
            return XtraNameKeys(encKey.copyOf(), macKey.copyOf(), dirIdKey.copyOf())
        }
    }
}

sealed interface EncodedNode {
    data class Normal(
        val nodeName: String,
    ) : EncodedNode

    data class Shortened(
        val dirName: String,
        val fullEncName: String,
    ) : EncodedNode
}

data class ConflictCopy(
    val baseNodeName: String,
    val suffix: String,
)

class XtraNameCodec(
    keys: XtraNameKeys,
    val shortenThreshold: Int = DEFAULT_SHORTEN_THRESHOLD,
) {
    private val siv: AesSiv

    init {
        require(shortenThreshold >= MIN_SHORTEN_THRESHOLD) {
            "shortenThreshold must be at least $MIN_SHORTEN_THRESHOLD"
        }
        siv = AesSiv(keys.sivKeyBytes())
    }

    fun encryptName(
        cleartextName: String,
        parentDirId: String,
    ): String {
        require(cleartextName.isNotEmpty() && '/' !in cleartextName) {
            "Entry name must be non-empty and contain no '/'"
        }
        val normalized = Normalizer.normalize(cleartextName, Normalizer.Form.NFC)
        val ciphertext = siv.encryptDeterministically(normalized.toByteArray(Charsets.UTF_8), parentDirId.toByteArray(Charsets.UTF_8))
        return BASE64_URL.encodeToString(ciphertext) + NODE_SUFFIX
    }

    fun decryptName(
        encNodeName: String,
        parentDirId: String,
    ): String {
        if (!encNodeName.endsWith(NODE_SUFFIX)) {
            throw XtraNameFormatException("Encrypted node name does not end with $NODE_SUFFIX: $encNodeName")
        }
        val body = encNodeName.removeSuffix(NODE_SUFFIX)
        val ciphertext = decodeBase64Url(body, encNodeName)
        return try {
            String(siv.decryptDeterministically(ciphertext, parentDirId.toByteArray(Charsets.UTF_8)), Charsets.UTF_8)
        } catch (e: GeneralSecurityException) {
            throw XtraNameFormatException("Failed to decrypt node name: $encNodeName", e)
        }
    }

    fun encryptDirIdNode(dirId: String): ByteArray =
        siv.encryptDeterministically(dirId.toByteArray(Charsets.UTF_8), DIR_NODE_AD)

    fun decryptDirIdNode(bytes: ByteArray): String =
        decryptDirId(bytes, DIR_NODE_AD, DIR_FILE)

    fun encryptDirIdBackup(dirId: String): ByteArray =
        siv.encryptDeterministically(dirId.toByteArray(Charsets.UTF_8), DIR_BACKUP_AD)

    fun decryptDirIdBackup(bytes: ByteArray): String =
        decryptDirId(bytes, DIR_BACKUP_AD, DIR_ID_BACKUP_FILE)

    fun bucketPath(dirId: String): String {
        val encrypted = siv.encryptDeterministically(dirId.toByteArray(Charsets.UTF_8), EMPTY_AD)
        val digest = MessageDigest.getInstance("SHA-1").digest(encrypted)
        val encoded = encodeBase32NoPad(digest)
        return "$DATA_DIR/${encoded.substring(0, 2)}/${encoded.substring(2)}"
    }

    fun encodeNode(encNameWithSuffix: String): EncodedNode {
        if (encNameWithSuffix.length <= shortenThreshold) {
            return EncodedNode.Normal(encNameWithSuffix)
        }
        val digest = MessageDigest.getInstance("SHA-1").digest(encNameWithSuffix.toByteArray(Charsets.UTF_8))
        val shortName = BASE64_URL.encodeToString(digest) + SHORT_SUFFIX
        return EncodedNode.Shortened(dirName = shortName, fullEncName = encNameWithSuffix)
    }

    fun validateShortName(
        shortDirName: String,
        fullEncName: String,
    ) {
        if (!shortDirName.endsWith(SHORT_SUFFIX)) {
            throw XtraNameFormatException("Shortened node name does not end with $SHORT_SUFFIX: $shortDirName")
        }
        val expected = encodeNode(fullEncName)
        if (expected !is EncodedNode.Shortened || expected.dirName != shortDirName) {
            throw XtraNameFormatException("Invalid $NAME_FILE for shortened node $shortDirName")
        }
    }

    fun parseConflictCopy(nodeName: String): ConflictCopy? {
        val match = CONFLICT_COPY_REGEX.matchEntire(nodeName) ?: return null
        val base = match.groupValues[1]
        val suffix = match.groupValues[2]
        val ext = match.groupValues[3]
        return ConflictCopy(baseNodeName = base + ext, suffix = suffix)
    }

    private fun decryptDirId(
        bytes: ByteArray,
        aad: ByteArray,
        label: String,
    ): String {
        if (bytes.isEmpty()) {
            throw XtraNameFormatException("Empty $label payload")
        }
        return try {
            String(siv.decryptDeterministically(bytes, aad), Charsets.UTF_8)
        } catch (e: GeneralSecurityException) {
            throw XtraNameFormatException("Corrupted $label payload", e)
        }
    }

    private fun decodeBase64Url(
        encoded: String,
        rawName: String,
    ): ByteArray {
        if (encoded.isEmpty()) {
            throw XtraNameFormatException("Empty encrypted node name: $rawName")
        }
        return try {
            Base64.getUrlDecoder().decode(encoded)
        } catch (e: IllegalArgumentException) {
            throw XtraNameFormatException("Invalid base64url node name: $rawName", e)
        }
    }

    companion object {
        const val ROOT_DIR_ID = ""
        const val DATA_DIR = "d"
        const val NODE_SUFFIX = ".c9r"
        const val SHORT_SUFFIX = ".c9s"
        const val DIR_FILE = "dir.c9r"
        const val DIR_ID_BACKUP_FILE = "dirid.c9r"
        const val CONTENTS_FILE = "contents.c9r"
        const val NAME_FILE = "name.c9s"
        const val DEFAULT_SHORTEN_THRESHOLD = 220
        private const val MIN_SHORTEN_THRESHOLD = 32
        private val EMPTY_AD = ByteArray(0)
        private val DIR_NODE_AD = "unidrive-xtra-names dir-node v1".toByteArray(Charsets.US_ASCII)
        private val DIR_BACKUP_AD = "unidrive-xtra-names dir-backup v1".toByteArray(Charsets.US_ASCII)
        private val BASE64_URL = Base64.getUrlEncoder().withoutPadding()
        private val CONFLICT_COPY_REGEX = Regex("""^(.+)( \(\d+\))(\.c9[rs])$""")
        private const val BASE32_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"

        internal fun encodeBase32NoPad(bytes: ByteArray): String {
            val out = StringBuilder((bytes.size * 8 + 4) / 5)
            var buffer = 0
            var bitsLeft = 0
            for (b in bytes) {
                buffer = (buffer shl 8) or (b.toInt() and 0xFF)
                bitsLeft += 8
                while (bitsLeft >= 5) {
                    out.append(BASE32_ALPHABET[(buffer ushr (bitsLeft - 5)) and 0x1F])
                    bitsLeft -= 5
                }
            }
            if (bitsLeft > 0) {
                out.append(BASE32_ALPHABET[(buffer shl (5 - bitsLeft)) and 0x1F])
            }
            return out.toString()
        }
    }
}
