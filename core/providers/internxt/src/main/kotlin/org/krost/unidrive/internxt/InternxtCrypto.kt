package org.krost.unidrive.internxt

import java.nio.CharBuffer
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.Base64
import java.util.HexFormat
import javax.crypto.Cipher
import javax.crypto.SecretKeyFactory
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.IvParameterSpec
import javax.crypto.spec.PBEKeySpec
import javax.crypto.spec.SecretKeySpec

open class InternxtCrypto {
    companion object {
        private const val PBKDF2_ITERATIONS = 2145
        private const val SALT_SIZE = 64
        private const val IV_SIZE = 16
        private const val TAG_SIZE = 16
        private const val SALTED_HEADER_LENGTH = 16
        private const val KEY_SIZE = 32
        private const val GCM_TAG_BITS = 128
        private const val BIP39_ITERATIONS = 2048
        private const val BIP39_KEY_LENGTH = 512

                // Non-hex must fail loud, or it folds silently into garbage keys and IVs. Only 0-9, a-f, A-F count:
                // Character.digit also accepts other scripts' digits and fullwidth letters.
        fun hexToBytes(hex: String): ByteArray {
            require(hex.length % 2 == 0) { "Hex string must have an even length, got ${hex.length} characters" }
            val invalid = hex.indexOfFirst { !HexFormat.isHexDigit(it.code) }
            require(invalid < 0) { "Invalid hex character at index $invalid" }
            return HexFormat.of().parseHex(hex)
        }

                /** Basic auth of the bridge: base64("${bridgeUser}:${sha256hex(bridgeUserId)}"). */
        fun bridgeAuthHeader(
            bridgeUser: String,
            bridgeUserId: String,
        ): String {
            val digest = MessageDigest.getInstance("SHA-256")
            val hashBytes = digest.digest(bridgeUserId.toByteArray(Charsets.UTF_8))
            val hashHex = HexFormat.of().formatHex(hashBytes)
            val credentials = "$bridgeUser:$hashHex"
            val encoded = Base64.getEncoder().encodeToString(credentials.toByteArray(Charsets.UTF_8))
            return "Basic $encoded"
        }
    }

    private val random = SecureRandom()

        /** AES-256-GCM with PBKDF2-SHA512: base64(salt[64] || iv[16] || authTag[16] || ciphertext). */
        // open so a test subclass can count calls.
    open fun encryptName(
        plaintext: String,
        password: String,
        salt: ByteArray = ByteArray(SALT_SIZE).also { random.nextBytes(it) },
        iv: ByteArray = ByteArray(IV_SIZE).also { random.nextBytes(it) },
    ): String {
        val key = deriveKey(password, salt)
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, SecretKeySpec(key, "AES"), GCMParameterSpec(GCM_TAG_BITS, iv))
        val encrypted = cipher.doFinal(plaintext.toByteArray(Charsets.UTF_8))

                // GCM appends the tag; the wire format puts it before the ciphertext.
        val ciphertext = encrypted.copyOfRange(0, encrypted.size - TAG_SIZE)
        val tag = encrypted.copyOfRange(encrypted.size - TAG_SIZE, encrypted.size)

        val output = salt + iv + tag + ciphertext
        return Base64.getEncoder().encodeToString(output)
    }

        /** The reverse of [encryptName]. */
    fun decryptName(
        encdata: String,
        password: String,
    ): String {
        val data = Base64.getDecoder().decode(encdata)
        require(data.size >= SALT_SIZE + IV_SIZE + TAG_SIZE + 1) { "Encrypted data too short" }

        val salt = data.copyOfRange(0, SALT_SIZE)
        val iv = data.copyOfRange(SALT_SIZE, SALT_SIZE + IV_SIZE)
        val tag = data.copyOfRange(SALT_SIZE + IV_SIZE, SALT_SIZE + IV_SIZE + TAG_SIZE)
        val ciphertext = data.copyOfRange(SALT_SIZE + IV_SIZE + TAG_SIZE, data.size)

        val key = deriveKey(password, salt)
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.DECRYPT_MODE, SecretKeySpec(key, "AES"), GCMParameterSpec(GCM_TAG_BITS, iv))

        val input = ciphertext + tag
        val decrypted = cipher.doFinal(input)
        return String(decrypted, Charsets.UTF_8)
    }

        /** BIP39 mnemonic to 512-bit seed: PBKDF2-SHA512, salt "mnemonic", 2048 iterations. open so a test can count calls. */
    open fun mnemonicToSeed(mnemonic: String): ByteArray {
        val spec =
            PBEKeySpec(
                mnemonic.toCharArray(),
                "mnemonic".toByteArray(Charsets.UTF_8),
                BIP39_ITERATIONS,
                BIP39_KEY_LENGTH,
            )
        return SecretKeyFactory.getInstance("PBKDF2WithHmacSHA512").generateSecret(spec).encoded
    }

        /** SHA-512(seed || hex_bytes(bucketId)), first 32 bytes, as @internxt/inxt-js GenerateFileBucketKey. */
    fun deriveBucketKey(
        seed: ByteArray,
        bucketId: String,
    ): ByteArray {
        val digest = MessageDigest.getInstance("SHA-512")
        digest.update(seed)
        digest.update(hexToBytes(bucketId))
        return digest.digest().copyOfRange(0, KEY_SIZE)
    }

        /** SHA-512(bucketKey[0:32] || fileIndex), first 32 bytes. */
    fun deriveFileKey(
        bucketKey: ByteArray,
        fileIndex: ByteArray,
    ): ByteArray {
        val digest = MessageDigest.getInstance("SHA-512")
        digest.update(bucketKey.copyOfRange(0, KEY_SIZE))
        digest.update(fileIndex)
        return digest.digest().copyOfRange(0, KEY_SIZE)
    }

    fun createContentEncryptCipher(
        fileKey: ByteArray,
        iv: ByteArray,
    ): Cipher {
        val cipher = Cipher.getInstance("AES/CTR/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, SecretKeySpec(fileKey, "AES"), IvParameterSpec(iv))
        return cipher
    }

    fun createContentDecryptCipher(
        fileKey: ByteArray,
        iv: ByteArray,
    ): Cipher {
        val cipher = Cipher.getInstance("AES/CTR/NoPadding")
        cipher.init(Cipher.DECRYPT_MODE, SecretKeySpec(fileKey, "AES"), IvParameterSpec(iv))
        return cipher
    }

    // --- CryptoJS-compatible AES (OpenSSL EVP_BytesToKey, AES-256-CBC) ---

    private val SALTED_PREFIX = "Salted__".toByteArray(Charsets.US_ASCII)

        /**
     * Decrypts CryptoJS.AES.encrypt output: base64("Salted__" + 8-byte salt + ciphertext), AES-256-CBC with OpenSSL
     * EVP_BytesToKey (MD5).
     */
    fun cryptoJsDecrypt(
        base64Ciphertext: String,
        passphrase: String,
    ): String = passphrase.toCharArray().let { chars ->
        try {
            cryptoJsDecrypt(base64Ciphertext, chars)
        } finally {
            chars.fill('\u0000')
        }
    }

        /** With caller-owned password characters, no password String. The result is a String: callers consume text. */
    fun cryptoJsDecrypt(
        base64Ciphertext: String,
        passphrase: CharArray,
    ): String {
        val passphraseBytes = encodeUtf8(passphrase)
        try {
            return cryptoJsDecrypt(base64Ciphertext, passphraseBytes)
        } finally {
            passphraseBytes.fill(0)
        }
    }

    private fun cryptoJsDecrypt(
        base64Ciphertext: String,
        passphraseBytes: ByteArray,
    ): String {
        val data = Base64.getDecoder().decode(base64Ciphertext)
                // Server data: a value with nothing after prefix and salt is refused; an empty ciphertext would decrypt to "".
        require(data.size > SALTED_HEADER_LENGTH) { "Ciphertext holds nothing after the Salted__ header" }
        val prefix = data.copyOfRange(0, 8)
        require(prefix.contentEquals(SALTED_PREFIX)) { "Missing Salted__ prefix" }
        val salt = data.copyOfRange(8, 16)
        val ciphertext = data.copyOfRange(16, data.size)

        val (key, iv) = evpBytesToKey(passphraseBytes, salt)
        try {
            val cipher = Cipher.getInstance("AES/CBC/PKCS5Padding")
            cipher.init(Cipher.DECRYPT_MODE, SecretKeySpec(key, "AES"), IvParameterSpec(iv))
            val plaintext = cipher.doFinal(ciphertext)
            try {
                return String(plaintext, Charsets.UTF_8)
            } finally {
                plaintext.fill(0)
            }
        } finally {
            key.fill(0)
            iv.fill(0)
        }
    }

        /** CryptoJS.AES.encrypt compatible: base64("Salted__" + salt + ciphertext). */
    fun cryptoJsEncrypt(
        plaintext: String,
        passphrase: String,
    ): String {
        val salt = ByteArray(8).also { random.nextBytes(it) }
        val (key, iv) = evpBytesToKey(passphrase.toByteArray(Charsets.UTF_8), salt)
        val cipher = Cipher.getInstance("AES/CBC/PKCS5Padding")
        cipher.init(Cipher.ENCRYPT_MODE, SecretKeySpec(key, "AES"), IvParameterSpec(iv))
        val encrypted = cipher.doFinal(plaintext.toByteArray(Charsets.UTF_8))
        val output = SALTED_PREFIX + salt + encrypted
        return Base64.getEncoder().encodeToString(output)
    }

        // OpenSSL EVP_BytesToKey with MD5: 32-byte key and 16-byte IV.
    private fun evpBytesToKey(
        passphrase: ByteArray,
        salt: ByteArray,
    ): Pair<ByteArray, ByteArray> {
        val md5 = MessageDigest.getInstance("MD5")
        val derived = ByteArray(48) // 32 (key) + 16 (iv)
        var offset = 0
        var prev: ByteArray? = null
        while (offset < 48) {
            md5.reset()
            if (prev != null) md5.update(prev)
            md5.update(passphrase)
            md5.update(salt)
            prev = md5.digest()
            val toCopy = minOf(prev.size, 48 - offset)
            System.arraycopy(prev, 0, derived, offset, toCopy)
            offset += toCopy
        }
        return Pair(derived.copyOfRange(0, 32), derived.copyOfRange(32, 48))
    }

    // --- Internxt login password hashing ---

        /**
     * Internxt's login hash, as drive-desktop-linux: decrypt sKey with CRYPTO_KEY to the salt, PBKDF2 the password
     * (10000 iterations, 256 bits), encrypt the hex hash with CRYPTO_KEY, hex.
     */
    open fun hashPassword(
        password: String,
        sKey: String,
        cryptoKey: String,
    ): String = password.toCharArray().let { chars ->
        try {
            hashPassword(chars, sKey, cryptoKey)
        } finally {
            chars.fill('\u0000')
        }
    }

        /** The result is the API hash. */
    open fun hashPassword(
        password: CharArray,
        sKey: String,
        cryptoKey: String,
    ): String {
                // sKey: hex, to base64, decrypted with cryptoKey.
        val sKeyBytes = hexToBytes(sKey)
        val sKeyBase64 = Base64.getEncoder().encodeToString(sKeyBytes)
        val saltHex = cryptoJsDecrypt(sKeyBase64, cryptoKey)

        val salt = hexToBytes(saltHex)
        val spec = PBEKeySpec(password, salt, 10000, 256)
        val hashedBytes =
            try {
                SecretKeyFactory.getInstance("PBKDF2WithHmacSHA1").generateSecret(spec).encoded
            } finally {
                spec.clearPassword()
            }
        val hashedHex = bytesToHex(hashedBytes)
        hashedBytes.fill(0)

        val encryptedBase64 = cryptoJsEncrypt(hashedHex, cryptoKey)
        val encryptedBytes = Base64.getDecoder().decode(encryptedBase64)
        return bytesToHex(encryptedBytes)
    }

        /** The login's mnemonic is hex, CryptoJS-encrypted with the plaintext password. */
    open fun decryptMnemonic(
        encryptedMnemonicHex: String,
        password: String,
    ): String = password.toCharArray().let { chars ->
        try {
            decryptMnemonic(encryptedMnemonicHex, chars)
        } finally {
            chars.fill('\u0000')
        }
    }

        /** With caller-owned password characters. The mnemonic is a String, as the credentials store text. */
    open fun decryptMnemonic(
        encryptedMnemonicHex: String,
        password: CharArray,
    ): String {
        val bytes = hexToBytes(encryptedMnemonicHex)
        val base64 = Base64.getEncoder().encodeToString(bytes)
        return cryptoJsDecrypt(base64, password)
    }

    private fun encodeUtf8(chars: CharArray): ByteArray {
        val encoded = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(chars))
        val bytes = ByteArray(encoded.remaining())
        encoded.get(bytes)
        return bytes
    }

    // --- Hex utilities ---

    private fun hexToBytes(hex: String): ByteArray = Companion.hexToBytes(hex)

    private fun bytesToHex(bytes: ByteArray): String = HexFormat.of().formatHex(bytes)

    private fun deriveKey(
        password: String,
        salt: ByteArray,
    ): ByteArray {
        val spec = PBEKeySpec(password.toCharArray(), salt, PBKDF2_ITERATIONS, KEY_SIZE * 8)
        return SecretKeyFactory.getInstance("PBKDF2WithHmacSHA512").generateSecret(spec).encoded
    }
}
