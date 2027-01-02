package org.krost.unidrive.xtra

import com.google.crypto.tink.subtle.Hkdf
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.OwnerOnlyAtomicWrite
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.security.SecureRandom
import javax.crypto.Cipher
import javax.crypto.SecretKeyFactory
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.PBEKeySpec
import javax.crypto.spec.SecretKeySpec

/**
 * The symmetric master key of the `aes-gcm-sym` algorithm ([AesGcmStrategy.symmetric]), one per installation. No
 * public-key cryptography: the passphrase derives a key-encryption key (PBKDF2-HMAC-SHA256), that key seals a random
 * 256-bit master key (AES-256-GCM), and the master key wraps each per-file key (AES-256-GCM). AES-256 keeps a 128-bit
 * margin against Grover, where the RSA wrap of `aes-gcm` and the X25519 wrap of `age-v1` fall to Shor.
 *
 * Key file layout (86 bytes), all integers big-endian:
 * ```
 * offset size
 *      0    4  magic "XSYM"
 *      4    1  version 0x01
 *      5    1  kdf 0x01 = PBKDF2-HMAC-SHA256
 *      6    4  iterations (uint32; 600,000 when written, accepted in [600,000, 10,000,000])
 *     10   16  salt
 *     26   12  GCM nonce
 *     38   48  AES-256-GCM(kek, master key (32)) ‖ tag (16), associated data = bytes 0..37
 * ```
 * The associated data binds the KDF parameters, so a lowered iteration count fails the seal like a wrong passphrase;
 * the upper bound keeps a changed count from becoming a CPU burn before the seal is checked.
 *
 * Wrapped file key (the [XtraHeader] slot, 60 bytes): `nonce (12) ‖ AES-256-GCM(master key, file key (32)) ‖ tag (16)`,
 * associated data [WRAP_LABEL]. AES-GCM rather than AES-KW, so the wrap adds no second primitive; its random 96-bit
 * nonce bounds one master key to about 2^32 wraps, far above any profile's file count.
 */
class XtraSymmetricKeyStore(
    private val keyPath: Path,
) {
    private var masterKey: ByteArray? = null

    private var loadedFile: ByteArray? = null

    val path: Path
        get() = keyPath

    val isLoaded: Boolean
        get() = masterKey != null

    fun exists(): Boolean = Files.exists(keyPath)

    /**
     * A fresh random master key under [passphrase], never over an existing key file; a create-new, so of two racing
     * generates one lands and the other throws [IllegalStateException].
     */
    fun generate(passphrase: CharArray) {
        requirePassphrase(passphrase)
        check(!exists()) { "X-tra symmetric key file already exists, refusing to replace it: $keyPath" }
        val key = ByteArray(MASTER_KEY_LENGTH).also { SecureRandom().nextBytes(it) }
        loadedFile = writeKeyFile(keyPath, passphrase, key, createNew = true)
        masterKey = key
    }

    fun load(passphrase: CharArray) {
        val blob = Files.readAllBytes(keyPath)
        masterKey = openKeyFile(blob, passphrase, keyPath.toString())
        loadedFile = blob
    }

    fun opens(passphrase: CharArray): Boolean =
        runCatching { openKeyFile(Files.readAllBytes(keyPath), passphrase, keyPath.toString()).fill(0) }.isSuccess

    /** Re-seals the loaded master key under [newPassphrase]; refused if the file changed since the load (an import). */
    fun changePassphrase(newPassphrase: CharArray) {
        val key = checkNotNull(masterKey) { "Key not loaded — call load() first" }
        requirePassphrase(newPassphrase)
        withKeyFileLock(keyPath) {
            check(Files.readAllBytes(keyPath).contentEquals(loadedFile)) { keyFileChangedSinceLoad(keyPath) }
            loadedFile = writeKeyFile(keyPath, newPassphrase, key)
        }
    }

    fun wrapKey(fileKey: ByteArray): ByteArray {
        val key = checkNotNull(masterKey) { "Key not loaded" }
        val nonce = ByteArray(NONCE_LENGTH).also { SecureRandom().nextBytes(it) }
        return nonce + gcm(Cipher.ENCRYPT_MODE, key, nonce, WRAP_LABEL).doFinal(fileKey)
    }

    /** The inverse of [wrapKey]; a slot of another master key, or a changed one, fails its tag (`AEADBadTagException`). */
    fun unwrapKey(wrapped: ByteArray): ByteArray {
        val key = checkNotNull(masterKey) { "Key not loaded" }
        if (wrapped.size != WRAPPED_KEY_LENGTH) {
            throw javax.crypto.AEADBadTagException("wrapped file key has ${wrapped.size} bytes, expected $WRAPPED_KEY_LENGTH")
        }
        val nonce = wrapped.copyOfRange(0, NONCE_LENGTH)
        return gcm(Cipher.DECRYPT_MODE, key, nonce, WRAP_LABEL).doFinal(wrapped, NONCE_LENGTH, wrapped.size - NONCE_LENGTH)
    }

    fun deriveSubkey(
        label: ByteArray,
        length: Int = MASTER_KEY_LENGTH,
    ): ByteArray {
        val key = checkNotNull(masterKey) { "Key not loaded" }
        require(label.isNotEmpty()) { "HKDF label must not be empty" }
        require(length > 0) { "Subkey length must be positive" }
        return Hkdf.computeHkdf("HMACSHA256", key, null, label, length)
    }

    fun exportKey(): ByteArray = Files.readAllBytes(keyPath)

    /**
     * Installs [data] as this installation's key file; never replaces one without [force], and a forced replace keeps the
     * retired file. Only the layout is checked here; whether the passphrase opens it is the caller's probe. Check, backup
     * and install are one step; without an existing key the install is a create-new, so one of two racing imports lands.
     */
    fun importKey(
        data: ByteArray,
        force: Boolean = false,
    ) {
        require(looksLikeKeyFile(data)) { "The imported bytes are not an X-tra symmetric key file" }
        withKeyFileLock(keyPath) {
            val replaced = exists()
            check(force || !replaced) { "A key already exists at $keyPath; import with --force to replace it, after an export of it is safe" }
            if (!replaced) {
                createKeyFileExclusively(keyPath, data) {}
                return@withKeyFileLock
            }
            retireKeyFile(keyPath)
            OwnerOnlyAtomicWrite.replace(keyPath, data)
        }
    }

    companion object {
        const val WRAPPED_KEY_LENGTH = 12 + 32 + 16

        const val KEY_FILE_LENGTH = 86

        /** The associated data of every file-key wrap: a wrap is never confused with another use of the master key. */
        val WRAP_LABEL: ByteArray = FrozenNames.XTRA_SYM_WRAP_LABEL.toByteArray(Charsets.US_ASCII)
    }
}

private val MAGIC = "XSYM".toByteArray(Charsets.US_ASCII)
private const val VERSION: Byte = 1
private const val KDF_PBKDF2_SHA256: Byte = 1
private const val ITERATIONS = 600_000
private const val MAX_ITERATIONS = 10_000_000
private const val SALT_LENGTH = 16
private const val NONCE_LENGTH = 12
private const val MASTER_KEY_LENGTH = 32
private const val TAG_BITS = 128
private const val AAD_LENGTH = 4 + 1 + 1 + 4 + SALT_LENGTH + NONCE_LENGTH

private fun requirePassphrase(passphrase: CharArray) =
    require(passphrase.size >= XtraKeyManager.MIN_PASSPHRASE_LENGTH) {
        "Passphrase must be at least ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} characters"
    }

private fun looksLikeKeyFile(blob: ByteArray): Boolean =
    blob.size == XtraSymmetricKeyStore.KEY_FILE_LENGTH &&
        blob.copyOfRange(0, 4).contentEquals(MAGIC) &&
        blob[4] == VERSION &&
        blob[5] == KDF_PBKDF2_SHA256

private fun sealKeyFile(
    passphrase: CharArray,
    masterKey: ByteArray,
): ByteArray {
    val salt = ByteArray(SALT_LENGTH).also { SecureRandom().nextBytes(it) }
    val nonce = ByteArray(NONCE_LENGTH).also { SecureRandom().nextBytes(it) }
    val aad =
        ByteBuffer.allocate(AAD_LENGTH).put(MAGIC).put(VERSION).put(KDF_PBKDF2_SHA256).putInt(ITERATIONS)
            .put(salt).put(nonce).array()
    val kek = deriveKek(passphrase, salt, ITERATIONS)
    try {
        return aad + gcm(Cipher.ENCRYPT_MODE, kek, nonce, aad).doFinal(masterKey)
    } finally {
        kek.fill(0)
    }
}

private fun openKeyFile(
    blob: ByteArray,
    passphrase: CharArray,
    name: String,
): ByteArray {
    check(looksLikeKeyFile(blob)) { "X-tra symmetric key file is corrupted or not one: $name" }
    val iterations = ByteBuffer.wrap(blob, 6, 4).int
    check(iterations in ITERATIONS..MAX_ITERATIONS) { "X-tra symmetric key file names an iteration count out of range: $name" }
    val salt = blob.copyOfRange(10, 10 + SALT_LENGTH)
    val nonce = blob.copyOfRange(26, 26 + NONCE_LENGTH)
    val aad = blob.copyOfRange(0, AAD_LENGTH)
    val kek = deriveKek(passphrase, salt, iterations)
    try {
        return gcm(Cipher.DECRYPT_MODE, kek, nonce, aad).doFinal(blob, AAD_LENGTH, blob.size - AAD_LENGTH)
    } finally {
        kek.fill(0)
    }
}

// The key file is the only copy of what decrypts the content: the new bytes replace the old only once they open back.
private fun writeKeyFile(
    keyPath: Path,
    passphrase: CharArray,
    masterKey: ByteArray,
    createNew: Boolean = false,
): ByteArray {
    val blob = sealKeyFile(passphrase, masterKey)
    Files.createDirectories(keyPath.parent)
    val verify = { tmp: Path ->
        val verified = openKeyFile(Files.readAllBytes(tmp), passphrase, tmp.toString())
        try {
            check(verified.contentEquals(masterKey)) { "The new key file is not what was written; the old one was kept." }
        } finally {
            verified.fill(0)
        }
    }
    if (createNew) createKeyFileExclusively(keyPath, blob, verify) else OwnerOnlyAtomicWrite.replace(keyPath, blob, verify = verify)
    return blob
}

private fun deriveKek(
    passphrase: CharArray,
    salt: ByteArray,
    iterations: Int,
): ByteArray {
    val spec = PBEKeySpec(passphrase, salt, iterations, MASTER_KEY_LENGTH * 8)
    try {
        return SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(spec).encoded
    } finally {
        spec.clearPassword()
    }
}

private fun gcm(
    mode: Int,
    key: ByteArray,
    nonce: ByteArray,
    aad: ByteArray,
): Cipher =
    Cipher.getInstance("AES/GCM/NoPadding").also {
        it.init(mode, SecretKeySpec(key, "AES"), GCMParameterSpec(TAG_BITS, nonce))
        it.updateAAD(aad)
    }
