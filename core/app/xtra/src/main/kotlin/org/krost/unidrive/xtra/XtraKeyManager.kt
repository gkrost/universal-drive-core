package org.krost.unidrive.xtra

import org.krost.unidrive.io.OwnerOnlyAtomicWrite
import org.krost.unidrive.io.VaultEnvelope
import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyFactory
import java.security.KeyPairGenerator
import java.security.SecureRandom
import java.security.interfaces.RSAPrivateCrtKey
import java.security.spec.PKCS8EncodedKeySpec
import java.security.spec.RSAPublicKeySpec
import javax.crypto.Cipher
import javax.crypto.spec.OAEPParameterSpec
import javax.crypto.spec.PSource

/**
 * The RSA-2048 key pair of the X-tra layer (`xtra_encryption`), one per installation beside the credential vault.
 * Key file: the versioned [VaultEnvelope] of the credential `Vault` under its own magic (`UD-XTRSA`), PBKDF2-HMAC-SHA256
 * with 600,000 iterations over AES-256-GCM(PKCS#8 private key); a file without the magic is the legacy
 * `salt ‖ iv ‖ ciphertext`, still read and rewritten as v1 by the next write. The public key is derived from the
 * private CRT key at load time. Per-file keys are wrapped with RSA-OAEP (SHA-256), so the pair exports to a second
 * machine (`unidrive xtra export-key` / `import-key`) and one leaked file key exposes only its file.
 */
class XtraKeyManager(private val keyPath: Path) {
    companion object {
        private const val RSA_KEY_SIZE = 2048

        const val MIN_PASSPHRASE_LENGTH = 8

        // The legacy layout is the shortest: salt (16) + iv (12) + GCM tag (16).
        private const val MIN_KEY_FILE_BYTES = 16 + 12 + 16
    }

    private var privateKey: java.security.PrivateKey? = null
    private var publicKey: java.security.PublicKey? = null

    /** The key file's bytes the loaded key came from: a change re-wraps the key only over the same file. */
    private var loadedFile: ByteArray? = null

    val isLoaded: Boolean
        get() = privateKey != null && publicKey != null

    fun exists(): Boolean = Files.exists(keyPath)

    /**
     * A fresh key pair under [passphrase], never over an existing key file; a create-new, so of two racing generates
     * one lands.
     */
    fun generate(passphrase: CharArray) {
        require(passphrase.size >= MIN_PASSPHRASE_LENGTH) { "Passphrase must be at least $MIN_PASSPHRASE_LENGTH characters" }
        check(!exists()) { "X-tra key file already exists, refusing to replace it: $keyPath" }
        val keyGen = KeyPairGenerator.getInstance("RSA")
        keyGen.initialize(RSA_KEY_SIZE, SecureRandom())
        val pair = keyGen.generateKeyPair()

        loadedFile = writeKeyFile(passphrase, pair.private.encoded, createNew = true)
        privateKey = pair.private
        publicKey = publicOf(pair.private)
    }

    fun load(passphrase: CharArray) {
        val blob = Files.readAllBytes(keyPath)
        val parsed = VaultEnvelope.XTRA_RSA.parse(blob)
        val pkcs8Bytes = VaultEnvelope.XTRA_RSA.open(parsed, VaultEnvelope.XTRA_RSA.key(passphrase, parsed))

        val kf = KeyFactory.getInstance("RSA")
        val priv =
            try {
                kf.generatePrivate(PKCS8EncodedKeySpec(pkcs8Bytes))
            } finally {
                pkcs8Bytes.fill(0)
            }
        privateKey = priv
        publicKey = publicOf(priv)
        loadedFile = blob
    }

    /** Re-encrypts the loaded key under [newPassphrase], refused if the file changed since the load (an import landed). */
    fun changePassphrase(newPassphrase: CharArray) {
        val priv = checkNotNull(privateKey) { "Key not loaded — call load() first" }
        require(newPassphrase.size >= MIN_PASSPHRASE_LENGTH) { "Passphrase must be at least $MIN_PASSPHRASE_LENGTH characters" }
        withKeyFileLock(keyPath) {
            check(Files.readAllBytes(keyPath).contentEquals(loadedFile)) { keyFileChangedSinceLoad(keyPath) }
            loadedFile = writeKeyFile(newPassphrase, priv.encoded)
        }
    }

    fun wrapKey(fileKey: ByteArray): ByteArray {
        val pub = checkNotNull(publicKey) { "Key not loaded" }
        val cipher = Cipher.getInstance("RSA/ECB/OAEPWithSHA-256AndMGF1Padding")
        cipher.init(Cipher.ENCRYPT_MODE, pub, oaepSpec())
        return cipher.doFinal(fileKey)
    }

    fun unwrapKey(wrapped: ByteArray): ByteArray {
        val priv = checkNotNull(privateKey) { "Key not loaded" }
        val cipher = Cipher.getInstance("RSA/ECB/OAEPWithSHA-256AndMGF1Padding")
        cipher.init(Cipher.DECRYPT_MODE, priv, oaepSpec())
        return cipher.doFinal(wrapped)
    }

    fun exportKey(): ByteArray = Files.readAllBytes(keyPath)

    fun importKey(
        data: ByteArray,
        force: Boolean = false,
    ) {
        // The key file is the only copy of what decrypts the account's content: never truncated in place, and an import
        // never silently replaces one (a mistyped --input or another machine's older key would make every file already
        // encrypted undecryptable). Check, backup and install are one step; without an existing key it is a create-new.
        withKeyFileLock(keyPath) {
            val replaced = exists()
            check(force || !replaced) { "A key already exists at $keyPath; import with --force to replace it, after an export of it is safe" }
            // Parseability needs a passphrase the import lacks, so only the length floor is checked here; the command
            // loads the imported bytes from a temp path first, and a wrong file fails that load.
            require(data.size >= MIN_KEY_FILE_BYTES) { "The imported bytes are not an X-tra key file (too short)" }
            if (!replaced) {
                createKeyFileExclusively(keyPath, data) {}
                return@withKeyFileLock
            }
            // Keeps the retired key so its files stay decryptable if the import was the wrong one.
            retireKeyFile(keyPath)
            OwnerOnlyAtomicWrite.replace(keyPath, data)
        }
    }

    private fun publicOf(priv: java.security.PrivateKey): java.security.PublicKey {
        val rsaPriv = priv as RSAPrivateCrtKey
        return KeyFactory.getInstance("RSA").generatePublic(RSAPublicKeySpec(rsaPriv.modulus, rsaPriv.publicExponent))
    }

    private fun writeKeyFile(passphrase: CharArray, pkcs8Bytes: ByteArray, createNew: Boolean = false): ByteArray {
        val sealed = VaultEnvelope.XTRA_RSA.seal(passphrase, pkcs8Bytes)
        val blob = sealed.blob
        Files.createDirectories(keyPath.parent)
        // The key file is the only copy of what decrypts the content: the new bytes replace the old only once
        // they decrypt back.
        val verify = { tmp: Path ->
            val onDisk = Files.readAllBytes(tmp)
            check(onDisk.contentEquals(blob)) { "The new key file is truncated; the old one was kept." }
            val verified = VaultEnvelope.XTRA_RSA.open(VaultEnvelope.XTRA_RSA.parse(onDisk), sealed.key)
            try {
                check(verified.contentEquals(pkcs8Bytes)) {
                    "The new key file is not what was written or does not decrypt; the old one was kept."
                }
            } finally {
                verified.fill(0)
            }
        }
        if (createNew) createKeyFileExclusively(keyPath, blob, verify) else OwnerOnlyAtomicWrite.replace(keyPath, blob, verify = verify)
        return blob
    }
}

// Explicit OAEP spec: OAEPParameterSpec.DEFAULT would override the transformation's SHA-256 with SHA-1 (the spec given
// to init() wins over the JCA name), and the transformation string alone leaves MGF1 on SHA-1.
private fun oaepSpec(): OAEPParameterSpec =
    OAEPParameterSpec("SHA-256", "MGF1", java.security.spec.MGF1ParameterSpec.SHA256, PSource.PSpecified.DEFAULT)
