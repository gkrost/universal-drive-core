package org.krost.unidrive.xtra

import org.krost.unidrive.io.OwnerOnlyAtomicWrite
import org.krost.unidrive.io.VaultEnvelope
import java.nio.file.Files
import java.nio.file.Path
import kage.crypto.x25519.X25519Identity

/**
 * The X25519 identity of the age-v1 algorithm ([AgeV1Strategy]), one per installation, beside the RSA key. Same
 * versioned [VaultEnvelope] as the RSA key file and the credential vault, under its own magic (`UD-XTAGE`):
 * AES-256-GCM, PBKDF2-HMAC-SHA256 with 600,000 iterations; a legacy file (salt ‖ iv ‖ ciphertext, no magic) is still
 * read and rewritten by the next write. The stored bytes are the identity's `AGE-SECRET-KEY-1` encoding, which the
 * standard `age` tool accepts as-is.
 */
class XtraAgeKeyStore(
    private val keyPath: Path,
) {
    val path: Path
        get() = keyPath

    fun exists(): Boolean = Files.exists(keyPath)

    /**
     * A fresh identity under [passphrase], never over an existing key file; a create-new, so of two racing generates
     * one lands.
     */
    fun generate(passphrase: CharArray) {
        require(passphrase.size >= XtraKeyManager.MIN_PASSPHRASE_LENGTH) {
            "Passphrase must be at least ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} characters"
        }
        val identity = X25519Identity.Companion.new()
        writeKeyFile(passphrase, identity.encodeToString(), createNew = true)
    }

    fun opens(passphrase: CharArray): Boolean = runCatching { load(passphrase) }.isSuccess

    fun load(passphrase: CharArray): X25519Identity {
        val parsed = VaultEnvelope.XTRA_AGE.parse(Files.readAllBytes(keyPath))
        val encoded = String(VaultEnvelope.XTRA_AGE.open(parsed, VaultEnvelope.XTRA_AGE.key(passphrase, parsed)))
        return X25519Identity.Companion.decode(encoded)
    }

    fun exportIdentity(passphrase: CharArray): String = load(passphrase).encodeToString()

    /** Re-wraps the same identity under [newPassphrase]; load and write are one step under the imports' lock, so a concurrent import is not overwritten. */
    fun changePassphrase(currentPassphrase: CharArray, newPassphrase: CharArray) {
        require(newPassphrase.size >= XtraKeyManager.MIN_PASSPHRASE_LENGTH) {
            "Passphrase must be at least ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} characters"
        }
        withKeyFileLock(keyPath) { writeKeyFile(newPassphrase, load(currentPassphrase).encodeToString()) }
    }

    fun probeIdentity(encoded: String) {
        X25519Identity.Companion.decode(encoded)
    }

    fun importIdentity(
        encoded: String,
        passphrase: CharArray,
        force: Boolean = false,
    ) {
        // The decode needs no passphrase, so a wrong file fails here with the identity untouched.
        X25519Identity.Companion.decode(encoded)
        // The floor applies before the backup: a short passphrase must leave the existing identity and write no .bak.
        require(passphrase.size >= XtraKeyManager.MIN_PASSPHRASE_LENGTH) {
            "Passphrase must be at least ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} characters"
        }
        // Check, backup and install are one step; without an existing identity the install is a create-new.
        withKeyFileLock(keyPath) {
            val replaced = exists()
            // The identity file is the only copy of what decrypts the account's content: a mistyped --input or another
            // machine's older identity would make every file already encrypted undecryptable.
            check(force || !replaced) { "An identity already exists at $keyPath; import with --force to replace it, after an export of it is safe" }
            if (replaced) {
                retireKeyFile(keyPath)
            }
            writeKeyFile(passphrase, encoded, createNew = !replaced)
        }
    }

    private fun writeKeyFile(
        passphrase: CharArray,
        encodedIdentity: String,
        createNew: Boolean = false,
    ) {
        val sealed = VaultEnvelope.XTRA_AGE.seal(passphrase, encodedIdentity.toByteArray())
        val blob = sealed.blob
        Files.createDirectories(keyPath.parent)
        // The key file is the only copy of what decrypts the content: the new bytes replace the old only once
        // they decrypt back.
        val verify = { tmp: Path ->
            val onDisk = Files.readAllBytes(tmp)
            check(onDisk.contentEquals(blob)) { "The new key file is truncated; the old one was kept." }
            check(VaultEnvelope.XTRA_AGE.open(VaultEnvelope.XTRA_AGE.parse(onDisk), sealed.key).decodeToString() == encodedIdentity) {
                "The new key file is not what was written or does not decrypt; the old one was kept."
            }
        }
        if (createNew) createKeyFileExclusively(keyPath, blob, verify) else OwnerOnlyAtomicWrite.replace(keyPath, blob, verify = verify)
    }
}
