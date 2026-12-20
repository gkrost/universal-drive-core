package org.krost.unidrive.xtra

import com.google.crypto.tink.InsecureSecretKeyAccess
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.TinkProtoKeysetFormat
import com.google.crypto.tink.streamingaead.AesGcmHkdfStreamingParameters
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import org.krost.unidrive.io.OwnerOnlyAtomicWrite
import org.krost.unidrive.io.VaultEnvelope
import java.nio.file.Files
import java.nio.file.Path

/**
 * The Tink keyset of the tink-aes-gcm strategy, one per installation. Same versioned [VaultEnvelope] as every X-tra key
 * file, under its own magic (`UD-XTTNK`): AES-256-GCM(keyset), PBKDF2-HMAC-SHA256 with 600,000 iterations (a legacy
 * salt ‖ iv ‖ ciphertext file is still read), atomic owner-only write with verify-before-replace. The stored bytes are
 * Tink's serialized keyset (raw protobuf, ~131 bytes for the strategy's parameters), readable only with Tink code:
 * the strategy's documented tradeoff against the age-v1 identity that the standard `age` tool opens.
 */
class XtraTinkKeyStore(
    private val keyPath: Path,
) {
    val path: Path
        get() = keyPath

    fun exists(): Boolean = Files.exists(keyPath)

    // Never over an existing keyset: a replacement would turn every file it sealed into one sealed by another keyset.
    // A create-new, so of two racing generates one lands.
    fun generate(passphrase: CharArray) {
        require(passphrase.size >= XtraKeyManager.MIN_PASSPHRASE_LENGTH) {
            "Passphrase must be at least ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} characters"
        }
        check(!exists()) { "X-tra Tink key file already exists, refusing to replace it: $keyPath" }
        val handle = KeysetHandle.generateNew(PARAMETERS, RegistryConfiguration.get())
        val serialized = TinkProtoKeysetFormat.serializeKeyset(handle, InsecureSecretKeyAccess.get(), RegistryConfiguration.get())
        try {
            writeKeyFile(passphrase, serialized, createNew = true)
        } finally {
            serialized.fill(0)
        }
    }

    fun opens(passphrase: CharArray): Boolean = runCatching { load(passphrase) }.isSuccess

    fun load(passphrase: CharArray): KeysetHandle {
        val parsed = VaultEnvelope.XTRA_TINK.parse(Files.readAllBytes(keyPath))
        val serialized = VaultEnvelope.XTRA_TINK.open(parsed, VaultEnvelope.XTRA_TINK.key(passphrase, parsed))
        try {
            return TinkProtoKeysetFormat.parseKeyset(serialized, InsecureSecretKeyAccess.get(), RegistryConfiguration.get())
        } finally {
            serialized.fill(0)
        }
    }

    /**
     * Re-wraps the same keyset under [newPassphrase] (all X-tra key files share one passphrase, so this is the Tink
     * file's share of a rotation). Load and write are one step under the imports' lock.
     */
    fun changePassphrase(
        currentPassphrase: CharArray,
        newPassphrase: CharArray,
    ) {
        require(newPassphrase.size >= XtraKeyManager.MIN_PASSPHRASE_LENGTH) {
            "Passphrase must be at least ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} characters"
        }
        withKeyFileLock(keyPath) {
            val serialized = TinkProtoKeysetFormat.serializeKeyset(load(currentPassphrase), InsecureSecretKeyAccess.get(), RegistryConfiguration.get())
            try {
                writeKeyFile(newPassphrase, serialized)
            } finally {
                serialized.fill(0)
            }
        }
    }

    private fun writeKeyFile(
        passphrase: CharArray,
        serializedKeyset: ByteArray,
        createNew: Boolean = false,
    ) {
        val sealed = VaultEnvelope.XTRA_TINK.seal(passphrase, serializedKeyset)
        val blob = sealed.blob
        Files.createDirectories(keyPath.parent)
        // The key file is the only copy of what decrypts the content: the new bytes replace the old only once
        // they decrypt back.
        val verify = { tmp: Path ->
            val onDisk = Files.readAllBytes(tmp)
            check(onDisk.contentEquals(blob)) { "The new key file is truncated; the old one was kept." }
            val verified = VaultEnvelope.XTRA_TINK.open(VaultEnvelope.XTRA_TINK.parse(onDisk), sealed.key)
            try {
                check(verified.contentEquals(serializedKeyset)) {
                    "The new key file is not what was written or does not decrypt; the old one was kept."
                }
            } finally {
                verified.fill(0)
            }
        }
        if (createNew) createKeyFileExclusively(keyPath, blob, verify) else OwnerOnlyAtomicWrite.replace(keyPath, blob, verify = verify)
    }

    companion object {
        // Registering when the class loads (not in generate) lets a later process, the daemon after setup, load, list
        // and decrypt: Tink resolves keyset parameters and primitives through its registry.
        init {
            StreamingAeadConfig.register()
        }

        /** 256-bit content keys, SHA-256 HKDF, 64 KiB ciphertext segments — the strategy's size math assumes these. */
        val PARAMETERS: AesGcmHkdfStreamingParameters = AesGcmHkdfStreamingParameters.builder()
            .setKeySizeBytes(32)
            .setDerivedAesGcmKeySizeBytes(32)
            .setHkdfHashType(AesGcmHkdfStreamingParameters.HashType.SHA256)
            .setCiphertextSegmentSizeBytes(64 * 1024)
            .build()
    }
}
