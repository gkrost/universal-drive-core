package org.krost.unidrive.auth

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.security.GeneralSecurityException
import java.security.SecureRandom
import java.util.Base64
import javax.crypto.Cipher
import javax.crypto.Mac
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec
import org.krost.unidrive.FrozenNames

/**
 * A random 256-bit secret kept in the vault, and whether sealing is on; the AES-256 key is HKDF-SHA256 over it. With
 * [enabled] false the key stays, so earlier sealed files can be read and rewritten platform-only.
 */
public class CredentialSealKey(secret: ByteArray, public val enabled: Boolean) {
    init {
        require(secret.size == SECRET_BYTES) { "a credential seal secret is $SECRET_BYTES bytes" }
    }

    internal val dataKey: SecretKeySpec = SecretKeySpec(hkdfSha256(secret, INFO, SECRET_BYTES), "AES")

    companion object {
        const val SECRET_BYTES = 32
        private val INFO = FrozenNames.CREDENTIAL_SEAL_HKDF_INFO.toByteArray(StandardCharsets.UTF_8)

        fun generateSecret(): ByteArray = ByteArray(SECRET_BYTES).also { SecureRandom().nextBytes(it) }

        // RFC 5869 with an all-zero salt (the input is already a uniform key). Hand-rolled because javax.crypto.KDF is not on
        // every runtime this module serves.
        private fun hkdfSha256(ikm: ByteArray, info: ByteArray, length: Int): ByteArray {
            val mac = Mac.getInstance("HmacSHA256")
            mac.init(SecretKeySpec(ByteArray(mac.macLength), "HmacSHA256"))
            val prk = mac.doFinal(ikm)
            mac.init(SecretKeySpec(prk, "HmacSHA256"))
            val out = ByteArray(length)
            var previous = ByteArray(0)
            var offset = 0
            var counter = 1
            while (offset < length) {
                mac.update(previous)
                mac.update(info)
                mac.update(counter.toByte())
                previous = mac.doFinal()
                val n = minOf(previous.size, length - offset)
                System.arraycopy(previous, 0, out, offset, n)
                offset += n
                counter++
            }
            prk.fill(0)
            return out
        }
    }
}

/**
 * Process-wide seal state: the key (installed when the vault is read, removed by `vault.lock`) and the locked policy.
 * Without a key sealed files refuse to open.
 */
public object CredentialSeal {
    /** One immutable snapshot: a writer decides from one read, so a concurrent lock never surfaces half-applied. */
    public data class Snapshot(
        public val key: CredentialSealKey? = null,
        public val keyRequired: Boolean = false,
    )

    @Volatile private var state: Snapshot = Snapshot()

    public fun snapshot(): Snapshot = state

    public fun current(): CredentialSealKey? = state.key

    /** Sealing is on but this process holds no key: credential writes are refused. */
    public fun keyRequired(): Boolean = state.keyRequired

    /** Key and policy as one transition. */
    public fun publish(
        key: CredentialSealKey?,
        keyRequired: Boolean,
    ) {
        state = Snapshot(key, keyRequired)
    }

    /** Sets the key alone. A lock or unlock transition must use [publish], so no no-key, no-requirement state is observable. */
    public fun install(sealKey: CredentialSealKey?) {
        state = Snapshot(sealKey, state.keyRequired)
    }

    public fun clear() {
        state = Snapshot()
    }
}

/**
 * AES-256-GCM with the vault-held key INSIDE the platform protector ([inner]), so neither a platform lookup nor the
 * vault alone yields the secret. On disk: `unidrive-keyed-v1:` + the platform's reference, payload
 * base64(iv ‖ ciphertext ‖ tag). The marker lets a locked process see a sealed file without asking the platform store;
 * the GCM associated data is marker and credential id, so a value does not open under another file's name.
 * - Without a key, a sealed value is a [CredentialProtectionException] naming the file, never "signed out", and a write
 *   over a sealed file is refused, so a locked process never downgrades it.
 * - Migration rides [CredentialStore]'s rewrite of a value with [CredentialData.protected] false: sealing on re-seals a
 *   platform-only or plaintext value; sealing off with a known key rewrites a sealed one platform-only. The store then
 *   discards the prior platform item, so no unsealed copy stays.
 */
public class KeyedCredentialProtector(
    private val inner: CredentialProtector,
    // One read per decision: key and policy come from the same snapshot.
    private val sealState: () -> CredentialSeal.Snapshot = CredentialSeal::snapshot,
) : CredentialProtector {
    override fun protect(id: String, plaintext: String): String {
        val state = sealState()
        val key = state.key
        if (key == null) {
            if (isSealedOnDisk(id)) throw CredentialLockedException(lockedMessage(id))
            if (state.keyRequired) throw CredentialLockedException(sealingLockedMessage(id))
            return inner.protect(id, plaintext)
        }
        if (!key.enabled) return inner.protect(id, plaintext)
        return PREFIX + inner.protect(id, seal(key, id, plaintext))
    }

    /**
     * [protect] for a sign-in: fresh credentials may replace a sealed file that cannot be opened. The locked policy still
     * applies: a daemon's sign-in handlers stay registered after `vault.lock`, and writing there would land the
     * credentials platform-only while sealing is on.
     */
    internal fun protectReplacingSealed(
        id: String,
        plaintext: String,
    ): String {
        val state = sealState()
        val key = state.key
        if (key == null) {
            if (state.keyRequired) throw CredentialLockedException(sealingLockedMessage(id))
            return inner.protect(id, plaintext)
        }
        return if (key.enabled) PREFIX + inner.protect(id, seal(key, id, plaintext)) else inner.protect(id, plaintext)
    }

    override fun decode(id: String, stored: String): CredentialData {
        val key = sealState().key
        if (!stored.startsWith(PREFIX)) {
            val platform = inner.decode(id, stored)
            // Sealing on: an unsealed value reads as unprotected, so it is re-sealed.
            return if (key?.enabled == true) CredentialData(platform.plaintext, false) else platform
        }
        // Refuse before the platform store is asked (no Keychain prompt for a value that cannot open).
        if (key == null) throw CredentialLockedException(lockedMessage(id))
        val platform = inner.decode(id, stored.removePrefix(PREFIX))
        // Sealing off: a sealed value reads as unprotected, so it is rewritten platform-only.
        return CredentialData(open(key, id, platform.plaintext), platform.protected && key.enabled)
    }

    /**
     * The vault seal over the owner-only file, for a refresh the platform store refused; null without an enabled key. The
     * next read that finds the store moves it there.
     */
    internal fun sealOverFile(
        id: String,
        plaintext: String,
    ): String? = sealState().key?.takeIf { it.enabled }?.let { PREFIX + seal(it, id, plaintext) }

    override fun delete(id: String) = inner.delete(id)

    // The prior item is discarded with or without the key.
    override fun discard(id: String, reference: String) = inner.discard(id, reference.removePrefix(PREFIX))

    private fun seal(key: CredentialSealKey, id: String, plaintext: String): String {
        val iv = ByteArray(IV_BYTES).also { SecureRandom().nextBytes(it) }
        val cipher = Cipher.getInstance(TRANSFORMATION)
        cipher.init(Cipher.ENCRYPT_MODE, key.dataKey, GCMParameterSpec(TAG_BITS, iv))
        cipher.updateAAD(aad(id))
        val sealed = cipher.doFinal(plaintext.toByteArray(StandardCharsets.UTF_8))
        return Base64.getEncoder().encodeToString(iv + sealed)
    }

    private fun open(key: CredentialSealKey, id: String, sealed: String): String {
        val blob =
            runCatching { Base64.getDecoder().decode(sealed) }
                .getOrNull()
                ?.takeIf { it.size >= IV_BYTES + TAG_BITS / 8 }
                ?: throw CredentialProtectionException("$id holds an invalid or truncated sealed credential")
        return try {
            val cipher = Cipher.getInstance(TRANSFORMATION)
            cipher.init(Cipher.DECRYPT_MODE, key.dataKey, GCMParameterSpec(TAG_BITS, blob, 0, IV_BYTES))
            cipher.updateAAD(aad(id))
            String(cipher.doFinal(blob, IV_BYTES, blob.size - IV_BYTES), StandardCharsets.UTF_8)
        } catch (e: GeneralSecurityException) {
            throw CredentialProtectionException("$id does not open under the vault's credential seal key (wrong key or damaged file)", e)
        }
    }

    // A non-path id has no file to check.
    private fun isSealedOnDisk(id: String): Boolean = runCatching { isSealed(Path.of(id)) }.getOrDefault(false)

    private fun aad(id: String): ByteArray = (PREFIX + id).toByteArray(StandardCharsets.UTF_8)

    private fun sealingLockedMessage(id: String): String =
        "sealing is on but the vault is locked; $id is not written until the vault is unlocked (vault.unlock)"

    private fun lockedMessage(id: String): String = "$id is sealed under the vault key; unlock the vault first (vault.unlock)"

    companion object {
        const val PREFIX = FrozenNames.CREDENTIAL_PREFIX_KEYED

        /** False also when [file] is missing or unreadable. */
        fun isSealed(file: Path): Boolean =
            runCatching {
                Files.newBufferedReader(file).use { reader ->
                    val head = CharArray(PREFIX.length)
                    reader.read(head) == PREFIX.length && String(head) == PREFIX
                }
            }.getOrDefault(false)

        private const val TRANSFORMATION = "AES/GCM/NoPadding"
        private const val IV_BYTES = 12
        private const val TAG_BITS = 128
    }
}
