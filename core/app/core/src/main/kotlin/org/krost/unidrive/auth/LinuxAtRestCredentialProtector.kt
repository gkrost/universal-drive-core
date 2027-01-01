package org.krost.unidrive.auth

import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path

/**
 * Linux at-rest default for OAuth tokens and config.toml secrets: Secret Service when available, owner-only file when
 * headless/missing, and fail-closed ([CredentialUpgradeRefusedException] / [CredentialBackendUnavailableException]) when
 * locked. [SecretServiceState.OK] and [SecretServiceState.LOCKED] are cached for the process (LOCKED clears once a store
 * entry is read); absent states retry after [retryNoAfterMs].
 */
public class LinuxAtRestCredentialProtector(
    private val store: CredentialProtector = LinuxSecretServiceCredentialProtector(),
    private val retryNoAfterMs: Long = DEFAULT_RETRY_NO_AFTER_MS,
    private val clock: () -> Long = System::currentTimeMillis,
    private val probe: () -> SecretServiceState = {
        (store as? LinuxSecretServiceCredentialProtector)?.probe() ?: SecretServiceState.OK
    },
) : CredentialProtector {
    // kept: an answer kept for the process (OK, LOCKED). lastNo: the last other answer and its time, null when not asked yet.
    @Volatile private var kept: SecretServiceState? = null

    @Volatile private var lastNo: Pair<SecretServiceState, Long>? = null

    @Volatile private var told = false

    public fun state(): SecretServiceState {
        kept?.let { return it }
        lastNo?.let { (state, at) -> if (clock() - at < retryNoAfterMs) return state }
        return probe().also { if (it == SecretServiceState.OK || it == SecretServiceState.LOCKED) kept = it else lastNo = it to clock() }
    }

    public fun storeAvailable(): Boolean = state() == SecretServiceState.OK

    override fun protect(id: String, plaintext: String): String {
        when (state()) {
            SecretServiceState.OK ->
                return try {
                    store.protect(id, plaintext)
                } catch (e: CredentialProtectionException) {
                    throw refused(id, e.message ?: "the Secret Service did not take the credential", e)
                }
            SecretServiceState.LOCKED -> throw refused(id, "the user keyring is locked; unlock it and retry", null)
            else -> Unit
        }
        if (holdsStoreReference(id)) {
            throw CredentialBackendUnavailableException(
                "$id is kept in the Secret Service, which does not answer now; not replaced with a plain-text copy " +
                    "(unlock the user keyring and retry)",
            )
        }
        tellPlaintext()
        return plaintext
    }

    override fun decode(id: String, stored: String): CredentialData {
        if (stored.startsWith(LinuxSecretServiceCredentialProtector.STORED_PREFIX)) {
            // A store entry read back proves the keyring open now: a kept LOCKED is asked again at the next need.
            return store.decode(id, stored).also { if (kept == SecretServiceState.LOCKED) kept = null }
        }
        val state = state()
        return CredentialData(stored, state != SecretServiceState.OK && state != SecretServiceState.LOCKED)
    }

    // A file kept in the store always takes its entry with it, and a failure surfaces, so no secret is orphaned in the
    // keyring. Otherwise: no store, no entry to remove; a sign-out on a host without one must not fail over it.
    override fun delete(id: String) {
        if (holdsStoreReference(id) || storeAvailable()) store.delete(id)
    }

    override fun discard(id: String, reference: String) {
        if (reference.startsWith(LinuxSecretServiceCredentialProtector.STORED_PREFIX)) store.discard(id, reference)
    }

    private fun tellPlaintext() {
        if (told) return
        told = true
        log.warn(
            "No Secret Service answered: OneDrive and Dropbox tokens and config.toml secret fields are kept in owner-only " +
                "files, not encrypted. Install libsecret-tools and unlock the user keyring, or turn on `vault seal-credentials`",
        )
    }

    public companion object {
        private val log = LoggerFactory.getLogger(LinuxAtRestCredentialProtector::class.java)

        public const val DEFAULT_RETRY_NO_AFTER_MS: Long = 5 * 60 * 1000L

        public val system: LinuxAtRestCredentialProtector by lazy { LinuxAtRestCredentialProtector() }

        // A file that exists and holds no store reference stays as it is and may still be read; any other refusal is a
        // plain failure. A config.toml id is such a file too, and its caller refuses either.
        private fun refused(
            id: String,
            message: String,
            cause: CredentialProtectionException?,
        ): CredentialBackendUnavailableException =
            when {
                Files.exists(Path.of(id)) && !holdsStoreReference(id) -> CredentialUpgradeRefusedException(message, cause)
                cause is CredentialBackendUnavailableException -> cause
                else -> CredentialBackendUnavailableException(message, cause)
            }

        private val REFERENCE_HEADS =
            listOf(
                LinuxSecretServiceCredentialProtector.STORED_PREFIX,
                KeyedCredentialProtector.PREFIX + LinuxSecretServiceCredentialProtector.STORED_PREFIX,
            )

        // The credential file at [id] (the store's id is its path) holds a Secret Service reference, sealed or not. A
        // config.toml id never does: its references are per field, and a field the store cannot read is left untouched.
        internal fun holdsStoreReference(id: String): Boolean =
            runCatching {
                Files.newBufferedReader(Path.of(id)).use { reader ->
                    val head = CharArray(REFERENCE_HEADS.maxOf { it.length })
                    val n = reader.read(head)
                    n > 0 && REFERENCE_HEADS.any { String(head, 0, n).startsWith(it) }
                }
            }.getOrDefault(false)
    }
}
