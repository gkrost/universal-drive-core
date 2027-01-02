package org.krost.unidrive.cli

import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.InternxtPasswordClearReply
import org.krost.unidrive.ipc.InternxtPasswordSetReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.OkReply
import org.krost.unidrive.sync.GuessBackoff

/**
 * IPC handlers for `vault.unlock`, `vault.lock`, and `vault.internxt_password.*`.
 * All transitions run under a shared [transition] mutex so lock and unlock cannot interleave.
 */
internal class VaultRpcHandler(
    // Null when vault.enc does not exist; verbs answer vault_absent.
    private val vault: DaemonVault?,
    failureDelayMs: Long = FAILURE_DELAY_MS,
    delayFn: suspend (Long) -> Unit = { delay(it) },
    private val backoff: GuessBackoff = GuessBackoff(failureDelayMs, delayFn),
) {
    /** Lifecycle hooks wired after the provider tail builds the pause gate; null while waiting. */
    @Volatile var onLocked: (() -> Unit)? = null

    @Volatile var onResumed: (() -> Unit)? = null

    private val gate: VaultGate? get() = vault?.gate

    // Wrong-passphrase delay runs outside this mutex (inside backoff.oneAtATime).
    private val transition = Mutex()

    suspend fun unlockVerb(jsonRequest: String): String {
        val body = jsonRequest.asJsonObjectOrNull()
        val element = body?.get("passphrase") ?: return MISSING_PASSPHRASE
        val passphrase =
            (element as? JsonPrimitive)?.takeIf { it.isString }?.content?.toCharArray()
                ?: return INVALID_PASSPHRASE
        try {
            val gate = this.gate ?: return VAULT_ABSENT
            return backoff.oneAtATime {
                unlockWithGate(gate, passphrase).also { if (it == BAD_PASSPHRASE) backoff.failed("vault.unlock") else if (it == OK) backoff.succeeded() }
            }
        } finally {
            passphrase.fill('\u0000')
        }
    }

    private suspend fun unlockWithGate(
        gate: VaultGate,
        passphrase: CharArray,
    ): String =
        transition.withLock {
            when {
                !gate.locked -> ALREADY_UNLOCKED
                else ->
                    when (requireNotNull(vault).unlockAttempt(passphrase)) {
                        is VaultUnlockOutcome.Ok -> {
                            val previous = gate.markUnlocked()
                            if (previous == VaultGate.Phase.LOCKED_RUNNING) onResumed?.invoke()
                            OK
                        }
                        VaultUnlockOutcome.BadPassphrase -> BAD_PASSPHRASE
                        is VaultUnlockOutcome.Failed -> UNLOCK_FAILED
                    }
            }
        }

    suspend fun lockVerb(): String {
        val gate = this.gate ?: return VAULT_ABSENT
        return transition.withLock {
            if (gate.markLocked()) {
                requireNotNull(vault).dropData()
                onLocked?.invoke()
            }
            OK
        }
    }

    /** Stores the profile's Internxt sign-in in `vault.enc` and in memory; refused while locked. */
    suspend fun internxtPasswordSetVerb(jsonRequest: String): String {
        val body = jsonRequest.asJsonObjectOrNull()
        val email = (body?.get("email") as? JsonPrimitive)?.takeIf { it.isString }?.content?.trim()
        val password = body?.get("password")
        val refusal =
            when {
                email.isNullOrEmpty() -> MISSING_EMAIL
                password == null -> MISSING_PASSWORD
                password !is JsonPrimitive || !password.isString || password.content.isEmpty() -> INVALID_PASSWORD
                else -> null
            }
        return rewriteVerb(INTERNXT_PASSWORD_SET, body, refusal) { profile, data ->
            withVaultInternxtPassword(data, profile, requireNotNull(email), (password as JsonPrimitive).content)
        }.line { InternxtPasswordSetReply(staleMarker = it).encode() }
    }

    /** Removes the profile's stored Internxt sign-in from `vault.enc`. */
    suspend fun internxtPasswordClearVerb(jsonRequest: String): String {
        var removed = false
        return rewriteVerb(INTERNXT_PASSWORD_CLEAR, jsonRequest.asJsonObjectOrNull(), refusal = null) { profile, data ->
            removed = internxtPasswordSection(profile) in data
            withoutVaultInternxtPassword(data, profile)
        }.line { InternxtPasswordClearReply(removed = removed, staleMarker = it).encode() }
    }

    private sealed class Rewrite {
        class Written(val staleMarker: Boolean) : Rewrite()

        class Refused(val line: String) : Rewrite()

        fun line(written: (staleMarker: Boolean) -> String): String =
            when (this) {
                is Written -> written(staleMarker)
                is Refused -> line
            }
    }

    private suspend fun rewriteVerb(
        verb: String,
        body: kotlinx.serialization.json.JsonObject?,
        refusal: String?,
        change: (String, Map<String, Map<String, String>>) -> Map<String, Map<String, String>>,
    ): Rewrite {
        val element = body?.get("passphrase") ?: return Rewrite.Refused(MISSING_PASSPHRASE)
        val passphrase =
            (element as? JsonPrimitive)?.takeIf { it.isString }?.content?.toCharArray() ?: return Rewrite.Refused(INVALID_PASSPHRASE)
        try {
            val vault = this.vault ?: return Rewrite.Refused(VAULT_ABSENT)
            val profile = vault.internxtProfile ?: return Rewrite.Refused(NOT_INTERNXT)
            if (refusal != null) return Rewrite.Refused(refusal)
            return backoff.oneAtATime {
                transition.withLock {
                    if (vault.gate.locked) return@withLock Rewrite.Refused(VAULT_LOCKED)
                    when (val outcome = vault.rewrite(passphrase) { data -> change(profile, data) }) {
                        is VaultUnlockOutcome.Ok -> Rewrite.Written(outcome.staleMarker)
                        VaultUnlockOutcome.BadPassphrase -> Rewrite.Refused(BAD_PASSPHRASE)
                        is VaultUnlockOutcome.Failed -> Rewrite.Refused(WRITE_FAILED)
                    }
                }.also { if (it is Rewrite.Refused && it.line == BAD_PASSPHRASE) backoff.failed(verb) else if (it is Rewrite.Written) backoff.succeeded() }
            }
        } finally {
            passphrase.fill('\u0000')
        }
    }

    companion object {
        const val FAILURE_DELAY_MS: Long = 250L

        private val OK = OkReply().encode()
        private val MISSING_PASSPHRASE = refusal("missing_passphrase")
        private val INVALID_PASSPHRASE = refusal("invalid_passphrase")
        private val ALREADY_UNLOCKED = refusal("already_unlocked")
        private val BAD_PASSPHRASE = refusal("vault_bad_passphrase")
        private val UNLOCK_FAILED = refusal("vault_unlock_failed")
        private val VAULT_ABSENT = refusal("vault_absent")

        const val INTERNXT_PASSWORD_SET: String = "vault.internxt_password.set"
        const val INTERNXT_PASSWORD_CLEAR: String = "vault.internxt_password.clear"
        internal val VAULT_LOCKED = refusal(IpcErrorTokens.VaultLocked.token, "the vault is locked; unlock it first")
        private val NOT_INTERNXT = refusal("login_not_supported", "this daemon's profile is no Internxt profile")
        private val MISSING_EMAIL = refusal("missing_email", "the request names no e-mail")
        private val MISSING_PASSWORD = refusal("missing_password", "the request carries no password")
        private val INVALID_PASSWORD = refusal("invalid_password", "the password must be a non-empty string")
        private val WRITE_FAILED = refusal("vault_write_failed", "the vault could not be written; it was kept as it was")

        private fun refusal(
            error: String,
            message: String? = null,
        ): String = ErrorReply(error = error, message = message).encode()
    }
}
