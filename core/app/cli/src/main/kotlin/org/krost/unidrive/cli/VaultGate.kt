package org.krost.unidrive.cli

import kotlinx.coroutines.CompletableDeferred

/** Outcome of one `vault.unlock` attempt against the vault file. */
internal sealed class VaultUnlockOutcome {
    /** [staleMarker] is true when a rewrite committed but the stale sealing marker stayed. */
    data class Ok(
        val data: Map<String, Map<String, String>>,
        val staleMarker: Boolean = false,
    ) : VaultUnlockOutcome()

    object BadPassphrase : VaultUnlockOutcome()

    data class Failed(val message: String) : VaultUnlockOutcome()
}

/** Whether a daemon start resolved vault data ([Ready]) or must wait for `vault.unlock` ([Locked]). */
internal sealed class DaemonVaultStart {
    data class Ready(val data: Map<String, Map<String, String>>) : DaemonVaultStart()

    data class Locked(val reason: String) : DaemonVaultStart()
}

/** Vault seam held by the daemon when `vault.enc` exists. */
internal class DaemonVault(
    val gate: VaultGate,
    val unlockAttempt: (CharArray) -> VaultUnlockOutcome,
    val dropData: () -> Unit,
    val passphraseMatches: (CharArray) -> Boolean = { false },
    val internxtProfile: String? = null,
    val rewrite: (CharArray, (Map<String, Map<String, String>>) -> Map<String, Map<String, String>>) -> VaultUnlockOutcome =
        { _, _ -> VaultUnlockOutcome.Failed("this daemon cannot write its vault") },
)

/** Tracks the daemon's vault phase: waiting for initial unlock, unlocked, or locked while running. */
internal class VaultGate private constructor(
    val startReason: String?,
    initial: Phase,
) {
    enum class Phase { WAITING, UNLOCKED, LOCKED_RUNNING }

    private var currentPhase = initial
    private val unlockedSignal = CompletableDeferred<Unit>()

    val phase: Phase
        get() = synchronized(this) { currentPhase }

    val locked: Boolean
        get() = synchronized(this) { currentPhase != Phase.UNLOCKED }

    /** Suspends until the first unlock; already complete after an initial unlock. */
    suspend fun awaitUnlock() {
        unlockedSignal.await()
    }

    /** Transitions to [Phase.UNLOCKED] and returns the previous phase. */
    fun markUnlocked(): Phase =
        synchronized(this) {
            val previous = currentPhase
            currentPhase = Phase.UNLOCKED
            unlockedSignal.complete(Unit)
            previous
        }

    /** Transitions from [Phase.UNLOCKED] to [Phase.LOCKED_RUNNING]; returns false if already locked. */
    fun markLocked(): Boolean =
        synchronized(this) {
            if (currentPhase != Phase.UNLOCKED) return false
            currentPhase = Phase.LOCKED_RUNNING
            true
        }

    companion object {
        fun lockedStart(reason: String): VaultGate = VaultGate(reason, Phase.WAITING)

        fun unlocked(): VaultGate = VaultGate(null, Phase.UNLOCKED)
    }
}

/** Thrown instead of prompting when a locked daemon re-resolves vault data. */
internal class VaultLockedException(message: String) : IllegalStateException(message)
