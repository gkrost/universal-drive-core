package org.krost.unidrive.sync

import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens

/**
 * Slot admission and idle-exemption policy for [IpcServer]:
 * pending handshakes use a separate bounded pool, read-scope clients cannot consume the full-scope reserve,
 * and read-scope clients stay idle-exempt only while holding an active subscription or handle.
 */
internal object IpcClientSlots {
    const val MAX_PENDING_HANDSHAKES = 4

    const val FULL_SCOPE_RESERVE = 4

    fun readScopeLimit(maxClients: Int): Int = maxClients - (maxClients / 8).coerceIn(1, FULL_SCOPE_RESERVE).coerceAtMost(maxClients - 1)

    val TOO_MANY_CLIENTS: String = ErrorReply(error = IpcErrorTokens.TooManyClients.token).encode()

    val READ_REFUSAL = IpcAuth.Reply(TOO_MANY_CLIENTS, close = true)

    fun overReadLimit(
        scope: IpcAuth.Scope?,
        sessions: Collection<IpcAuth.Session>,
        maxClients: Int,
    ): Boolean = scope == IpcAuth.Scope.READ && sessions.count { it.scope == IpcAuth.Scope.READ } > readScopeLimit(maxClients)

    sealed interface Admission {
        data object Admit : Admission

        data object Refuse : Admission

        data class EvictThenAdmit(val oldest: String) : Admission
    }

    fun admission(
        connections: List<String>,
        pending: (String) -> Boolean,
        maxClients: Int,
        maxPending: Int = MAX_PENDING_HANDSHAKES,
    ): Admission {
        val waiting = connections.filter(pending)
        return when {
            connections.size - waiting.size >= maxClients -> Admission.Refuse
            waiting.size >= maxPending -> Admission.EvictThenAdmit(waiting.first())
            else -> Admission.Admit
        }
    }
}
