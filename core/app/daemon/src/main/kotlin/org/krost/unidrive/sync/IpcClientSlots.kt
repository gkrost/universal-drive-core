package org.krost.unidrive.sync

import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens

/**
 * gkrost/unidrive-cli#926 S4: who gets a connection slot of [IpcServer], and which connections its idle timeout spares.
 *
 * - A connection that has not finished its handshake does not take one of the `maxClients` slots; such connections have a
 *   small cap of their own ([MAX_PENDING_HANDSHAKES]). When that cap is full, a new connection closes the one that has waited
 *   longest, so connections that never send a line cannot keep a real client out. In all, at most `maxClients` +
 *   [MAX_PENDING_HANDSHAKES] connections are open. Without a handshake (no [IpcAuth]) every connection takes a slot, as before.
 * - Full-scope clients (a mount, `daemon stop`) keep a reserve: once its handshake completes, a read-scope connection is
 *   refused with `too_many_clients` when it would be more than [readScopeLimit] read-scope connections, so subscribers that
 *   hold their connections cannot lock a full-scope client out (#926 item 2).
 * - A read-scope connection is spared by the idle timeout only while it holds something (a subscription, an open handle: the
 *   holds the server was given); having run an exempt verb once is not enough. A full-scope connection is spared as before.
 */
internal object IpcClientSlots {
    const val MAX_PENDING_HANDSHAKES = 4

    /** Slots kept for full-scope clients at most; a read-scope client cannot take them. */
    const val FULL_SCOPE_RESERVE = 4

    /** How many read-scope connections may be open at once: every slot but the ones kept for the full scope (none of a single slot). */
    fun readScopeLimit(maxClients: Int): Int = maxClients - (maxClients / 8).coerceIn(1, FULL_SCOPE_RESERVE).coerceAtMost(maxClients - 1)

    /** The connection-cap line: what a connection over the cap reads before it is closed (corpus `connection/too_many_clients`). */
    val TOO_MANY_CLIENTS: String = ErrorReply(error = IpcErrorTokens.TooManyClients.token).encode()

    /** What a read-scope handshake gets when it completes over [readScopeLimit]: the connection-cap line, then the close. */
    val READ_REFUSAL = IpcAuth.Reply(TOO_MANY_CLIENTS, close = true)

    /** True when a connection that just got [scope] makes more read-scope connections among [sessions] than [readScopeLimit] allows. */
    fun overReadLimit(
        scope: IpcAuth.Scope?,
        sessions: Collection<IpcAuth.Session>,
        maxClients: Int,
    ): Boolean = scope == IpcAuth.Scope.READ && sessions.count { it.scope == IpcAuth.Scope.READ } > readScopeLimit(maxClients)

    sealed interface Admission {
        data object Admit : Admission

        /** All slots are taken: refused with `too_many_clients`. */
        data object Refuse : Admission

        /** Admitted after [oldest], the connection that has waited longest for its handshake, is closed. */
        data class EvictThenAdmit(val oldest: String) : Admission
    }

    /** [connections] in the order they were accepted; [pending] tells which have not finished their handshake. */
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
