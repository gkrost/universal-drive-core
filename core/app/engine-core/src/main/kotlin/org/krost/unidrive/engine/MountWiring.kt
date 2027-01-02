package org.krost.unidrive.engine

import org.krost.unidrive.CloudProvider
import org.krost.unidrive.sync.EnumerateResult
import org.krost.unidrive.sync.StateDatabase
import org.slf4j.Logger
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicReference

/**
 * Shared engine instances handed to the mount front-end (`MountEngine`) so both front-ends
 * share [guard], [gather], and [enumeration]. One wiring per host.
 */
@Suppress("LongParameterList")
class MountWiring(
    val provider: CloudProvider,
    val db: StateDatabase,
    val guard: RemoteOperationGuard,
    val gather: RemoteGather,
    val enumeration: RemoteEnumeration,
    val cache: CacheLayout,
    val options: Options,
    val auditLog: AuditSink?,
    val onTransferProgress: (path: String, transferred: Long, total: Long) -> Unit,
    val uploadInFlight: (path: String) -> Boolean,
    val log: Logger,
) {
    // The hydration-cache file of a logical path (the layout belongs to the host: the mirror's
    // Reconciler and the enumeration's reap read the same paths).
    val cachePathOf: (path: String) -> Path get() = cache.cachePathOf
    val writeStagingRoot: Path get() = cache.writeStagingRoot

    /** Fixed per host. */
    data class Options(
        val syncPaths: List<String> = emptyList(),
        val verifyIntegrity: Boolean = false,
        val localRoot: Path? = null,
    )

    private val frontEndRef = AtomicReference<Any?>(null)

    /** Lazily builds and caches the single mount front-end instance for this wiring. */
    fun <T : Any> frontEnd(build: (MountWiring) -> T): T {
        frontEndRef.get()?.let {
            @Suppress("UNCHECKED_CAST")
            return it as T
        }
        val built = build(this)
        @Suppress("UNCHECKED_CAST")
        return if (frontEndRef.compareAndSet(null, built)) built else frontEndRef.get() as T
    }
}

interface MountHost {
    val mountWiring: MountWiring
}

interface AuditSink {
    fun emit(
        action: String,
        path: String,
        result: String,
        size: Long? = null,
        oldHash: String? = null,
        newHash: String? = null,
    )
}

/** One-way remote-to-state.db refresh entry point implemented over a shared [RemoteEnumeration]. */
interface EnumerationEntryPoint {
    suspend fun enumerateRemoteIntoState(reset: Boolean): EnumerateResult

    /** Like [enumerateRemoteIntoState], but waits for an active pass instead of returning `skipped`. */
    suspend fun enumerateOrJoin(reset: Boolean): EnumerateResult = enumerateRemoteIntoState(reset)
}

class CacheLayout(
    val cachePathOf: (path: String) -> Path,
    val writeStagingRoot: Path,
)
