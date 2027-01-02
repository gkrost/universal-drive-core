package org.krost.unidrive.sync

import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import org.krost.unidrive.io.OwnerOnly
import org.slf4j.LoggerFactory
import java.io.IOException
import java.net.StandardProtocolFamily
import java.net.UnixDomainSocketAddress
import java.nio.channels.ServerSocketChannel
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path

/**
 * Periodically checks that the IPC socket file still matches the listener bound by this server
 * (by `unix:dev`/`unix:ino` and self-probe) and rebinds it if removed or replaced.
 */
internal class IpcSocketWatcher(
    private val socketPath: Path,
    private val intervalMs: Long,
    private val isClosing: () -> Boolean,
    private val fileIdentity: (Path) -> Any?,
    private val probe: IpcSocketProbe,
    probeIntervalMs: Long,
    private val install: (ServerSocketChannel) -> Boolean,
) {
    // 0 probes on every watcher round.
    private val probeIntervalNs = probeIntervalMs * NANOS_PER_MS
    private var lastProbeNs = System.nanoTime()

    companion object {
        private const val NANOS_PER_MS = 1_000_000L

        fun fileIdentity(path: Path): Any? =
            runCatching {
                listOf(Files.getAttribute(path, "unix:dev", LinkOption.NOFOLLOW_LINKS), Files.getAttribute(path, "unix:ino", LinkOption.NOFOLLOW_LINKS))
            }.getOrNull()
    }

    private val log = LoggerFactory.getLogger(IpcSocketWatcher::class.java)

    @Volatile
    var rebinds: Int = 0
        private set

    val probeSuccesses: Int get() = probe.successes

    @Volatile
    var checks: Int = 0
        private set

    private val meta: String? = runCatching { Files.readString(IpcSocketFiles.metaPathFor(socketPath)) }.getOrNull()

    private var bound: Any? = fileIdentity(socketPath)

    suspend fun run() {
        var reported = false
        while (currentCoroutineContext().isActive) {
            delay(intervalMs)
            checks++
            if (isClosing() || isOurs()) {
                if (reported && !isClosing()) {
                    // Local infrastructure path, intentionally unhashed.
                    log.info("IPC: the socket file {} is there again", socketPath)
                    reported = false
                }
                continue
            }
            if (!reported) {
                // Local infrastructure path, intentionally unhashed.
                log.warn("IPC: the socket file {} is gone or replaced; no client can reach this daemon until it is bound again", socketPath)
            }
            val failure = rebindOrFailure() ?: continue
            // Local infrastructure path, intentionally unhashed.
            if (!reported) log.error("IPC: could not bind the socket file {} again: {}; trying again every {} ms", socketPath, failure.toString(), intervalMs)
            reported = true
        }
    }

    private fun rebindOrFailure(): Exception? {
        try {
            if (rebind()) {
                rebinds++
                // Local infrastructure path, intentionally unhashed.
                log.info("IPC: bound the socket file {} again (rebind #{}); open connections were not touched", socketPath, rebinds)
            }
            return null
        } catch (e: IOException) {
            return e
        } catch (e: IllegalStateException) {
            return e
        }
    }

    private suspend fun isOurs(): Boolean {
        if (!Files.exists(socketPath, LinkOption.NOFOLLOW_LINKS)) return false
        if (bound != null && fileIdentity(socketPath) != bound) return false
        if (probeIntervalNs > 0 && System.nanoTime() - lastProbeNs < probeIntervalNs) return true
        // Advance lastProbeNs only after a passing probe so failed rebinds retry at the watcher cadence.
        if (probe.leadsHere() == false) return false
        lastProbeNs = System.nanoTime()
        return true
    }

    private fun rebind(): Boolean {
        IpcSocketPaths.restoreSocketDirectory(socketPath)
        Files.deleteIfExists(socketPath)
        val next = ServerSocketChannel.open(StandardProtocolFamily.UNIX)
        var installed = false
        try {
            next.bind(UnixDomainSocketAddress.of(socketPath))
            bound = fileIdentity(socketPath)
            val restricted = OwnerOnly.restrictFile(socketPath)
            // Local infrastructure path, intentionally unhashed.
            if (!restricted.restricted) log.warn("IPC: could not restrict the permissions of {}: {}", socketPath, restricted)
            meta?.let { runCatching { Files.writeString(IpcSocketFiles.metaPathFor(socketPath), it) } }
            installed = install(next)
        } finally {
            if (!installed) runCatching { next.close() } // not bound, or the server was closed first: nothing keeps the listener
        }
        if (!installed) IpcSocketFiles.deleteSocketFiles(socketPath) // closed first: the file this attempt bound goes with it
        return installed
    }
}
