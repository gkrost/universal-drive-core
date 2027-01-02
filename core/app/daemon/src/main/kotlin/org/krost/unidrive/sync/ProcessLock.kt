package org.krost.unidrive.sync

import java.nio.channels.FileChannel
import java.nio.channels.FileLock
import java.nio.channels.OverlappingFileLockException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.time.Instant
import kotlin.time.Duration
import kotlin.time.DurationUnit
import kotlin.time.toDuration

/** Exclusive inter-process file lock; callers must call [unlock]. */
class ProcessLock(
    @PublishedApi internal val lockFile: Path,
    private val attempt: (FileChannel) -> FileLock? = { it.tryLock() },
) {
    private var channel: FileChannel? = null
    private var lock: FileLock? = null

    // Separate sidecar because Windows blocks reads on a FileLock-held file.
    @PublishedApi
    internal val pidFile: Path = lockFile.resolveSibling(lockFile.fileName.toString() + ".pid")

    enum class Mode(internal val wireToken: String) {
        SYNC("sync"),
        DAEMON("daemon"),
        ;

        companion object {
            internal fun fromWireToken(token: String): Mode? =
                values().firstOrNull { it.wireToken == token }
        }
    }

    /** Holder PID and mode; [mode] is null (with [rawMode] set) for unknown mode tokens. Legacy PID-only sidecars yield [Mode.SYNC]. */
    data class HolderInfo(val pid: Long, val mode: Mode?, val rawMode: String? = null)

    fun tryLock(timeout: Duration = 0.toDuration(DurationUnit.MILLISECONDS)): Boolean =
        tryLock(Mode.SYNC, timeout)

    /** Acquires the lock and stamps `<pid> <mode>` into the sibling `.pid` file. */
    fun tryLock(
        mode: Mode,
        timeout: Duration = 0.toDuration(DurationUnit.MILLISECONDS),
    ): Boolean {
        if (lock != null) return true

        val start = System.currentTimeMillis()
        val timeoutMs = timeout.inWholeMilliseconds
        var acquired = false

        while (!acquired) {
            channel =
                FileChannel.open(
                    lockFile,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE,
                )
            try {
                val candidate = attempt(channel!!)
                if (candidate != null) {
                    lock = candidate
                    acquired = true
                    runCatching {
                        Files.writeString(
                            pidFile,
                            "${ProcessHandle.current().pid()} ${mode.wireToken}\n",
                        )
                    }
                    break
                }
            } catch (_: OverlappingFileLockException) {
                // Another ProcessLock in this JVM holds the file: retry like cross-process contention.
            } catch (e: java.io.IOException) {
                // Propagate I/O errors instead of misreporting them as lock contention.
                runCatching { channel?.close() }
                channel = null
                throw e
            }
            channel!!.close()
            channel = null

            val elapsed = System.currentTimeMillis() - start
            if (elapsed >= timeoutMs) {
                break
            }
            Thread.sleep(100)
        }
        return acquired
    }

    /** Reads the first whitespace-separated token from the `.pid` sidecar, or null if absent/invalid. */
    fun readHolderPid(): Long? =
        runCatching {
            Files.readString(pidFile)
                .trim()
                .substringBefore(' ')
                .toLongOrNull()
        }.getOrNull()

    /** Reads `(pid, mode)` from the `.pid` sidecar; PID-only files default to [Mode.SYNC]. */
    fun readHolderInfo(): HolderInfo? =
        runCatching {
            val raw = Files.readString(pidFile).trim()
            if (raw.isEmpty()) return@runCatching null
            val parts = raw.split(Regex("\\s+"), limit = 2)
            val pid = parts.getOrNull(0)?.toLongOrNull() ?: return@runCatching null
            val modeToken = parts.getOrNull(1)
            when (modeToken) {
                null -> {
                    HolderInfo(pid, Mode.SYNC, rawMode = null)
                }
                else -> {
                    val parsed = Mode.fromWireToken(modeToken)
                    if (parsed != null) {
                        HolderInfo(pid, parsed, rawMode = null)
                    } else {
                        HolderInfo(pid, mode = null, rawMode = modeToken)
                    }
                }
            }
        }.getOrNull()

    /** Like [readHolderInfo], but returns null if the PID is dead or reused (guards against stale sidecars). */
    fun readLiveHolderInfo(): HolderInfo? =
        readHolderInfo()?.takeIf { info ->
            runCatching { isLockHolder(info.pid, pidFile) }.getOrDefault(false)
        }

    /** Releases the lock and closes the channel (idempotent). */
    fun unlock() {
        // Delete only while holding the lock so a loser or repeat unlock cannot remove another holder's PID file.
        if (lock != null) runCatching { Files.deleteIfExists(pidFile) }
        lock?.close()
        lock = null
        channel?.close()
        channel = null
    }

    /**
     * Takes a shared read-only lock without creating files or stamping a PID.
     * Returns null if held exclusively; if the lock file is missing, returns an unlocked handle (check [ReadOnlyHold.stillFree]).
     */
    fun tryHoldReadOnly(): ReadOnlyHold? {
        if (!Files.exists(lockFile)) return ReadOnlyHold(null, null)
        val ch = FileChannel.open(lockFile, StandardOpenOption.READ)
        val shared =
            try {
                ch.tryLock(0L, Long.MAX_VALUE, true)
            } catch (_: OverlappingFileLockException) {
                null // held by this JVM
            } catch (e: java.io.IOException) {
                runCatching { ch.close() }
                throw e
            }
        if (shared == null) {
            ch.close()
            return null
        }
        return ReadOnlyHold(ch, shared)
    }

    inner class ReadOnlyHold internal constructor(
        private var channel: FileChannel?,
        private var lock: FileLock?,
    ) : AutoCloseable {
        val locked: Boolean get() = lock != null

        fun stillFree(): Boolean {
            if (lock != null) return true
            val probe = tryHoldReadOnly() ?: return false
            probe.close()
            return true
        }

        override fun close() {
            lock?.let { runCatching { it.close() } }
            lock = null
            channel?.let { runCatching { it.close() } }
            channel = null
        }
    }

    inline fun <T> withLock(
        timeout: Duration = 0.toDuration(DurationUnit.MILLISECONDS),
        block: () -> T,
    ): T {
        if (!tryLock(timeout)) {
            throw IllegalStateException("Could not acquire lock on $lockFile within $timeout")
        }
        try {
            return block()
        } finally {
            unlock()
        }
    }

}

data class ProcessFacts(val startInstant: Instant?, val command: String?)

fun lookupProcess(pid: Long): ProcessFacts? =
    ProcessHandle.of(pid).filter { it.isAlive }.map { handle ->
        ProcessFacts(
            startInstant = handle.info().startInstant().orElse(null),
            command = handle.info().command().orElse(null),
        )
    }.orElse(null)

// Slack between PID file write time and process start time before treating the PID as reused.
private const val START_SLACK_MS = 2_000L

/** True if [pid] is alive and compatible with having written [pidFile]; withheld OS facts do not disqualify it. */
fun isLockHolder(
    pid: Long,
    pidFile: Path,
    lookup: (Long) -> ProcessFacts? = ::lookupProcess,
): Boolean {
    val facts = lookup(pid) ?: return false
    val written = runCatching { Files.getLastModifiedTime(pidFile).toInstant() }.getOrNull()
    val started = facts.startInstant
    if (written != null && started != null && started.isAfter(written.plusMillis(START_SLACK_MS))) return false
    val command = facts.command?.lowercase()
    if (command != null && !command.contains("java") && !command.contains("unidrive")) return false
    return true
}
