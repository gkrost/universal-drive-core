package org.krost.unidrive.engine

import org.krost.unidrive.http.UrlRedaction
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.LongAdder

/**
 * The engine's per-file events, one line per event in one format, so a log is a script-readable audit trail.
 * ```
 * file_event phase=upload_done path="/Pix/a b.jpg" bytes=1048576 ms=812 retries=0 [key=value ...]
 * file_trace phase=upload_progress path="/Pix/a b.jpg" bytes=4194304 total=1048576
 * ```
 * `file_event` is DEBUG, never one per chunk; `file_trace` is TRACE with byte progress. Both go to [LOGGER_NAME].
 * [FileEventTally] folds them into the per-pass INFO `file_summary` line.
 * `path` is always quoted (quote and backslash escaped, control characters as `\n`, `\t`, `\uXXXX`) and passed through
 * [UrlRedaction]. A secret never belongs in an event: names, sizes, durations and counts only, nothing a provider sent
 * back.
 */
object FileEvents {
    const val LOGGER_NAME = "org.krost.unidrive.FileEvents"

    private val log: Logger = LoggerFactory.getLogger(LOGGER_NAME)

    /** [wire] is what the line says. */
    enum class Phase(
        val wire: String,
    ) {
        /** The watcher handed a changed path to the next pass. */
        PICKUP("pickup"),

        /** The cloud item differs from the engine's row (new, changed, gone, or renamed `from` its old path). */
        REMOTE_CHANGE("remote_change"),

        /** bytes is the size on disk. */
        UPLOAD_START("upload_start"),

        /** TRACE only; bytes so far, `total` among the extras. */
        UPLOAD_PROGRESS("upload_progress"),

        /** The cloud confirmed: bytes sent, ms for the whole call. */
        UPLOAD_DONE("upload_done"),

        /** `error` names the exception class, never its text. */
        UPLOAD_FAILED("upload_failed"),

        /** `via=provider` (hashed while sending) or `via=file` (a second read). */
        HASH_DONE("hash_done"),

        /** The row now holds the cloud's id and version. */
        UPLOAD_CONFIRMED("upload_confirmed"),

        // Written by the download, hydration and cache code; named here so the trail has one vocabulary.
        DOWNLOAD_START("download_start"),
        DOWNLOAD_PROGRESS("download_progress"),
        DOWNLOAD_DONE("download_done"),
        DOWNLOAD_FAILED("download_failed"),
        HYDRATE_FAILED("hydrate_failed"),
        ENCRYPT_DONE("encrypt_done"),
        ENCRYPT_FAILED("encrypt_failed"),
        SOURCE_READ("source_read"),
        UPLOAD_SKIPPED("upload_skipped"),
        CACHE_STORE("cache_store"),
        HYDRATE_SERVED("hydrate_served"),
        CACHE_EVICT("cache_evict"),

        /** A rename applied through the mount: `path` is the new path, `from` the old one, `kind` file or folder; `stage=cache_pending` when the cache copy follows later. */
        RENAME("rename"),
    }

    /** [tally] is updated at any log level. */
    fun event(
        phase: Phase,
        path: String,
        bytes: Long? = null,
        ms: Long? = null,
        retries: Int? = null,
        tally: FileEventTally? = null,
        extra: List<Pair<String, Any?>> = emptyList(),
    ) {
        tally?.record(phase, bytes, ms, retries)
        if (!log.isDebugEnabled) return
        log.debug(line("file_event", phase, path, bytes, ms, retries, extra))
    }

    /** Callers keep the rate coarse. */
    fun trace(
        phase: Phase,
        path: String,
        bytes: Long? = null,
        extra: List<Pair<String, Any?>> = emptyList(),
    ) {
        if (!log.isTraceEnabled) return
        log.trace(line("file_trace", phase, path, bytes, null, null, extra))
    }

    /** Callers skip progress callbacks when false. */
    fun traceEnabled(): Boolean = log.isTraceEnabled

    fun progress(phase: Phase, path: String, total: Long?): ((Long) -> Unit)? {
        if (!traceEnabled()) return null
        var previous = 0L
        return { bytes ->
            if (bytes > previous && (bytes - previous >= 4 * 1024 * 1024 || bytes == total)) {
                previous = bytes
                trace(phase, path, bytes, listOf("total" to total))
            }
        }
    }

    fun summary(
        scanId: String,
        tally: FileEventTally,
    ) {
        val text = tally.summaryOrNull(scanId) ?: return
        log.info(text)
    }

    internal fun line(
        kind: String,
        phase: Phase,
        path: String,
        bytes: Long?,
        ms: Long?,
        retries: Int?,
        extra: List<Pair<String, Any?>>,
    ): String {
        val sb = StringBuilder(96)
        sb.append(kind).append(" phase=").append(phase.wire).append(" path=").append(quote(UrlRedaction.redact(path)))
        if (bytes != null) sb.append(" bytes=").append(bytes)
        if (ms != null) sb.append(" ms=").append(ms)
        if (retries != null) sb.append(" retries=").append(retries)
        for ((key, value) in extra) {
            if (value == null) continue
            val text = UrlRedaction.redact(value.toString())
            sb.append(' ').append(key).append('=')
            val unquoted = text.isNotEmpty() && text.all { it.isLetterOrDigit() || it in "_-.:/" }
            if (unquoted) sb.append(text) else sb.append(quote(text))
        }
        return sb.toString()
    }

    private fun quote(text: String): String {
        val sb = StringBuilder(text.length + 2).append('"')
        for (c in text) {
            when {
                c == '"' -> sb.append("\\\"")
                c == '\\' -> sb.append("\\\\")
                c == '\n' -> sb.append("\\n")
                c == '\r' -> sb.append("\\r")
                c == '\t' -> sb.append("\\t")
                c < ' ' -> sb.append("\\u").append(c.code.toString(16).padStart(4, '0'))
                else -> sb.append(c)
            }
        }
        return sb.append('"').toString()
    }
}

/**
 * One pass by phase, plus failed upload attempts for `retries=` (earlier failures in this process; a provider's own
 * retries are not counted).
 */
class FileEventTally {
    private class Counter {
        val count = LongAdder()
        val bytes = LongAdder()
        val ms = LongAdder()
    }

    private val counters = FileEvents.Phase.entries.associateWith { Counter() }
    private val retried = AtomicLong()
    private val failedAttempts = ConcurrentHashMap<String, Int>()

    // Bounded: a first full listing would write one line per file of the account.
    private val remoteChangeLines = AtomicLong()

    /** Failed attempts are kept: a retry spans passes. */
    fun reset() {
        counters.values.forEach {
            it.count.reset()
            it.bytes.reset()
            it.ms.reset()
        }
        retried.set(0)
        remoteChangeLines.set(0)
    }

    /** Counts without writing a line. */
    fun record(
        phase: FileEvents.Phase,
        bytes: Long?,
        ms: Long?,
        retries: Int?,
    ) {
        val c = counters.getValue(phase)
        c.count.increment()
        if (bytes != null && bytes > 0) c.bytes.add(bytes)
        if (ms != null && ms > 0) c.ms.add(ms)
        if (phase == FileEvents.Phase.UPLOAD_DONE && retries != null && retries > 0) retried.addAndGet(retries.toLong())
    }

    /** A success forgets them. */
    fun attemptsFailed(path: String): Int = failedAttempts[path] ?: 0

    fun noteFailure(path: String) {
        if (failedAttempts.size >= MAX_TRACKED_PATHS && !failedAttempts.containsKey(path)) failedAttempts.clear()
        failedAttempts.merge(path, 1, Int::plus)
    }

    fun noteSuccess(path: String) {
        failedAttempts.remove(path)
    }

    fun mayLogRemoteChange(): Boolean = remoteChangeLines.incrementAndGet() <= REMOTE_CHANGE_LINES_PER_PASS

    fun remoteChangeLinesSuppressed(): Long = maxOf(0L, remoteChangeLines.get() - REMOTE_CHANGE_LINES_PER_PASS)

    fun summaryOrNull(scanId: String): String? {
        fun c(phase: FileEvents.Phase) = counters.getValue(phase)
        val up = c(FileEvents.Phase.UPLOAD_DONE)
        val failed = c(FileEvents.Phase.UPLOAD_FAILED)
        val remote = c(FileEvents.Phase.REMOTE_CHANGE)
        val hashes = c(FileEvents.Phase.HASH_DONE)
        val any = counters.values.any { it.count.sum() > 0 }
        if (!any) return null
        return buildString {
            append("file_summary scan=").append(scanId)
            append(" remote_changes=").append(remote.count.sum())
            append(" uploads=").append(up.count.sum())
            append(" upload_bytes=").append(up.bytes.sum())
            append(" upload_ms=").append(up.ms.sum())
            append(" upload_failed=").append(failed.count.sum())
            append(" retries=").append(retried.get())
            append(" hash_bytes=").append(hashes.bytes.sum())
            append(" hash_ms=").append(hashes.ms.sum())
            for (phase in listOf(FileEvents.Phase.DOWNLOAD_DONE, FileEvents.Phase.DOWNLOAD_FAILED,
                FileEvents.Phase.HYDRATE_SERVED, FileEvents.Phase.HYDRATE_FAILED, FileEvents.Phase.CACHE_STORE, FileEvents.Phase.CACHE_EVICT,
                FileEvents.Phase.UPLOAD_SKIPPED)) {
                val counter = c(phase)
                if (counter.count.sum() == 0L) continue
                append(' ').append(phase.wire).append("_count=").append(counter.count.sum())
                append(' ').append(phase.wire).append("_bytes=").append(counter.bytes.sum())
                append(' ').append(phase.wire).append("_ms=").append(counter.ms.sum())
            }
            val suppressed = remoteChangeLinesSuppressed()
            if (suppressed > 0) append(" remote_change_lines_suppressed=").append(suppressed)
        }
    }

    companion object {
        const val REMOTE_CHANGE_LINES_PER_PASS = 2_000L
        private const val MAX_TRACKED_PATHS = 10_000
    }
}
