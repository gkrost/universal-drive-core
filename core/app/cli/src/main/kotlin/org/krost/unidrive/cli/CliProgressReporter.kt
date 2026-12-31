package org.krost.unidrive.cli

import org.krost.unidrive.engine.RemoteShrinkTripped
import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.sync.EmptySyncRootTripped
import org.krost.unidrive.sync.ProgressReporter
import org.krost.unidrive.sync.ScopeGuardTripped
import org.krost.unidrive.sync.SyncRootChangedTripped
import java.util.Locale

class CliProgressReporter(
    private val dryRun: Boolean = false,
    private val clock: () -> Long = System::currentTimeMillis,
) : ProgressReporter {
    var lastDownloaded = 0
        private set
    var lastUploaded = 0
        private set
    var lastConflicts = 0
        private set

    private var actionStartTime = 0L

    // Throttles onTransferProgress per path.
    private val lastTransferEmit = mutableMapOf<String, Long>()

    // Phase start times, for the elapsed time of heartbeat lines.
    private val scanStartTimes = mutableMapOf<String, Long>()

    // Seconds per phase of the previous run; empty on a first sync or --reset (no ETA).
    private val historicalScanSecs = mutableMapOf<String, Long>()

    // Item count per phase of the previous run, for the count-aware ETA.
    private val historicalScanCount = mutableMapOf<String, Int>()

    // Cursor and completeness per phase, for the "since X (incomplete prior run)" label.
    private val scanCursors = mutableMapOf<String, String>()
    private val scanCursorComplete = mutableMapOf<String, Boolean>()

    override fun onScanProgress(
        phase: String,
        count: Int,
    ) {
        val now = clock()
        if (count == 0) {
            scanStartTimes[phase] = now
            printInline("Scanning ${phaseLabel(phase)}${cursorSuffix(phase)}...")
        } else {
            val start = scanStartTimes[phase] ?: now
            val elapsedSecs = (now - start) / 1000
            // `<count> items · <elapsed> · ETA <eta>`; see estimateRemainingSecs for when the ETA is left out.
            val countStr = formatCount(count)
            val elapsedStr = formatTime(elapsedSecs)
            val etaSecs =
                computeEtaSecs(
                    lastSecs = historicalScanSecs[phase],
                    elapsedSecs = elapsedSecs,
                    lastCount = historicalScanCount[phase],
                    currentCount = count,
                )
            val etaSuffix = if (etaSecs != null && etaSecs > 0) " · ETA ${formatTime(etaSecs)}" else ""
            printInline("Scanning ${phaseLabel(phase)}... $countStr items · $elapsedStr$etaSuffix", "scan:$phase:$count")
        }
    }

    // Reconcile start, set on its first (count == 0) tick.
    private var reconcileStart: Long = 0

    override fun onReconcileProgress(
        processed: Int,
        total: Int,
    ) {
        val now = clock()
        if (processed == 0) {
            reconcileStart = now
            printInline("Reconciling... 0 / $total items")
            return
        }
        val elapsedSecs = (now - reconcileStart) / 1000
        val processedStr = formatCount(processed)
        val totalStr = formatCount(total)
        val elapsedStr = formatTime(elapsedSecs)
        printInline("Reconciling... $processedStr / $totalStr items · $elapsedStr", "reconcile:$processed/$total")
    }

    private fun phaseLabel(phase: String): String =
        when (phase) {
            "remote" -> "remote changes"
            "local" -> "local files"
            else -> "$phase changes"
        }

    override fun onScanHistoricalHint(
        phase: String,
        lastSecs: Long,
    ) {
        if (lastSecs > 0) historicalScanSecs[phase] = lastSecs
    }

    override fun onScanCountHint(
        phase: String,
        lastCount: Int,
    ) {
        if (lastCount > 0) historicalScanCount[phase] = lastCount
    }

    override fun onScanCursorHint(
        phase: String,
        cursor: String?,
        complete: Boolean,
    ) {
        if (cursor.isNullOrBlank()) {
            scanCursors.remove(phase)
            scanCursorComplete.remove(phase)
        } else {
            scanCursors[phase] = cursor
            scanCursorComplete[phase] = complete
        }
    }

    // " since <time>[ (incomplete prior run)]" in local time; "" without a parsable cursor, so a malformed value
    // never breaks the line.
    internal fun cursorSuffix(phase: String): String {
        val raw = scanCursors[phase] ?: return ""
        val formatted = formatCursorForDisplay(raw) ?: return ""
        val incompleteTag = if (scanCursorComplete[phase] == false) " (incomplete prior run)" else ""
        return " since $formatted$incompleteTag"
    }

    internal fun formatCursorForDisplay(iso: String): String? =
        try {
            val instant = java.time.Instant.parse(iso)
            val formatter =
                java.time.format.DateTimeFormatter
                    .ofPattern("yyyy-MM-dd HH:mm", Locale.ROOT)
                    .withZone(java.time.ZoneId.systemDefault())
            formatter.format(instant)
        } catch (_: java.time.format.DateTimeParseException) {
            null
        }

    override fun onActionCount(
        total: Int,
        preFilterTotal: Int,
        filterReason: String?,
    ) {
        // Two lines when a directional filter dropped actions, so "0 actions" is not read as nothing to do.
        if (preFilterTotal != total) {
            val reconciledStr = formatCount(preFilterTotal)
            val executedStr = formatCount(total)
            val droppedStr = formatCount(preFilterTotal - total)
            val reasonSegment =
                if (filterReason != null) {
                    "$filterReason filter dropped $droppedStr"
                } else {
                    "$droppedStr dropped"
                }
            println("Reconciled: $reconciledStr actions")
            println("Executed:   $executedStr ($reasonSegment)")
        } else {
            println("Reconciled: ${formatCount(total)} actions")
        }
    }

    override fun onScopeSkipped(count: Int) {
        println("$count local ${if (count == 1) "entry" else "entries"} outside the scope ignored")
    }

    override fun onActionProgress(
        index: Int,
        total: Int,
        action: String,
        path: String,
    ) {
        actionStartTime = System.currentTimeMillis()
        // So the next progress line of this path shows at once.
        lastTransferEmit.remove(path)
        printInline("[$index/$total] $action $path")
    }

    override fun onTransferProgress(
        path: String,
        bytesTransferred: Long,
        totalBytes: Long,
    ) {
        val now = System.currentTimeMillis()
        // 5-second initial silence — most uploads finish faster and don't need a progress line at all.
        if (now - actionStartTime < 5000) return
        // One line per second per path.
        val last = lastTransferEmit[path] ?: 0L
        val isFinal = totalBytes > 0 && bytesTransferred >= totalBytes
        if (!isFinal && now - last < 1000) return
        lastTransferEmit[path] = now
        val pct = if (totalBytes > 0) (bytesTransferred * 100 / totalBytes) else 0
        val transferred = formatSize(bytesTransferred)
        val total = formatSize(totalBytes)
        printInline("  $transferred / $total  ($pct%)", "transfer:$path:$bytesTransferred")
    }

    override fun onSyncComplete(
        downloaded: Int,
        uploaded: Int,
        conflicts: Int,
        durationMs: Long,
        actionCounts: Map<String, Int>,
        failed: Int,
    ) {
        lastDownloaded = downloaded
        lastUploaded = uploaded
        lastConflicts = conflicts
        // Locale.ROOT: "1.5s" in every locale.
        val secs = String.format(Locale.ROOT, "%.1f", durationMs / 1000.0)
        // Other actions have no headline count.
        val extras =
            actionCounts
                .filterKeys { it !in setOf("down", "up", "CONFLICT") }
                .filter { it.value > 0 }
        if (dryRun) {
            val parts = mutableListOf("download $downloaded", "upload $uploaded")
            for ((label, count) in extras) {
                parts.add("$count $label")
            }
            parts.add("$conflicts conflicts")
            println("Dry-run: would ${parts.joinToString(", ")} (${secs}s)")
        } else {
            // The failed count, so a partly failed sync does not read as clean.
            val failedSegment = if (failed > 0) ", $failed failed" else ""
            val extrasSegment = extras.entries.joinToString("") { ", ${it.value} ${it.key}" }
            println(
                "Sync complete: $downloaded downloaded, $uploaded uploaded, $conflicts conflicts$extrasSegment$failedSegment (${secs}s)",
            )
        }
    }

    override fun onWarning(message: String) {
        lastInlineKey = null
        System.err.println("  WARN: ${UrlRedaction.redact(message)}")
    }

    // The engine's neutral text plus the CLI's flag hint.
    override fun onSafeguard(trip: RemoteShrinkTripped) = onWarning(GuardCliText.message(trip))

    override fun onSafeguard(trip: EmptySyncRootTripped) = onWarning(GuardCliText.message(trip))

    // The sync_root abort prints its text as `Sync error:`; a WARN would say it twice.
    override fun onSafeguard(trip: SyncRootChangedTripped) = Unit

    override fun onSafeguard(trip: ScopeGuardTripped) = onWarning(GuardCliText.message(trip))

    // M:SS, H:MM:SS from one hour.
    internal fun formatTime(totalSecs: Long): String {
        val s = if (totalSecs < 0) 0L else totalSecs
        val secs = s % 60
        val mins = (s / 60) % 60
        val hours = s / 3600
        return if (hours > 0) {
            String.format(Locale.ROOT, "%d:%02d:%02d", hours, mins, secs)
        } else {
            String.format(Locale.ROOT, "%d:%02d", mins, secs)
        }
    }

    // Locale.ROOT keeps the thousands separator stable.
    internal fun formatCount(count: Int): String = String.format(Locale.ROOT, "%,d", count)

    // Remaining seconds, or null without a previous timing or once overrun. With a previous count and at least 5%
    // of it done, extrapolate from progress, unless that diverges over 4x from `lastSecs - elapsedSecs`.
    internal fun computeEtaSecs(
        lastSecs: Long?,
        elapsedSecs: Long,
        lastCount: Int? = null,
        currentCount: Int = 0,
    ): Long? {
        if (lastSecs == null || lastSecs <= 0) return null
        val wallClockRemaining = lastSecs - elapsedSecs

        val progressFraction: Double? =
            if (lastCount != null && lastCount > 0 && currentCount > 0) {
                currentCount.toDouble() / lastCount
            } else {
                null
            }
        val countAwareRemaining: Long? =
            if (progressFraction != null && progressFraction >= 0.05 && elapsedSecs >= 1) {
                val estimatedTotalSec = (elapsedSecs / progressFraction).toLong()
                (estimatedTotalSec - elapsedSecs).coerceAtLeast(0)
            } else {
                null
            }

        val remainingSecs =
            if (countAwareRemaining != null && wallClockRemaining > 0) {
                val ratio = countAwareRemaining.toDouble() / wallClockRemaining
                if (ratio in 0.25..4.0) countAwareRemaining else wallClockRemaining
            } else {
                countAwareRemaining ?: wallClockRemaining
            }

        return if (remainingSecs <= 0) null else remainingSecs
    }

    // A scrollback line per event, never rewritten in place, so history and long paths survive; a repeat of the
    // previous line (same [key]) is printed once.
    @Volatile private var lastInlineKey: String? = null

    private fun printInline(
        msg: String,
        key: String = msg,
    ) {
        if (key == lastInlineKey) return
        lastInlineKey = key
        println(msg)
    }

    companion object {
        // Thin pass-through kept for the many `CliProgressReporter.formatSize` call sites.
        fun formatSize(bytes: Long): String = org.krost.unidrive.io.formatSize(bytes)
    }
}
