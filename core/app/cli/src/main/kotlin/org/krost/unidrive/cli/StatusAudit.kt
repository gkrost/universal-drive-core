package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.io.formatSizePrecise
import java.util.Locale

/**
 * UD-316 — pure data + formatter for `unidrive status --audit`.
 *
 * Kept separate from [StatusCommand] so the formatter is trivially unit-testable
 * against synthesised inputs (no DB, no network, no provider factory). All
 * provider-specific nuance is reduced to three optionals in [AuditReport]:
 *   - [quota] — null when the provider does not declare [org.krost.unidrive.Capability.QuotaExact]
 *   - [pendingCursor] — null means enumeration is complete (no pending page)
 *   - [lastFullScan] — raw ISO-8601 string from `sync_state.last_full_scan`, null if never
 */
data class AuditReport(
    val profileName: String,
    val providerDisplayName: String,
    val quota: QuotaInfo?,
    val trackedFiles: Int,
    val trackedBytes: Long,
    val nonHydrated: Int,
    val pendingCursor: String?,
    val lastFullScan: String?,
    val extraFields: List<org.krost.unidrive.StatusField> = emptyList(),
    // archive#403: the items kept under a decorated local name, as (local path, canonical remote path).
    val duplicateNames: List<Pair<String, String>> = emptyList(),
)

/**
 * Severity bucket for the delta. Thresholds match the ticket:
 *   green  < 5%    (or no quota available)
 *   yellow 5–25%
 *   red   >25%   OR  pending_cursor present >24h (caller-supplied)
 */
enum class AuditSeverity { GREEN, YELLOW, RED }

object StatusAudit {
    /**
     * The remote quota, or null when the provider cannot tell it (OneDrive answers a drive without a quota by failing the call):
     * the audit then prints no quota instead of dying. A failed sign-in is not an unknown quota and goes on.
     */
    suspend fun quotaOrNull(provider: org.krost.unidrive.CloudProvider): org.krost.unidrive.QuotaInfo? =
        try {
            provider.quota()
        } catch (e: org.krost.unidrive.AuthenticationException) {
            throw e
        } catch (expected: org.krost.unidrive.ProviderException) {
            null
        }

    /** How many decorated paths a status lists; the count is always the full one. */
    const val DUPLICATE_NAMES_LISTED = 50

    /**
     * archive#403: the unresolved duplicates of a profile, as `status` prints them: none when the drive has none. Each line is
     * the decorated local path and the cloud path it shares with another item.
     */
    fun duplicateNameLines(twins: List<Pair<String, String>>): List<String> {
        if (twins.isEmpty()) return emptyList()
        val lines = mutableListOf("Duplicate names: ${twins.size} cloud item(s) share a path with another item and are kept locally under a decorated name; rename or remove the duplicate in the cloud to resolve:")
        for ((path, remotePath) in twins.sortedBy { it.first }.take(DUPLICATE_NAMES_LISTED)) lines.add("  $path  (cloud: $remotePath)")
        if (twins.size > DUPLICATE_NAMES_LISTED) lines.add("  ... and ${twins.size - DUPLICATE_NAMES_LISTED} more")
        return lines
    }

    /** archive#403: the same for `status --json`: the count and every pair. */
    fun duplicateNamesJson(twins: List<Pair<String, String>>): JsonObject =
        buildJsonObject {
            put("count", JsonPrimitive(twins.size))
            put(
                "items",
                JsonArray(
                    twins.sortedBy { it.first }.map { (path, remotePath) ->
                        buildJsonObject {
                            put("path", JsonPrimitive(path))
                            put("remote_path", JsonPrimitive(remotePath))
                        }
                    },
                ),
            )
        }
    /**
     * Human-readable bytes with one decimal place above 1 KiB.
     *
     * UD-238: IEC binary units (KiB/MiB/GiB), so the suffix matches the
     * binary divisor. Numbers stay identical; only the label changed.
     */
    fun formatBytesBinary(bytes: Long): String = formatSizePrecise(bytes)

    fun severityFor(report: AuditReport): AuditSeverity {
        val quota = report.quota ?: return AuditSeverity.GREEN
        if (quota.used <= 0) return AuditSeverity.GREEN
        val delta = quota.used - report.trackedBytes
        if (delta <= 0) return AuditSeverity.GREEN
        val pct = delta.toDouble() / quota.used.toDouble()
        return when {
            pct > 0.25 -> AuditSeverity.RED
            pct >= 0.05 -> AuditSeverity.YELLOW
            else -> AuditSeverity.GREEN
        }
    }

    /**
     * Render the audit report as a fixed-shape block. Colour handling is kept
     * out of this function; callers can post-process with [AnsiHelper] if a TTY
     * is attached. The output layout matches the UD-316 ticket example.
     */
    fun formatAuditReport(report: AuditReport): String {
        val lines = mutableListOf<String>()
        val profileLine = "Profile:          ${report.profileName}  (${report.providerDisplayName})"
        lines.add(profileLine)

        if (report.quota != null) {
            val q = report.quota
            val quotaLine = "Remote quota:     ${formatBytesBinary(q.used)} used / ${formatBytesBinary(q.total)} total"
            lines.add(quotaLine)
        } else {
            lines.add("Remote quota:     unavailable (provider lacks QuotaExact capability) — DB-only stats")
        }

        lines.add(
            "Tracked in DB:    ${String.format(
                Locale.ROOT,
                "%,d",
                report.trackedFiles,
            )} entries, ${formatBytesBinary(report.trackedBytes)}",
        )

        if (report.quota != null) {
            val delta = report.quota.used - report.trackedBytes
            val deltaLabel =
                when {
                    delta <= 0 -> "Delta:            ${formatBytesBinary(
                        -delta,
                    )} in DB beyond reported remote quota (likely folders / trash)"
                    else -> "Delta:            ${formatBytesBinary(delta)} of remote not yet in state.db"
                }
            lines.add(deltaLabel)
            if (delta > 0 && report.pendingCursor != null) {
                lines.add("                  -> run `unidrive -p ${report.profileName} sync` to continue enumeration")
            }
        }

        lines.add("Non-hydrated:     ${String.format(Locale.ROOT, "%,d", report.nonHydrated)} entries waiting for download")

        lines.addAll(duplicateNameLines(report.duplicateNames))

        val cursorLine =
            if (report.pendingCursor != null) {
                "Pending cursor:   present (enumeration not complete)"
            } else {
                "Pending cursor:   none (enumeration complete)"
            }
        lines.add(cursorLine)

        lines.add("Last sync:        ${StatusCommand.formatLastSync(report.lastFullScan)}")

        for (field in report.extraFields) {
            lines.add("${field.label}:".padEnd(18) + field.value)
        }

        return lines.joinToString("\n")
    }
}
