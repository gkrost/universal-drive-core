package org.krost.unidrive

import java.time.Duration
import java.time.Instant

data class RemoteVersion(
    val id: String,
    val modified: Instant?,
    val size: Long?,
    val author: String? = null,
    val current: Boolean = false,
    val archived: Instant? = null,
)

sealed class VersionRestoreOutcome {
    data class Restored(
        val path: String?,
    ) : VersionRestoreOutcome()

    data object NotAVersion : VersionRestoreOutcome()

    data object AlreadyCurrent : VersionRestoreOutcome()
}

data class VersionPruneOutcome(
    val trashed: List<RemoteVersion>,
    val skipped: List<RemoteVersion>,
)

// A prune that failed part-way: [completed] are already in the trash, [failed] is the one that threw, [unattempted] were never tried.
class VersionPruneException(
    val completed: List<RemoteVersion>,
    val failed: RemoteVersion,
    val unattempted: List<RemoteVersion>,
    val skipped: List<RemoteVersion>,
    cause: Throwable,
) : ProviderException("Prune stopped at version ${failed.id}: ${cause.message}", cause)

fun versionsToPrune(
    versions: List<RemoteVersion>,
    keep: Int?,
    olderThan: Duration?,
    now: Instant,
): List<RemoteVersion> {
    if (keep == null && olderThan == null) return emptyList()
    require(keep == null || keep >= 0) { "keep must be >= 0" }
    val older = versions.filter { !it.current }.sortedByDescending { it.archived ?: it.modified ?: Instant.MIN }
    val pastKeep = if (keep == null) older else older.drop(keep)
    if (olderThan == null) return pastKeep
    val cutoff = now.minus(olderThan)
    return pastKeep.filter { v -> (v.archived ?: v.modified)?.isBefore(cutoff) == true }
}
