package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.ChangeState
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.time.Clock
import java.time.Instant
import java.time.format.DateTimeFormatter

/** How many " (n)" names keepBothCopyPath tries before it refuses. */
internal const val KEEP_BOTH_MAX_NAME_ATTEMPTS: Int = 1000

/**
 * archive#738: the keep-both side-copy path for [path] at [stamp]: `dir/stem.conflict-local-<stamp>.ext`, and
 * `dir/stem.conflict-local-<stamp> (n).ext` (n = 2, 3, …) while [isTaken] says the name is in use. The
 * extension is taken from the file name only, so a dot in a folder name never splits the path.
 * The stem is cut (archive#1091, on a code-point boundary) so the whole name stays within 255 UTF-16 units.
 * Throws [IllegalStateException] rather than reuse a taken name once [KEEP_BOTH_MAX_NAME_ATTEMPTS] are spent.
 */
internal fun keepBothCopyPath(
    path: String,
    stamp: String,
    isTaken: (String) -> Boolean,
): String {
    val cut = path.lastIndexOf('/')
    val dir = if (cut >= 0) path.substring(0, cut + 1) else ""
    val leaf = path.substring(cut + 1)
    val ext = leaf.substringAfterLast(".", "")
    val stem = if (ext.isNotEmpty()) leaf.substringBeforeLast(".") else leaf
    val dotExt = if (ext.isNotEmpty()) ".$ext" else ""
    for (n in 1..KEEP_BOTH_MAX_NAME_ATTEMPTS) {
        val counter = if (n == 1) "" else " ($n)"
        val tail = ".conflict-local-$stamp$counter$dotExt"
        val candidate = "$dir${org.krost.unidrive.io.NameLimit.fitStem(stem, tail.length)}$tail"
        if (!isTaken(candidate)) return candidate
    }
    error("no free keep-both copy name for $path after $KEEP_BOTH_MAX_NAME_ATTEMPTS attempts")
}

// archive#738: the stamp carries seconds, and keepBothCopyPath adds a " (2)" counter when the name is
// still taken, so a second conflict on the same file never lands on the first one's copy.
internal fun conflictStamp(clock: Clock): String =
    DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss").withZone(clock.zone).format(Instant.now(clock))

/** Moves the file at [localPath] aside as a journalled conflict-local copy; its path, or null when no file is there. */
fun PlaceholderManager.keepAsideAsConflictCopy(
    path: String,
    localPath: Path,
    db: StateDatabase,
    conflictLog: ConflictLog?,
    clock: Clock = Clock.systemDefaultZone(),
    remoteState: ChangeState = ChangeState.MODIFIED,
    around: (conflictPath: String, move: () -> Unit) -> Unit = { _, move -> move() },
): String? {
    if (!Files.isRegularFile(localPath)) return null
    val conflictPath =
        keepBothCopyPath(path, conflictStamp(clock)) { candidate ->
            Files.exists(resolveLocal(candidate), LinkOption.NOFOLLOW_LINKS) || db.getEntry(candidate) != null
        }
    around(conflictPath) { Files.move(localPath, resolveLocal(conflictPath)) }
    conflictLog?.record(
        path = path,
        localState = ChangeState.MODIFIED.name,
        remoteState = remoteState.name,
        policy = "KEEP_BOTH",
        loserFile = null,
    )
    return conflictPath
}
