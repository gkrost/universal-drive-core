package org.krost.unidrive.sync

import org.krost.unidrive.engine.localNameIssue
import java.nio.file.Files
import java.nio.file.Path

/**
 * Resolves a remote path (as received from cloud providers) against the sync root,
 * normalizing the result and rejecting any path that escapes the sync root via `..`
 * segments or that its `.`, `..` or empty segments make name another file inside it.
 * Throws [SecurityException] on traversal attempts.
 *
 * This is the single enforcement point for the "all local paths stay inside syncRoot"
 * invariant. All code that maps a remote path to a local [Path] must call this.
 */
fun safeResolveLocal(
    syncRoot: Path,
    remotePath: String,
): Path {
    val normalizedRoot = syncRoot.toAbsolutePath().normalize()
    val resolved = normalizedRoot.resolve(remotePath.removePrefix("/")).normalize()
    if (!resolved.startsWith(normalizedRoot)) {
        throw SecurityException(
            "Refusing path traversal: remotePath='$remotePath' resolves to '$resolved' " +
                "which escapes syncRoot='$normalizedRoot'",
        )
    }
    // A `.`, `..` or empty segment that stays inside the root still names another file than the text the
    // state, scope and ignore rules are keyed at (`/a/../victim.txt` is `<root>/victim.txt`).
    if (normalizedRoot.relativize(resolved).joinToString("/") != remotePath.trim('/')) {
        throw SecurityException("Refusing aliasing path: remotePath='$remotePath' resolves to '$resolved'")
    }
    // archive#171: the logical path is NFC, but a pre-existing on-disk file may be a
    // different Unicode form (NFD, e.g. a macOS-origin name) on a byte-preserving
    // filesystem. If the exact NFC path is absent, find the parent's child whose NFC
    // form matches so FS ops (upload read, isDirectory checks) reach the real bytes
    // instead of failing on the NFC spelling. The common case (NFC on disk) hits the
    // exact path and never scans. Returns the NFC path unchanged when no match exists
    // (a genuinely-new file: a later create/download writes the canonical NFC name).
    if (!Files.exists(resolved)) {
        val parent = resolved.parent
        val leaf = resolved.fileName?.toString()
        // Only a leaf with non-ASCII chars can have a differing Unicode form (NFC vs
        // NFD); a pure-ASCII name has no decomposed variant, so skip the O(n) parent
        // scan for it — that keeps a bulk download of ASCII-named files from going
        // O(n²) (every not-yet-created target would otherwise scan the growing dir).
        // A null leaf behaves like an empty one below: no non-ASCII chars, so the
        // NFC lookup is skipped for it.
        val nonAsciiLeafName = leaf.orEmpty().any { it.code > 0x7F }
        if (parent != null && nonAsciiLeafName && Files.isDirectory(parent)) {
            val leafNfc = PathNormalizer.nfc(leaf.orEmpty())
            val match =
                runCatching {
                    Files.newDirectoryStream(parent).use { ds ->
                        ds.firstOrNull { PathNormalizer.nfc(it.fileName.toString()) == leafNfc }
                    }
                }.getOrNull()
            if (match != null) return match
        }
    }
    return resolved
}

/**
 * archive#526: [safeResolveLocal] for row-driven passes (the pending-upload recovery, the delta's
 * resurrection arm). A name the filesystem cannot represent — a trailing space, creatable
 * through an extended-length path or a Linux tool — makes [Path.resolve] throw
 * [java.nio.file.InvalidPathException] on Windows, which aborted the whole sync from the
 * recovery loop. The row-driven passes skip such rows (null) instead; the scanner and the
 * plan function never see them (the walk's localNameIssue guard filters them first).
 */
fun safeResolveLocalOrNull(
    syncRoot: Path,
    remotePath: String,
): Path? =
    if (localNameIssue(remotePath) != null) {
        null
    } else {
        runCatching { safeResolveLocal(syncRoot, remotePath) }.getOrNull()
    }
