package org.krost.unidrive.sync

import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.Os
import org.krost.unidrive.io.OwnerOnly
import java.nio.file.Files
import java.nio.file.Path

/**
 * Where a profile's IPC socket lies and what it is called: the folder, the on-disk name, the `.meta` sidecar of a hashed
 * name. [IpcServer]'s companion forwards to it (its size is ratcheted, gkrost/unidrive-cli#534); nothing here is new except
 * the configured folder and [restoreSocketDirectory] of gkrost/unidrive-cli#794.
 *
 * The canonical-name rule itself ([canonicalDiskName], [diskNameDirectory]) moved to the engine core's
 * [ProfileDiskName] (#265 E1), which the hydration cache layout shares; the members here delegate.
 */
internal object IpcSocketPaths {
    // A unix socket path holds 108 bytes with its terminating NUL; a longer one cannot be bound.
    const val MAX_UNIX_SOCKET_PATH_BYTES = 107

    fun socketBaseName(profileName: String): String = FrozenNames.IPC_SOCKET_PREFIX + canonicalDiskName(profileName, diskNameDirectory()) + FrozenNames.IPC_SOCKET_SUFFIX

    /** archive#135: the one canonical on-disk name for a profile — see [ProfileDiskName.canonicalDiskName]. */
    fun canonicalDiskName(profileName: String): String = ProfileDiskName.canonicalDiskName(profileName)

    fun canonicalDiskName(
        profileName: String,
        socketDirectory: Path,
    ): String = ProfileDiskName.canonicalDiskName(profileName, socketDirectory)

    fun defaultSocketPath(profileName: String): Path =
        defaultSocketPath(
            profileName,
            Path.of(System.getProperty("java.io.tmpdir")),
            Os.isWindows(),
            IpcSocketDir.overrideDirectory(),
        )

    fun defaultSocketPath(
        profileName: String,
        tmpDir: Path,
        windows: Boolean,
        override: Path?,
    ): Path {
        if (override != null) {
            // gkrost/unidrive-cli#794: a folder the user chose (UNIDRIVE_IPC_DIR), checked like the default one. The
            // file name is still the one of the default folder, so the hydration cache folder named after it does not move.
            IpcSocketDir.ensureOverrideDir(override, windows)
            val path = resolveAndMeta(override, profileName, ProfileDiskName.legacySocketDirectory(tmpDir, windows))
            val pathBytes = path.toString().toByteArray(Charsets.UTF_8).size
            check(pathBytes <= MAX_UNIX_SOCKET_PATH_BYTES) {
                "The IPC socket path $path is $pathBytes bytes; a unix socket path holds at most " +
                    "$MAX_UNIX_SOCKET_PATH_BYTES bytes. Point ${IpcSocketDir.OVERRIDE_ENV} at a shorter folder."
            }
            return path
        }
        val dir = ProfileDiskName.legacySocketDirectory(tmpDir, windows)
        if (windows) {
            // Windows AF_UNIX sockets don't work in %LOCALAPPDATA% directly
            // but do work in %TEMP% (which is %LOCALAPPDATA%\Temp)
            IpcSocketDir.ensureWindowsDir(tmpDir)
            return resolveAndMeta(dir, profileName, dir)
        }
        // Linux / macOS: /run/user/$UID/, else the per-user folder in the temp dir
        // (a fixed name, so clients find the socket there too).
        val uid = OwnerOnly.posixUid()
        if (dir == tmpDir.resolve(IpcSocketDir.posixFallbackName(uid))) IpcSocketDir.ensurePosixFallbackDir(tmpDir, uid)
        return resolveAndMeta(dir, profileName, dir)
    }

    /** The folder of the socket files: the one [IpcSocketDir.OVERRIDE_ENV] names, else the default one. */
    fun defaultSocketDirectory(): Path = IpcSocketDir.overrideDirectory() ?: diskNameDirectory()

    /**
     * The default folder, whatever [IpcSocketDir.OVERRIDE_ENV] says: the folder the canonical on-disk name of a profile is
     * measured against ([canonicalDiskName]), so the hydration cache folder of a profile does not move with the socket.
     */
    fun diskNameDirectory(): Path = ProfileDiskName.diskNameDirectory()

    /**
     * Makes sure the folder of [socketPath] is there again (a temp cleanup took it, gkrost/unidrive-cli#794): made private like at
     * start. One that is there is checked like at start too (gkrost/unidrive-cli#926 S2: someone else may have made it meanwhile).
     */
    fun restoreSocketDirectory(
        socketPath: Path,
        windows: Boolean = Os.isWindows(),
        ops: IpcSocketDir.PosixDirOps = IpcSocketDir.RealPosixDirOps,
    ) {
        val dir = socketPath.parent ?: return
        if (windows) {
            IpcSocketDir.ensureWindowsFolder(dir)
            return
        }
        dir.parent?.let { Files.createDirectories(it) }
        IpcSocketDir.ensurePosixFolder(dir, OwnerOnly.posixUid(), ops)
    }

    private fun resolveAndMeta(
        dir: Path,
        profileName: String,
        nameDir: Path,
    ): Path {
        val result = dir.resolve(FrozenNames.IPC_SOCKET_PREFIX + canonicalDiskName(profileName, nameDir) + FrozenNames.IPC_SOCKET_SUFFIX)
        // Write .meta file when name was hashed so UI can recover the profile name
        if (result.fileName.toString() != FrozenNames.IPC_SOCKET_PREFIX + profileName + FrozenNames.IPC_SOCKET_SUFFIX) {
            IpcSocketFiles.writeMetaFile(result, profileName)
        }
        return result
    }
}

/** The socket file and its `.meta` sidecar as files (split from [IpcSocketPaths] for its function count). */
internal object IpcSocketFiles {
    fun writeMetaFile(
        socketPath: Path,
        profileName: String,
    ) {
        Files.writeString(metaPathFor(socketPath), "$profileName\n")
    }

    fun metaPathFor(socketPath: Path): Path = socketPath.resolveSibling("${socketPath.fileName}.meta")

    fun deleteSocketFiles(socketPath: Path) {
        runCatching { Files.deleteIfExists(socketPath) }
        runCatching { Files.deleteIfExists(metaPathFor(socketPath)) }
    }

    /**
     * archive#419: remove the socket file at [socketPath] and its `.meta` sibling after the
     * daemon that owned them is gone, ignoring failures. [IpcServer.close] never runs when the
     * daemon is hard-killed (`daemon stop` on Windows is TerminateProcess, which skips
     * shutdown hooks), so `daemon stop` calls this once the process has exited. A socket
     * that still accepts a connection belongs to a live daemon and is left alone —
     * the same probe the server's start uses.
     */
    fun removeStaleSocketFiles(socketPath: Path) {
        // Other IOExceptions abort via runCatching: never delete a socket we can't classify.
        runCatching {
            when (IpcStaleSocket.removeIfStale(socketPath)) {
                IpcStaleSocket.Outcome.ABSENT, IpcStaleSocket.Outcome.REMOVED -> Files.deleteIfExists(metaPathFor(socketPath))
                else -> Unit // Live, changed, or unclassified: leave its metadata alone.
            }
        }
    }
}
