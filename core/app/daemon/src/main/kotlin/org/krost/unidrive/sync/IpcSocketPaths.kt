package org.krost.unidrive.sync

import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.Os
import org.krost.unidrive.io.OwnerOnly
import java.nio.file.Files
import java.nio.file.Path

internal object IpcSocketPaths {
    // Unix socket paths hold 108 bytes including the trailing NUL.
    const val MAX_UNIX_SOCKET_PATH_BYTES = 107

    fun socketBaseName(profileName: String): String = FrozenNames.IPC_SOCKET_PREFIX + canonicalDiskName(profileName, diskNameDirectory()) + FrozenNames.IPC_SOCKET_SUFFIX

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
            // Keep the default folder's canonical name so the hydration cache folder does not move with UNIDRIVE_IPC_DIR.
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
            // Windows AF_UNIX sockets do not work in %LOCALAPPDATA% directly, only in %TEMP%.
            IpcSocketDir.ensureWindowsDir(tmpDir)
            return resolveAndMeta(dir, profileName, dir)
        }
        val uid = OwnerOnly.posixUid()
        if (dir == tmpDir.resolve(IpcSocketDir.posixFallbackName(uid))) IpcSocketDir.ensurePosixFallbackDir(tmpDir, uid)
        return resolveAndMeta(dir, profileName, dir)
    }

    fun defaultSocketDirectory(): Path = IpcSocketDir.overrideDirectory() ?: diskNameDirectory()

    // Always uses the default folder so the hydration cache folder does not move with UNIDRIVE_IPC_DIR.
    fun diskNameDirectory(): Path = ProfileDiskName.diskNameDirectory()

    // Recreates or re-verifies the socket's parent folder as owner-only.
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

    // Removes a dead daemon's socket and `.meta` sibling (needed after hard kills that skip IpcServer.close()).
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
