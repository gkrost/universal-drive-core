package org.krost.unidrive.cli

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.http.Priority
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.engine.RemoteErrors
import org.krost.unidrive.engine.RemoteOperationGuard
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthException
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.StateDatabase
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.Parameters
import picocli.CommandLine.ParentCommand
import java.nio.file.Files
import java.time.Instant
import java.util.concurrent.Callable

/**
 * Lists a remote folder, no recursion. With a daemon it asks its state.db view (`hydration.list`), the one the
 * mount serves, so the two never contradict each other; `unidrive refresh` updates it. Without one it asks the
 * provider live.
 */
@Command(name = "ls", description = ["List children of a remote folder (no recursion)"], mixinStandardHelpOptions = true)
class LsCommand : Callable<Int> {
    @ParentCommand
    lateinit var parent: Main

    @Parameters(index = "0", arity = "0..1", defaultValue = "/", description = ["Remote path to list (default: /)"])
    lateinit var path: String

    @Option(
        names = ["--live"],
        description = [
            "Force a live provider query even when a daemon is running. By default " +
                "ls reads the daemon's state.db view (the same source the mount serves) " +
                "so the two surfaces stay consistent.",
        ],
    )
    var live: Boolean = false

    override fun call(): Int {
        val normalized = normalizeLsPath(path)
        val profile = parent.resolveCurrentProfile()
        val config = parent.loadSyncConfig()
        val socketPath = IpcServer.defaultSocketPath(profile.name)

        // Only a daemon's view is the mount view (lock-pid modeToken): a `sync --watch` binds the same socket, but ls
        // then lists live. --live opts out.
        if (!live && daemonHoldsLock(parent.providerConfigDir()) && Files.exists(socketPath)) {
            val endpoint = IpcEndpoint(socketPath, parent.providerConfigDir(), profile.name)
            val entries = queryDaemonView(endpoint, normalized)
            if (entries != null) {
                val view = resolveDaemonView(normalized, entries) { queryDaemonView(endpoint, it) }
                // Undecidable (the daemon shut down between the two round trips): the live query answers.
                serveDaemonView(normalized, view)?.let { return it }
            }
            // The query failed (stale socket, shutdown): list live.
        }

        val provider = parent.createProvider()
        val listing =
            try {
                runBlocking(Priority.Foreground) {
                    provider.authenticateOrSignIn()
                    listLive(provider, normalized)
                }
            } catch (e: AuthenticationException) {
                parent.handleAuthError(e, provider)
                return 1
            } finally {
                provider.close()
            }
        // The provider's folder listings are not read-your-writes; the note goes to stderr.
        if (live) System.err.println(LIVE_LISTING_NOTE)
        if (listing == null) return noSuchPath(normalized)
        // The daemon's own guard, so the live listing marks what the daemon's marks.
        val dbFile = parent.providerConfigDir().resolve("state.db")
        // Read-only: a writing open would commit on every listing and fail on a read-only file. An unstamped file is
        // refused; ls then lists without exclusion marks (initializeReadOnly closes its connection).
        val db =
            if (Files.exists(dbFile)) {
                runCatching { StateDatabase(dbFile, readOnly = true).also { it.initialize() } }.getOrNull()
            } else {
                null
            }
        try {
            val guard =
                cliExclusionGuard(config, profile.name, profile.mode, db = db, lost = { path -> db?.getEntry(path)?.let { !it.isFolder && it.isPendingUpload } == true }) { path ->
                    db?.getEntry(path)?.let { !it.isFolder && it.remoteId != null } == true
                }
            printChildren(listing, guard)
        } finally {
            db?.close()
        }
        return 0
    }

    /**
     * Returns the exit code, or null for [DaemonLsView.Undecidable]. A stderr note says the listing comes from the
     * daemon; stdout stays the listing alone for scripts.
     */
    internal fun serveDaemonView(
        normalized: String,
        view: DaemonLsView,
    ): Int? {
        if (view == DaemonLsView.Undecidable) return null
        System.err.println(DAEMON_VIEW_NOTE)
        return when (view) {
            is DaemonLsView.Listing -> 0.also { printDaemonEntries(view.entries) }
            is DaemonLsView.SelfFile -> 0.also { printDaemonEntries(listOf(view.entry)) }
            else -> noSuchPath(normalized)
        }
    }

    private fun noSuchPath(normalized: String): Int {
        System.err.println("ls: no such remote path: $normalized")
        return 1
    }

    /** The direct children of [normalized] in the daemon's view; null when it cannot be reached or refuses. */
    internal fun queryDaemonView(
        endpoint: IpcEndpoint,
        normalized: String,
        timeoutMs: Long = DAEMON_VIEW_TIMEOUT_MS,
    ): List<ViewEntryParsed>? {
        // "/" and "" both mean root.
        val prefix = if (normalized == "/") "" else normalized
        return try {
            // Read scope (docs/dev/specs/ipc-authentication.md). buildJsonObject escapes what would end the request line.
            val request = buildJsonObject { put("verb", "hydration.list"); put("prefix", prefix) }.toString()
            // No answer in time is no view.
            val line = (ipcRequest(endpoint, IpcAuth.Scope.READ, request, timeoutMs) as? IpcReply.Line)?.text
            val reply = line?.asJsonObjectOrNull()
            if (reply?.isOkReply() != true) return null
            parseListEntries(reply)
        } catch (e: IpcAuthException) {
            // Unauthenticated: the live query still answers.
            System.err.println("ls: ${e.message}; listing live instead")
            null
        } catch (e: java.io.IOException) {
            null
        }
    }

    private fun printDaemonEntries(entries: List<ViewEntryParsed>) {
        if (entries.isEmpty()) return
        val sorted =
            entries.sortedWith(
                compareByDescending<ViewEntryParsed> { it.isFolder }.thenBy { it.basename().lowercase() },
            )
        val nameWidth =
            sorted.maxOf { displayName(it.basename(), it.isFolder, it.excluded).length }.coerceAtMost(60)
        for (item in sorted) {
            val displayName = displayName(item.basename(), item.isFolder, item.excluded)
            val size = if (item.isFolder) "" else CliProgressReporter.formatSize(item.size)
            // ISO-8601, as the live path's.
            val mtime = if (item.mtimeMs > 0) Instant.ofEpochMilli(item.mtimeMs).toString() else "-"
            println("%-${nameWidth}s  %10s  %s".format(displayName, size, mtime))
        }
    }

    private fun ViewEntryParsed.basename(): String = path.substringAfterLast('/')

    private fun printChildren(children: List<CloudItem>, guard: RemoteOperationGuard) {
        if (children.isEmpty()) return
        // Folders first, then by name, as the Reconciler walks them.
        val sorted =
            children.sortedWith(
                compareByDescending<CloudItem> { it.isFolder }.thenBy { it.name.lowercase() },
            )
        val nameWidth =
            sorted.maxOf {
                displayName(it.name, it.isFolder, guard.isExcludedPath(it.path, it.isFolder)).length
            }.coerceAtMost(60)
        for (item in sorted) {
            val displayName = displayName(item.name, item.isFolder, guard.isExcludedPath(item.path, item.isFolder))
            val size = if (item.isFolder) "" else CliProgressReporter.formatSize(item.size)
            val mtime = item.modified?.toString() ?: "-"
            println("%-${nameWidth}s  %10s  %s".format(displayName, size, mtime))
        }
    }

    companion object {
        /** For a listing from the daemon's view. */
        internal const val DAEMON_VIEW_NOTE = "ls: (daemon view; --live asks the cloud)"

        /** For `--live`: the cloud's listing can trail what the mount just wrote. */
        internal const val LIVE_LISTING_NOTE =
            "ls: (live listing from the provider; right after a write or a delete it can lag minutes behind what the mount shows)"

        /** Root-absolute, no trailing slash, as state.db paths are (`foo/` would otherwise read as missing). */
        internal fun normalizeLsPath(path: String): String =
            (if (path.startsWith("/")) path else "/$path").trimEnd('/').ifEmpty { "/" }

        internal fun displayName(name: String, isFolder: Boolean, excluded: Boolean): String {
            val baseName = if (isFolder) "$name/" else name
            return if (excluded) "$baseName [excluded]" else baseName
        }

        /** What `ls` prints when the daemon's view is reachable. */
        internal sealed interface DaemonLsView {
            /** May be empty: an existing folder. */
            data class Listing(val entries: List<ViewEntryParsed>) : DaemonLsView

            /** The path is a file: list that one entry. */
            data class SelfFile(val entry: ViewEntryParsed) : DaemonLsView

            /** The parent view is enumerated and lacks the path. */
            data object NoSuchPath : DaemonLsView

            /** The parent query failed: list live. */
            data object Undecidable : DaemonLsView
        }

        /**
         * `hydration.list` answers a missing path like an empty folder, so an empty non-root listing is checked against
         * the parent's view. During a first enumeration an existing path can report as missing; `--live` escapes.
         */
        internal fun resolveDaemonView(
            normalized: String,
            children: List<ViewEntryParsed>,
            parentQuery: (String) -> List<ViewEntryParsed>?,
        ): DaemonLsView =
            when {
                children.isNotEmpty() || normalized == "/" -> DaemonLsView.Listing(children)
                else -> {
                    val parent = parentQuery(normalized.substringBeforeLast('/').ifEmpty { "/" })
                    val self = parent?.find { it.path == normalized }
                    when {
                        parent == null -> DaemonLsView.Undecidable
                        self == null -> DaemonLsView.NoSuchPath
                        self.isFolder -> DaemonLsView.Listing(children)
                        else -> DaemonLsView.SelfFile(self)
                    }
                }
            }

        /**
         * Live listing, or null when the path does not exist. A file lists as itself. Empty non-root listings (localfs
         * gives one for a missing path), not-found errors (Internxt) and OneDrive's 422 `notSupported` for a file are
         * confirmed with [CloudProvider.getMetadata]; a folder that answers the 422 fails with it, never lists empty.
         */
        @Suppress("TooGenericExceptionCaught") // classified by RemoteErrors.isNotFound/isNotAFolder, anything else is rethrown unchanged
        internal suspend fun listLive(
            provider: CloudProvider,
            normalized: String,
        ): List<CloudItem>? {
            var notAFolder: Exception? = null
            val children =
                try {
                    provider.listChildren(normalized)
                } catch (e: Exception) {
                    if (normalized == "/" || !(RemoteErrors.isNotFound(e) || RemoteErrors.isNotAFolder(e))) throw e
                    if (RemoteErrors.isNotAFolder(e)) notAFolder = e
                    null
                }
            if (normalized == "/" || !children.isNullOrEmpty()) return children
            val self = metadataOrNull(provider, normalized) ?: return null
            if (children == null) {
                if (!self.isFolder) return listOf(self)
                notAFolder?.let { throw it }
                return emptyList()
            }
            return if (self.isFolder) children else listOf(self)
        }

        // null when the provider says the path does not exist.
        @Suppress("TooGenericExceptionCaught") // classified by RemoteErrors.isNotFound, anything else is rethrown unchanged
        private suspend fun metadataOrNull(
            provider: CloudProvider,
            normalized: String,
        ): CloudItem? =
            try {
                provider.getMetadata(normalized)
            } catch (e: Exception) {
                if (RemoteErrors.isNotFound(e)) null else throw e
            }

        // Entry shape of serialiseListEntries in HydrationIpcHandler. Fields after `folder` are additive and only
        // `excluded` is read, so old and new daemons both parse.

        /**
         * The `entries` of a `hydration.list` ok reply; an incomplete entry is skipped. Throws
         * [kotlinx.serialization.SerializationException] when [reply] is not JSON.
         */
        fun parseListEntries(reply: String): List<ViewEntryParsed> =
            parseListEntries(Json.parseToJsonElement(reply) as? JsonObject ?: return emptyList())

        internal fun parseListEntries(reply: JsonObject): List<ViewEntryParsed> =
            (reply["entries"] as? JsonArray).orEmpty().mapNotNull { element ->
                val entry = element as? JsonObject ?: return@mapNotNull null
                ViewEntryParsed(
                    path = entry.string("path") ?: return@mapNotNull null,
                    size = entry.long("size") ?: return@mapNotNull null,
                    mtimeMs = entry.long("mtime_ms") ?: return@mapNotNull null,
                    isFolder = entry.boolean("folder") ?: return@mapNotNull null,
                    excluded = entry.boolean("excluded") == true,
                )
            }

        private fun JsonObject.string(key: String): String? = (this[key] as? JsonPrimitive)?.takeIf { it.isString }?.content

        private fun JsonObject.long(key: String): Long? = (this[key] as? JsonPrimitive)?.takeUnless { it.isString }?.longOrNull

        private fun JsonObject.boolean(key: String): Boolean? = (this[key] as? JsonPrimitive)?.takeUnless { it.isString }?.booleanOrNull

        /** Public so the parser is testable without IPC. */
        data class ViewEntryParsed(
            val path: String,
            val size: Long,
            val mtimeMs: Long,
            val isFolder: Boolean,
            val excluded: Boolean = false,
        )
    }
}

/** Wait for the `hydration.list` reply; then `ls` lists live. */
internal const val DAEMON_VIEW_TIMEOUT_MS = 30_000L

/** True only for a daemon (lock-pid `modeToken`): a `sync --watch` binds the same socket but serves no view. */
internal fun daemonHoldsLock(configDir: java.nio.file.Path): Boolean {
    val lockFile = configDir.resolve(".lock")
    val pidFile = lockFile.resolveSibling("${lockFile.fileName}.pid")
    return (readLockPid(pidFile) as? LockPidReadResult.Present)?.contents?.modeToken == "daemon"
}
