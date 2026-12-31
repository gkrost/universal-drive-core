package org.krost.unidrive.cli

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.http.Priority
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.addJsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.ProviderException
import org.krost.unidrive.RemoteItemNotFoundException
import org.krost.unidrive.TrashEmptyOutcome
import org.krost.unidrive.TrashItem
import org.krost.unidrive.TrashRestoreOutcome
import org.krost.unidrive.restoreTrashItem
import org.krost.unidrive.io.formatSize
import org.krost.unidrive.sync.TrashManager
import picocli.CommandLine
import picocli.CommandLine.*
import picocli.CommandLine.Model.CommandSpec
import java.util.concurrent.Callable

/**
 * Two different trashes live behind this command, and the verbs say which one they mean (#500):
 *
 * - The local emulation (`TrashManager` on the profile's sync root) — what `trash list|restore|purge` have always
 *   meant. It holds what unidrive itself staged aside, it is per-machine, and it never touches the provider.
 * - The provider's own trash — `trash list --remote` and `trash purge --remote` (`--all`, or `--id`/`--path` for
 *   single items). Deleting through sync moves items there, and on Internxt it counts toward the quota, so the
 *   provider trash is what `trash purge` alone used to suggest and never was. It reaches the provider directly
 *   (`ls --live`'s route, no daemon needed): the daemon keeps no rows for trashed items, so its mount state has
 *   nothing to keep true while the provider's trash changes.
 */
@Command(
    name = "trash",
    description = ["Manage trashed files (the local emulation; --remote reaches the provider's own trash)"],
    mixinStandardHelpOptions = true,
    subcommands = [TrashListCommand::class, TrashRestoreCommand::class, TrashPurgeCommand::class],
)
class TrashCommand : Runnable {
    @ParentCommand
    lateinit var parent: Main

    override fun run() {
        parent.spec
            .commandLine()
            .subcommands["trash"]!!
            .usage(System.out)
    }
}

@Command(name = "list", description = ["List trashed files (local emulation; --remote: the provider's own trash)"], mixinStandardHelpOptions = true)
class TrashListCommand : Callable<Int> {
    @ParentCommand
    lateinit var parent: TrashCommand

    @Option(
        names = ["--remote"],
        description = ["List the provider's own trash (the items deleting through sync moved there), not the local emulation"],
    )
    var remote: Boolean = false

    @Spec
    lateinit var spec: CommandSpec

    @Option(names = ["--json"], description = ["With --remote: print the trash (or the refusal) as one JSON object on stdout"])
    var json: Boolean = false

    override fun call(): Int {
        if (json && !remote) throw ParameterException(spec.commandLine(), "--json answers the provider's trash; pass --remote")
        if (json) return jsonReply { remoteTrashListJson(withRemoteTrashProvider(parent.parent, resolveFirst = true) { it.listTrash().orRemoteTrashRefusal() }) }
        if (!remote) {
            val config = parent.parent.loadSyncConfig()
            val manager = TrashManager(config.syncRoot)
            val items = manager.list()
            if (items.isEmpty()) {
                println("Trash is empty.")
                return 0
            }
            println("%-25s  %-10s  %s".format("Deleted", "Size", "Path"))
            println("-".repeat(70))
            for (item in items) {
                println("%-25s  %-10s  %s".format(item.timestamp, formatSize(item.sizeBytes), item.originalPath))
            }
            println("\n${items.size} item(s), ${formatSize(items.sumOf { it.sizeBytes })} total")
            return 0
        }
        val items = withRemoteTrashProvider(parent.parent) { it.listTrash().orRemoteTrashRefusal() }
        if (items.isEmpty()) {
            println("Remote trash is empty.")
            return 0
        }
        val deletedFormat = java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
        println("%-6s  %-10s  %-25s  %-38s  %s".format("Kind", "Size", "Deleted", "Id", "Name"))
        println("-".repeat(100))
        for (item in items) {
            println(
                "%-6s  %-10s  %-25s  %-38s  %s".format(
                    if (item.isFolder) "folder" else "file",
                    item.sizeBytes?.let { formatSize(it) } ?: "-",
                    item.deletedAtMs?.let {
                        java.time.Instant.ofEpochMilli(it).atZone(java.time.ZoneId.systemDefault()).format(deletedFormat)
                    } ?: "-",
                    item.id,
                    item.name,
                ),
            )
        }
        val sized = items.sumOf { it.sizeBytes ?: 0L }
        println("\n${items.size} item(s)${if (sized > 0) ", ${formatSize(sized)} in the files" else ""}")
        return 0
    }

    // UD-006: formatSize lifted to org.krost.unidrive.io.ByteFormatter.kt.
    // Previous body used "${bytes}KiB" (no space); migrated to canonical
    // "${bytes} KiB" (space-separated) to match the rest of the project.
    // Column width %-10s above still fits the longest expected output
    // ("1023 B" / "999 GiB").
}

@Command(
    name = "restore",
    description = ["Restore a trashed file (local emulation); --remote puts an item of the provider's own trash back where it was"],
    mixinStandardHelpOptions = true,
)
class TrashRestoreCommand : Callable<Int> {
    @ParentCommand
    lateinit var parent: TrashCommand

    @Spec
    lateinit var spec: CommandSpec

    @Parameters(
        index = "0",
        description = ["Original path to restore; with --remote: the trash item's id (`trash list --remote`) or its original path"],
    )
    lateinit var path: String

    @Option(
        names = ["--remote"],
        description = ["Restore from the provider's own trash to the folder the item was trashed from (#664), not the local emulation"],
    )
    var remote: Boolean = false

    @Option(names = ["-y", "--yes"], description = ["With --remote: do not ask before restoring (for scripts)"])
    var yes: Boolean = false

    @Option(
        names = ["--json"],
        description = ["With --remote: print the result (or the refusal) as one JSON object on stdout; never asks, so it needs --yes"],
    )
    var json: Boolean = false

    /** The system console as the asker; a test seam, like TrashPurgeCommand's. */
    internal var console: () -> ((String) -> Boolean)? = { systemConsoleConfirm() }

    override fun call(): Int {
        if (!remote) {
            if (json || yes) throw ParameterException(spec.commandLine(), "--json/--yes answer the provider's trash; pass --remote")
            val config = parent.parent.loadSyncConfig()
            val manager = TrashManager(config.syncRoot)
            if (manager.restore(path)) {
                println("Restored: $path")
                return 0
            }
            System.err.println("Not found in trash: $path")
            return 1
        }
        if (json) return jsonReply { remoteRestoreJson(restoreRemote()) }
        println("Restored: ${restoreRemote().path ?: path}")
        return 0
    }

    /** Restores the item the argument names, behind the consent; every refusal is a [LifecycleError]. */
    private fun restoreRemote(): TrashRestoreOutcome.Restored =
        withRemoteTrashProvider(parent.parent, resolveFirst = json, restoring = true) { provider ->
            // A provider that cannot restore is refused before any lookup or prompt can hide that behind not_in_trash or a consent.
            if (Capability.RemoteTrashRestore !in provider.capabilities()) throw LifecycleError("remote_trash_restore_unsupported", RESTORE_UNSUPPORTED)
            // A provider with no listing of its trash (OneDrive) restores by the id alone: the id is the argument, nothing to look up.
            val listed = Capability.RemoteTrash in provider.capabilities()
            if (!listed && path.startsWith("/")) throw LifecycleError("remote_trash_unsupported", "the provider of this profile lists no trash to find '$path' in; name the item by its id")
            val item = if (!listed) TrashItem(id = path, isFolder = false, name = path) else if (path.startsWith("/")) byOriginalPath(provider, provider.listTrash().orRemoteTrashRefusal()) else byId(provider.listTrash().orRemoteTrashRefusal())
            requireConsent("Restore the ${if (item.isFolder) "folder" else "file"} '${item.name}' from the provider's trash to the folder it was trashed from?")
            when (val outcome = restoreTrashItem(provider, item.id)) {
                is TrashRestoreOutcome.Restored -> outcome
                else -> throw remoteRestoreRefusal(outcome, item)
            }
        }

    private fun byId(items: List<TrashItem>): TrashItem =
        items.singleOrNull { it.id == path }
            ?: throw LifecycleError("not_in_trash", "id '$path' is not in the provider's trash; see `trash list --remote`")

    // The original path names the folder the item was trashed from and its name there; the folder must be live to be found.
    private suspend fun byOriginalPath(
        provider: CloudProvider,
        items: List<TrashItem>,
    ): TrashItem {
        val trimmed = path.trimEnd('/')
        val parentId = liveFolderId(provider, trimmed.substringBeforeLast('/').ifEmpty { "/" })
        val name = trimmed.substringAfterLast('/')
        val found = items.filter { parentId != null && it.name == name && it.originalParentId == parentId }
        if (found.size == 1) return found[0]
        throw when {
            parentId == null -> LifecycleError("not_in_trash", "no trash item was trashed from '$path': its folder is not live; restore that first, or name the item by id")
            found.isEmpty() -> LifecycleError("not_in_trash", "no trash item was trashed from '$path'; see `trash list --remote`")
            else -> LifecycleError("ambiguous_name", "${found.size} trash items were trashed from '$path' (${found.joinToString(", ") { it.id }}); restore one by id")
        }
    }

    // The id of the live folder at [folder], null when there is none; an unreachable provider is not "no folder".
    private suspend fun liveFolderId(
        provider: CloudProvider,
        folder: String,
    ): String? =
        try {
            provider.getMetadata(folder).id
        } catch (_: RemoteItemNotFoundException) {
            null
        }

    private fun requireConsent(question: String) {
        if (yes) return
        val confirm =
            (if (json) null else console()) ?: throw LifecycleError(
                "confirmation_required",
                "restoring from the remote trash needs a confirmation: run this on a console, or pass --yes",
            )
        if (!confirm(question)) throw LifecycleError("cancelled", "nothing was restored")
    }
}

@Command(
    name = "purge",
    description = ["Purge old trash entries (local emulation); --remote empties or purges the provider's own trash for good"],
    mixinStandardHelpOptions = true,
)
class TrashPurgeCommand : Callable<Int> {
    @ParentCommand
    lateinit var parent: TrashCommand

    @Spec
    lateinit var spec: CommandSpec

    @Option(names = ["--all"], description = ["With --remote: empty the provider's whole trash. Without: purge all local entries, ignoring retention"])
    var purgeAll: Boolean = false

    @Option(
        names = ["--retention-days"],
        description = ["Override the profile's trash_retention_days (default: the configured value); local emulation only"],
    )
    var retentionDays: Int? = null

    @Option(
        names = ["--remote"],
        description = ["Act on the provider's own trash for good (Internxt's counts toward the quota), not the local emulation"],
    )
    var remote: Boolean = false

    @Option(
        names = ["--id"],
        description = ["Purge the trash item with this id (repeatable; ids are what `trash list --remote` prints)"],
        arity = "1",
    )
    var ids: List<String> = emptyList()

    @Option(
        names = ["--path"],
        description = ["Purge the trash item with this name (repeatable; a name several items share is refused)"],
        arity = "1",
    )
    var paths: List<String> = emptyList()

    @Option(
        names = ["--expected-count"],
        description = ["With --remote --all: delete nothing unless the trash holds this many items (`count` of `trash list --remote --json`)"],
    )
    var expectedCount: Int? = null

    @Option(
        names = ["--expected-bytes"],
        description = ["With --remote --all: delete nothing unless the files in the trash add up to this size (`file_bytes` of `trash list --remote --json`)"],
    )
    var expectedBytes: Long? = null

    @Option(names = ["-y", "--yes"], description = ["Do not ask before purging (for scripts)"])
    var yes: Boolean = false

    @Option(
        names = ["--json"],
        description = ["With --remote: print the result (or the refusal) as one JSON object on stdout; never asks, so it needs --yes"],
    )
    var json: Boolean = false

    /** The system console as the asker; a test seam, like RmCommand's. */
    internal var console: () -> ((String) -> Boolean)? = { systemConsoleConfirm() }

    override fun call(): Int {
        retentionDays?.let {
            if (it < 0) {
                throw ParameterException(
                    spec.commandLine(),
                    "--retention-days must be >= 0 (got $it)",
                )
            }
        }
        if (json && !remote) throw ParameterException(spec.commandLine(), "--json answers the provider's trash; pass --remote")
        val expected = listOfNotNull(expectedCount?.toLong(), expectedBytes)
        if (expected.isNotEmpty() && !(remote && purgeAll)) {
            throw ParameterException(spec.commandLine(), "--expected-count/--expected-bytes guard the empty of the provider's trash; pass --remote --all")
        }
        if (expected.any { it < 0 }) {
            throw ParameterException(spec.commandLine(), "--expected-count/--expected-bytes must be >= 0")
        }
        if (!remote) {
            if (ids.isNotEmpty() || paths.isNotEmpty()) {
                throw ParameterException(spec.commandLine(), "--id/--path act on the provider's trash; pass --remote")
            }
            val config = parent.parent.loadSyncConfig()
            val manager = TrashManager(config.syncRoot)
            if (purgeAll) {
                manager.purgeAll()
                println("All trash purged.")
            } else {
                val days = retentionDays ?: config.trashRetentionDays
                manager.purge(days)
                println("Purged entries older than $days days (${if (retentionDays != null) "--retention-days" else "trash_retention_days"}).")
            }
            return 0
        }
        if (retentionDays != null) {
            throw ParameterException(spec.commandLine(), "--retention-days is the local emulation's knob; the provider's trash has no retention override here")
        }
        if (purgeAll && (ids.isNotEmpty() || paths.isNotEmpty())) {
            throw ParameterException(spec.commandLine(), "--all empties the whole remote trash; drop it to purge the --id/--path items only")
        }
        if (!purgeAll && ids.isEmpty() && paths.isEmpty()) {
            throw ParameterException(spec.commandLine(), "--remote needs a target: --all, or --id/--path")
        }
        if (json) return jsonReply { purgeRemote().json() }
        println(purgeRemote().consoleLine())
        return 0
    }

    /** Purges what the options name from the provider's trash, behind the consent; every refusal is a [LifecycleError]. */
    private fun purgeRemote(): RemotePurgeResult =
        withRemoteTrashProvider(parent.parent, resolveFirst = json) { provider ->
            val items = provider.listTrash().orRemoteTrashRefusal()
            val main = parent.parent
            if (purgeAll) {
                requireUnchanged(items, expectedCount ?: items.size, expectedBytes ?: fileBytes(items))
                requireConsent("Empty the provider's whole remote trash (${items.size} item(s)) FOR GOOD? This cannot be undone.")
                CliPresence.proofFor(main.configBaseDir(), { main.resolveCurrentProfile().name }, "trash.empty", emptyParams(items.size))
                // The prompt and the proof can stay open for any time: what was trashed meanwhile was not asked about.
                requireUnchanged(provider.listTrash().orRemoteTrashRefusal(), items.size, fileBytes(items))
                RemotePurgeResult.Emptied(items.size, provider.emptyTrash().orRemoteTrashRefusal())
            } else {
                val selected = select(items)
                requireConsent("Purge ${selected.size} item(s) FOR GOOD from the provider's remote trash? This cannot be undone.")
                // The selective purge is as destructive as the empty: under `require_presence` it needs the proof too, bound to the ids.
                val ids = buildJsonObject { putJsonArray("ids") { selected.forEach { add(JsonPrimitive(it.id)) } } }
                CliPresence.proofFor(main.configBaseDir(), { main.resolveCurrentProfile().name }, "trash.purge", ids)
                val outcome = provider.purgeTrash(selected).orRemoteTrashRefusal()
                RemotePurgeResult.Purged(outcome.purged.size, outcome.skipped.size)
            }
        }

    private fun emptyParams(count: Int): JsonObject =
        buildJsonObject {
            put("expected_count", count)
            expectedBytes?.let { put("expected_bytes", it) }
        }

    private fun requireUnchanged(
        items: List<TrashItem>,
        count: Int,
        bytes: Long,
    ) {
        val held = fileBytes(items)
        if (items.size == count && held == bytes) return
        throw LifecycleError(
            "trash_changed",
            "the provider's trash now holds ${items.size} item(s), ${formatSize(held)} in the files, not the expected $count item(s), ${formatSize(bytes)}; nothing was purged",
            details = buildJsonObject { put("count", items.size); put("file_bytes", held) },
        )
    }

    /** The items the requested ids and names name; each request must name exactly one item of the trash. */
    private fun select(items: List<TrashItem>): List<TrashItem> {
        val chosen = LinkedHashMap<String, TrashItem>()
        for (id in ids) {
            val item = byId(items, id)
            chosen[item.id] = item
        }
        for (name in paths) {
            val item = byName(items, name)
            chosen[item.id] = item
        }
        return chosen.values.toList()
    }

    /** The trash item with [id]; anything else (absent, or the wire reporting it twice) is refused. */
    private fun byId(items: List<TrashItem>, id: String): TrashItem {
        val found = items.filter { it.id == id }
        return found.singleOrNull() ?: throw LifecycleError(
            "not_in_trash",
            "id '$id' is not in the provider's trash${if (found.size > 1) " (reported ${found.size} times)" else ""}; see `trash list --remote`",
        )
    }

    /** The one trash item named [name]; absent and ambiguous are refused (an ambiguous name points at the ids). */
    private fun byName(items: List<TrashItem>, name: String): TrashItem {
        val found = items.filter { it.name == name }
        return when (found.size) {
            1 -> found[0]
            0 -> throw LifecycleError("not_in_trash", "no trash item is named '$name'; see `trash list --remote`")
            else -> throw LifecycleError(
                "ambiguous_name",
                "${found.size} trash items are named '$name' (${found.joinToString(", ") { it.id }}); purge them by id",
            )
        }
    }

    /** The ask, on the console; `--yes` skips it and a non-terminal run without `--yes` is refused. */
    private fun requireConsent(question: String) {
        if (yes) return
        // A JSON caller is a script: stdout carries one object, so there is no prompt to answer.
        val confirm =
            (if (json) null else console()) ?: throw LifecycleError(
                "confirmation_required",
                "purging the remote trash needs a confirmation: run this on a console, or pass --yes",
            )
        if (!confirm(question)) throw LifecycleError("cancelled", "nothing was purged")
    }
}

/**
 * The provider of the current profile as `ls --live` builds it, checked for the remote-trash capability first: an
 * unsupported provider is a typed refusal that says so, not a wire error. The profile lock is not taken — the
 * daemon holds no rows for trashed items (see the command's header comment), so nothing of its state can go stale.
 */
private fun <T> withRemoteTrashProvider(
    main: Main,
    // A JSON caller gets the profile's refusals typed (config_not_found, profile_not_found, ...) instead of the
    // console's exit; the console path keeps its wording.
    resolveFirst: Boolean = false,
    // #664: a restore needs no listing of the trash where the provider restores by id (Capability.RemoteTrashRestore alone).
    restoring: Boolean = false,
    block: suspend (CloudProvider) -> T,
): T {
    if (resolveFirst) resolveProfileTarget(main, null)
    val provider = main.createProvider()
    return try {
        runBlocking(Priority.Foreground) {
            provider.authenticateOrSignIn()
            if (!(restoring && Capability.RemoteTrashRestore in provider.capabilities())) requireRemoteTrash(provider)
            block(provider)
        }
    } catch (e: AuthenticationException) {
        throw LifecycleError("auth_required", "profile is not signed in; run `unidrive auth`", e)
    } catch (e: ProviderException) {
        throw LifecycleError(
            if (unreachableCause(e) != null) "network_error" else "remote_trash_failed",
            "the provider's trash could not be read or purged: ${e.message}",
            e,
        )
    } finally {
        provider.close()
    }
}

/** The typed refusal for a provider that does not expose its trash; a wire error is never the answer here. */
private fun requireRemoteTrash(provider: CloudProvider) {
    if (provider.capabilities().none { it is Capability.RemoteTrash }) throw remoteTrashUnsupported()
}

private fun remoteTrashUnsupported() =
    LifecycleError(
        "remote_trash_unsupported",
        "the provider of this profile does not expose its trash to Universal Drive (no remote-trash capability); " +
            "empty it in the provider's own app",
    )

private fun <T> CapabilityResult<T>.orRemoteTrashRefusal(): T =
    when (this) {
        is CapabilityResult.Success -> value
        is CapabilityResult.Unsupported -> throw remoteTrashUnsupported()
    }

/**
 * The JSON reply of a `trash --remote --json` verb: [block]'s object and exit 0, or a refusal in the lifecycle shape
 * and exit 1, like `rm --json`. Whatever else goes wrong is still one JSON refusal: `network_error` when the provider
 * could not be reached, else `internal_error` worded by the exception's type only (its message could quote a response).
 */
@Suppress("TooGenericExceptionCaught")
private fun jsonReply(block: () -> JsonObject): Int =
    try {
        emitJson(block())
        0
    } catch (e: LifecycleError) {
        emitJson(lifecycleErrorJson(e))
        e.exitCode
    } catch (e: Exception) {
        val refusal = unreachableRefusal(e) ?: LifecycleError("internal_error", "unexpected failure: ${e.javaClass.simpleName}")
        emitJson(lifecycleErrorJson(refusal))
        1
    }

/** `trash restore --remote --json`: the item is back, at [Restored.path] where the provider names it. */
internal fun remoteRestoreJson(outcome: TrashRestoreOutcome.Restored): JsonObject =
    buildJsonObject {
        put("ok", true)
        put("result", outcome.wire)
        put("path", outcome.path)
    }

private const val RESTORE_UNSUPPORTED = "the provider of this profile cannot restore from its trash; restore it in the provider's own app"

/** A restore the engine or the provider refused, as the lifecycle refusal of `trash restore --remote` (#664). */
internal fun remoteRestoreRefusal(
    outcome: TrashRestoreOutcome,
    item: TrashItem,
): LifecycleError =
    when (outcome) {
        TrashRestoreOutcome.ParentGone ->
            LifecycleError(outcome.wire, "the folder '${item.name}' was trashed from is trashed itself or gone; restore that folder first")
        TrashRestoreOutcome.NameTaken ->
            LifecycleError(outcome.wire, "an item named '${item.name}' is in the folder it was trashed from; rename or move that one first")
        TrashRestoreOutcome.NotInTrash -> LifecycleError(outcome.wire, "'${item.name}' is no longer in the provider's trash")
        TrashRestoreOutcome.Unsupported -> LifecycleError("remote_trash_restore_unsupported", RESTORE_UNSUPPORTED)
        is TrashRestoreOutcome.Restored -> error("a restore is not a refusal")
    }

/** `trash list --remote --json`: the items, their count and their [fileBytes]. */
internal fun remoteTrashListJson(items: List<TrashItem>): JsonObject =
    buildJsonObject {
        putJsonArray("items") {
            for (item in items) {
                addJsonObject {
                    put("id", item.id)
                    put("kind", if (item.isFolder) "folder" else "file")
                    put("name", item.name)
                    put("size_bytes", item.sizeBytes)
                    put("deleted_at_ms", item.deletedAtMs)
                }
            }
        }
        put("count", items.size)
        put("file_bytes", fileBytes(items))
    }

/** The bytes of the files in [items]; a folder, and a file whose size the provider does not report, add nothing. */
internal fun fileBytes(items: List<TrashItem>): Long = items.filter { !it.isFolder }.sumOf { it.sizeBytes ?: 0L }

/** What `trash purge --remote` did, for the console line and the JSON reply. */
internal sealed class RemotePurgeResult {
    abstract fun consoleLine(): String

    abstract fun json(): JsonObject

    /**
     * `--all`: [count] items were in the trash at listing time. The JSON reply is `emptied` when the provider reports
     * the trash emptied, and `queued` when it only enqueued the deletion ([TrashEmptyOutcome.Queued]); the quota follows
     * when the provider finishes. No provider reports a part-way stop today, so there is no `partial` result.
     */
    class Emptied(
        val count: Int,
        val outcome: TrashEmptyOutcome,
    ) : RemotePurgeResult() {
        override fun consoleLine(): String =
            when (outcome) {
                TrashEmptyOutcome.Completed -> "Remote trash emptied ($count item(s))."
                TrashEmptyOutcome.Queued ->
                    "Remote trash deletion queued ($count item(s) at listing time); " +
                        "the provider deletes in the background and the quota follows when it finishes."
            }

        override fun json(): JsonObject =
            buildJsonObject {
                put("ok", true)
                when (outcome) {
                    TrashEmptyOutcome.Completed -> {
                        put("result", "emptied")
                        put("count", count)
                    }
                    TrashEmptyOutcome.Queued -> {
                        put("result", "queued")
                        put("count", count)
                    }
                }
            }
    }

    /**
     * `--id`/`--path`: [count] selected items were purged; [skipped] of them were no longer in the trash when the provider
     * looked again right before the delete (restored, or purged elsewhere since the listing) and were left alone.
     */
    class Purged(
        val count: Int,
        val skipped: Int = 0,
    ) : RemotePurgeResult() {
        override fun consoleLine(): String =
            "Purged $count item(s) from the remote trash." +
                if (skipped > 0) " Skipped $skipped item(s) no longer in the trash (restored or purged since the listing)." else ""

        override fun json(): JsonObject =
            buildJsonObject {
                put("ok", true)
                put("result", "purged")
                put("count", count)
                put("skipped", skipped)
            }
    }
}
