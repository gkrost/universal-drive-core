package org.krost.unidrive.cli

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.http.Priority
import kotlinx.coroutines.slf4j.MDCContext
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeleteRequest
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.io.ByteUnit
import org.krost.unidrive.io.formatSizePrecise
import org.krost.unidrive.sync.CloudRelocator
import org.krost.unidrive.sync.MigrateEvent
import org.krost.unidrive.sync.MigrationManifest
import org.krost.unidrive.sync.RelocateMdc
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.ParentCommand
import java.util.Locale
import kotlin.math.max

/** One place to turn `relocate` off if a data-loss defect is found; `RelocateCommandTest` runs the full path. */
internal const val RELOCATE_ENABLED: Boolean = true

internal const val RELOCATE_DISABLED_MESSAGE =
    "relocate is disabled: it can overwrite or delete files that were never migrated. " +
        "Nothing was read or changed. " +
        "Copy the data with the provider's own tools until this is fixed."

/** One run's `Completed` event (null without one) and every `Error`; the delete gate reads it. */
internal data class MigrationOutcome(
    val completed: MigrateEvent.Completed?,
    val errors: List<MigrateEvent.Error>,
)

@Command(
    name = "relocate",
    description = ["Migrate data between cloud providers"],
    mixinStandardHelpOptions = true,
)
class RelocateCommand : Runnable {
    @ParentCommand
    lateinit var parent: Main

    @Option(names = ["--from", "-f"], description = ["Source provider (profile name)"], required = true)
    var fromProvider: String = ""

    @Option(names = ["--to", "-t"], description = ["Target provider (profile name)"], required = true)
    var toProvider: String = ""

    @Option(names = ["--source-path"], description = ["Source subtree to migrate (default: root)"])
    var sourcePath: String = "/"

    @Option(names = ["--target-path"], description = ["Target subtree (default: root)"])
    var targetPath: String = "/"

    @Option(names = ["--delete-source"], description = ["Delete source files after successful migration (requires confirmation)"])
    var deleteSource: Boolean = false

    @Option(
        names = ["--force"],
        description = [
            "Transfer every file even if the target already has an equivalent copy " +
                "(default: skip files whose size or hash matches)",
        ],
    )
    var force: Boolean = false

    @Option(
        names = ["--confirm-transport"],
        description = [
            "Acknowledge any transport-fitness warnings (UD-279) and proceed " +
                "without surfacing them. Use in scripts / CI where the warning is " +
                "informational and would otherwise clutter logs.",
        ],
    )
    var confirmTransport: Boolean = false

    override fun run() {
        @Suppress("KotlinConstantConditions")
        if (!RELOCATE_ENABLED) throw IllegalStateException(RELOCATE_DISABLED_MESSAGE)
        if (fromProvider == toProvider) {
            System.err.println("Error: source and target providers must be different")
            throw IllegalArgumentException("Same provider for source and target")
        }

        // Two profiles, so resolveCurrentProfile's MDC stamp does not apply: seed `profile` and `scan` for the
        // runBlocking snapshots below.
        stampLogProperty("profile", "$fromProvider+$toProvider")
        RelocateMdc.withRelocateMdc(fromProvider, toProvider, RelocateMdc.newMigId()) {
            runRelocate()
        }
    }

    private fun runRelocate() {
        // GC of temp dirs of aborted relocates; 24 h cutoff so a concurrent run keeps its own.
        val gcCount = CloudRelocator.cleanStaleTempDirs()
        if (gcCount > 0) {
            org.slf4j.LoggerFactory
                .getLogger(RelocateCommand::class.java)
                .info("UD-269: garbage-collected {} stale relocate tempdir(s)", gcCount)
        }

        val fromProfile =
            parent.resolveProfile(fromProvider)
                ?: throw IllegalArgumentException("Unknown source provider: $fromProvider")
        val toProfile =
            parent.resolveProfile(toProvider)
                ?: throw IllegalArgumentException("Unknown target provider: $toProvider")

        val fromConfigDir = parent.configBaseDir().resolve(fromProvider)
        val toConfigDir = parent.configBaseDir().resolve(toProvider)

        val fromProviderObj = parent.createProviderFor(fromProfile, fromConfigDir)
        val toProviderObj = parent.createProviderFor(toProfile, toConfigDir)

        // Every runBlocking here carries MDCContext(), else the workers' log lines lose build, profile and scan.
        runBlocking(MDCContext() + Priority.Foreground) { fromProviderObj.authenticateOrSignIn() }
        runBlocking(MDCContext() + Priority.Foreground) { toProviderObj.authenticateOrSignIn() }

        if (!fromProviderObj.isAuthenticated) {
            System.err.println("Error: source provider '$fromProvider' not authenticated")
            throw IllegalStateException("Run 'unidrive -p $fromProvider auth' first")
        }
        if (!toProviderObj.isAuthenticated) {
            System.err.println("Error: target provider '$toProvider' not authenticated")
            throw IllegalStateException("Run 'unidrive -p $toProvider auth' first")
        }

        // The target is the bottleneck.
        val maxConcurrent =
            org.krost.unidrive.ProviderRegistry
                .getMetadata(toProfile.type)
                ?.maxConcurrentTransfers ?: 4
        val relocator =
            CloudRelocator(
                source = fromProviderObj,
                target = toProviderObj,
                skipExisting = !force,
                maxConcurrentTransfers = maxConcurrent,
            )

        println("Pre-flight checks...")

        val sourceQuota: QuotaInfo = runBlocking(MDCContext() + Priority.Foreground) { fromProviderObj.quota() }

        // One heartbeat line per second, path in full.
        var lastEmit = 0L
        val (sourceSize, sourceCount) =
            runBlocking(MDCContext() + Priority.Foreground) {
                relocator.preFlightCheck(sourcePath) { count, path ->
                    val now = System.currentTimeMillis()
                    if (now - lastEmit < 1000) return@preFlightCheck
                    lastEmit = now
                    val countFmt = String.format(Locale.ROOT, "%,d", count).replace(',', ' ')
                    println("Scanning source  $countFmt files  $path")
                }
            }

        val targetQuota: QuotaInfo = runBlocking(MDCContext() + Priority.Foreground) { toProviderObj.quota() }

        if (targetQuota.total > 0 && targetQuota.remaining < sourceSize) {
            val missing = sourceSize - targetQuota.remaining
            System.err.println(
                "Error: target has ${formatSize(targetQuota.remaining)} available, " +
                    "missing ${formatSize(missing)}",
            )
            throw IllegalStateException("Insufficient target quota")
        }

        printSummaryBox(
            fromProvider,
            fromProviderObj.displayName,
            sourceQuota,
            sourceSize,
            sourceCount,
            toProvider,
            toProviderObj.displayName,
            targetQuota,
            deleteSource,
        )

        if (sourceCount == 0) {
            println("Nothing to migrate")
            return
        }

        // WebDAV is a poor fit for bulk migration (throughput, no chunked PUT, no resume): warn over 50 GiB.
        // --confirm-transport suppresses it.
        if (!confirmTransport) {
            val warnings = mutableListOf<String>()
            toProviderObj.transportWarning(sourceSize)?.let { warnings.add(it) }
            if (warnings.isNotEmpty()) {
                System.err.println()
                System.err.println("Transport-fitness warning (UD-279):")
                warnings.forEach { System.err.println("  - $it") }
                System.err.println("  Pass --confirm-transport to acknowledge and proceed silently.")
                System.err.println()
            }
        }

        // Files over the target's `max_file_size_bytes` would fail only after transferring.
        val oversized = runBlocking(MDCContext() + Priority.Foreground) { relocator.preflightOversized(sourcePath) }
        if (oversized.isNotEmpty()) {
            val cap = toProviderObj.maxFileSizeBytes() ?: 0L
            System.err.println()
            System.err.println("Warning: ${oversized.size} file(s) exceed target's max file size (${formatSize(cap)}):")
            for ((path, size) in oversized.take(10)) {
                System.err.println("  ${formatSize(size).padStart(10)}  $path")
            }
            if (oversized.size > 10) {
                System.err.println("  ... and ${oversized.size - 10} more")
            }
            System.err.println(
                "These files will fail mid-transfer. Raise the server's cap, " +
                    "use a different provider for these files, or remove them.",
            )
            System.err.println()
        }

        println("\nStarting migration...")
        println("  from: $fromProvider:$sourcePath")
        println("  to:   $toProvider:$targetPath")
        println()

        val manifest = MigrationManifest()
        var completedEvent: MigrateEvent.Completed? = null
        val errorEvents = mutableListOf<MigrateEvent.Error>()

        // Ctrl-C / SIGTERM prints and logs what was transferred and cleans the temp dir.
        val abortLog = org.slf4j.LoggerFactory.getLogger(RelocateCommand::class.java)
        val abortFiles =
            java.util.concurrent.atomic
                .AtomicInteger(0)
        val abortSize =
            java.util.concurrent.atomic
                .AtomicLong(0L)
        val abortSkipped =
            java.util.concurrent.atomic
                .AtomicInteger(0)
        val totalsForAbort = sourceSize
        val totalCountForAbort = sourceCount
        val shutdownHook =
            Thread {
                val files = abortFiles.get()
                val bytes = abortSize.get()
                val skipped = abortSkipped.get()
                System.err.println()
                System.err.println("Migration aborted:")
                System.err.println("  transferred: ${files - skipped} files (${formatSize(bytes)})")
                if (skipped > 0) System.err.println("  skipped:     $skipped files")
                System.err.println("  remaining:   ${totalCountForAbort - files} files (${formatSize(totalsForAbort - bytes)})")
                abortLog.info(
                    "Migration aborted — transferred={} files, bytes={}, skipped={} files, remaining={} files",
                    files - skipped,
                    bytes,
                    skipped,
                    totalCountForAbort - files,
                )
                runCatching { relocator.currentTempDir?.toFile()?.deleteRecursively() }
            }
        Runtime.getRuntime().addShutdownHook(shutdownHook)
        try {
            runBlocking(MDCContext() + Priority.Foreground) {
                relocator.migrate(sourcePath, targetPath, sourceSize, sourceCount, manifest).collect { event ->
                    when (event) {
                        is MigrateEvent.Started -> {
                            println("Migrating ${event.totalFiles} files (${formatSize(event.totalSize)})...")
                        }
                        is MigrateEvent.FileProgressEvent -> {
                            // Running totals for the abort message.
                            abortFiles.set(event.doneFiles)
                            abortSize.set(event.doneSize)
                            abortSkipped.set(event.skippedFiles)
                            val pct = if (event.totalSize > 0) (event.doneSize * 100 / event.totalSize) else 0
                            val filesFmt = String.format(Locale.ROOT, "%,d", event.doneFiles).replace(',', ' ')
                            val totalFilesFmt = String.format(Locale.ROOT, "%,d", event.totalFiles).replace(',', ' ')
                            print(
                                "\r  $filesFmt / $totalFilesFmt files  " +
                                    "${formatSize(event.doneSize)} / ${formatSize(event.totalSize)} ($pct%)".padEnd(20),
                            )
                            System.out.flush()
                        }
                        is MigrateEvent.Completed -> {
                            val transferredFiles = event.doneFiles - event.skippedFiles
                            val transferredSize = event.doneSize - event.skippedSize
                            println("\n\nMigration complete:")
                            println("  transferred: $transferredFiles files (${formatSize(transferredSize)})")
                            if (event.skippedFiles > 0) {
                                println("  skipped:     ${event.skippedFiles} files (${formatSize(event.skippedSize)})")
                            }
                            println("  errors: ${event.errorCount}")
                            println("  time:   ${event.durationMs / 1000}s")
                            completedEvent = event
                        }
                        is MigrateEvent.Error -> {
                            System.err.println("\nError: ${event.message}")
                            errorEvents.add(event)
                        }
                    }
                }
            }
        } finally {
            // Only on normal completion; an abort runs the hook.
            runCatching { Runtime.getRuntime().removeShutdownHook(shutdownHook) }
        }

        finishRun(fromProviderObj, manifest, MigrationOutcome(completedEvent, errorEvents), sourcePath)
    }

    /** The delete-source pass when asked, then fail if anything is left undone. */
    private fun finishRun(
        provider: CloudProvider,
        manifest: MigrationManifest,
        outcome: MigrationOutcome,
        sourcePath: String,
    ) {
        if (deleteSource) {
            runBlocking(MDCContext() + Priority.Foreground) {
                deleteSourceAfterMigration(provider, manifest, outcome.completed, outcome.errors, sourcePath)
            }
        }
        val problems = outcomeProblems(outcome)
        if (problems.isNotEmpty()) error(problems.joinToString("; "))
    }

    internal fun outcomeProblems(outcome: MigrationOutcome): List<String> {
        val completed = outcome.completed ?: return listOf("the migration never completed")
        val problems = mutableListOf<String>()
        val errorCount = maxOf(completed.errorCount, outcome.errors.size)
        if (errorCount > 0) {
            problems.add("migration finished with $errorCount error(s)")
        }
        if (completed.doneFiles < completed.totalFiles) {
            problems.add("processed ${completed.doneFiles} of ${completed.totalFiles} files, so part of the tree was never migrated")
        } else if (completed.doneFiles > completed.totalFiles) {
            problems.add(
                "processed ${completed.doneFiles} files but pre-flight counted ${completed.totalFiles}; " +
                    "the source changed during the run, re-run to confirm",
            )
        }
        return problems
    }

    /** Gate on the outcome, confirm, delete exactly the manifest. The gate runs before the prompt. */
    private suspend fun deleteSourceAfterMigration(
        provider: CloudProvider,
        manifest: MigrationManifest,
        completedEvent: MigrateEvent.Completed?,
        errorEvents: List<MigrateEvent.Error>,
        sourcePath: String,
    ) {
        val outcome = MigrationOutcome(completedEvent, errorEvents)
        val problems = deleteGateProblems(manifest, outcome)
        if (problems.isNotEmpty()) {
            System.err.println()
            System.err.println("Not deleting the source; the migration did not complete cleanly:")
            problems.forEach { System.err.println("  - $it") }
            System.err.println()
            error("delete-source refused: nothing was deleted")
        }
        // The destructive step asks a presence proof (`require_presence`), whose params bind the migration (from, to,
        // both paths); after the gate, before the prompt.
        CliPresence.proofFor(
            parent.configBaseDir(),
            { fromProvider },
            "relocate.delete_source",
            buildJsonObject {
                put("from", fromProvider)
                put("to", toProvider)
                put("source_path", sourcePath)
                put("target_path", targetPath)
            },
        )
        print("\nDelete source files? Type 'yes' to confirm: ")
        val confirm = readlnOrNull()
        if (confirm != "yes") {
            println("Aborted")
            return
        }
        println("Deleting source files...")
        val deletedFiles = deleteMigratedSource(provider, manifest, sourcePath, outcome)
        println("Deleted $deletedFiles files")
        // Every source folder re-listed clean before its delete.
        println(
            "Only the files the migration transferred were deleted; each source folder was deleted only after a fresh " +
                "listing of it held nothing else (an item created in the moment between that listing and the delete is not covered).",
        )
    }

    /**
     * Empty means every pre-flight-counted file is transferred or hash-proven equivalent, no error was reported and
     * the walk reached the whole tree.
     */
    internal fun deleteGateProblems(
        manifest: MigrationManifest,
        outcome: MigrationOutcome,
    ): List<String> {
        val problems = outcomeProblems(outcome).toMutableList()
        val completed = outcome.completed ?: return problems
        for (error in outcome.errors) {
            problems.add(error.message)
        }
        val proven =
            manifest.entries.values.count { entry ->
                entry.outcome == MigrationManifest.Outcome.TRANSFERRED ||
                    (
                        entry.outcome == MigrationManifest.Outcome.SKIPPED_EQUIVALENT &&
                            entry.hashEquivalent
                    )
            }
        for (entry in manifest.entries.values) {
            if (entry.outcome == MigrationManifest.Outcome.SKIPPED_EQUIVALENT &&
                !entry.hashEquivalent
            ) {
                problems.add(
                    "${entry.sourcePath} was skipped on equal size alone, with no comparable hash to prove it " +
                        "(gkrost/unidrive-cli#62: a size-only match is never proof enough to delete the source)",
                )
            }
        }
        if (proven != completed.totalFiles) {
            problems.add("only $proven of ${completed.totalFiles} files are proven migrated")
        }
        return problems
    }

    /**
     * Deletes exactly [manifest], by id: no drive walk, no string prefix. Nothing is deleted unless the gate
     * passes; one failure lets the rest run so the report names every casualty. Providers delete a folder with its
     * contents, so a folder goes only after a fresh listing shows nothing not already confirmed deleted.
     */
    internal suspend fun deleteMigratedSource(
        provider: CloudProvider,
        manifest: MigrationManifest,
        sourcePath: String,
        outcome: MigrationOutcome,
    ): Int {
        val problems = deleteGateProblems(manifest, outcome)
        if (problems.isNotEmpty()) {
            error("delete-source refused: nothing was deleted; " + problems.joinToString("; "))
        }
        require(sourcePath.startsWith("/")) { "--source-path must be an absolute path: $sourcePath" }
        val askedRoot = sourcePath.trimEnd('/').ifEmpty { "/" }
        val resolved = provider.getMetadata(askedRoot)
        val boundaryRoot = resolved.path.trimEnd('/').ifEmpty { "/" }

        val failures = mutableListOf<String>()
        val confirmedGone = mutableSetOf<String>()
        var deletedFiles = 0
        // One batch; each file keeps its own answer.
        val files = manifest.entries.values.filter { inSubtree(it.sourcePath, boundaryRoot) }
        val answers = provider.deleteMany(files.map { DeleteRequest(it.sourceId, it.sourcePath, isFolder = false) })
        files.forEachIndexed { i, entry ->
            val failure = answers[i]
            if (failure == null) {
                deletedFiles++
                confirmedGone.add(entry.sourceId)
            } else {
                failures.add("file ${entry.sourcePath}: ${failure.message}")
            }
        }
        val folders =
            manifest.folders.entries
                .filter { inSubtree(it.key, boundaryRoot) }
                .sortedByDescending { it.key.count { c -> c == '/' } }
        for ((path, id) in folders) {
            deleteFolderWhenReListedClean(provider, id, path, confirmedGone, failures)
        }
        // The drive root is not deletable; another migration root goes last, under the same rule.
        if (boundaryRoot != "/") {
            deleteFolderWhenReListedClean(provider, resolved.id, boundaryRoot, confirmedGone, failures)
        }
        if (failures.isNotEmpty()) {
            error(
                "delete-source failed for ${failures.size} item(s); everything else was deleted; " +
                    failures.joinToString("; "),
            )
        }
        return deletedFiles
    }

    // The root itself or under it with the separator: /docs must not match /docs-old.
    private fun inSubtree(
        path: String,
        root: String,
    ): Boolean = if (root == "/") path.startsWith("/") else path == root || path.startsWith("$root/")

    // Records a failure; cancellation is never swallowed.
    private suspend fun deleteByIdReporting(
        provider: CloudProvider,
        id: String,
        path: String,
        kind: String,
        failures: MutableList<String>,
    ): Boolean {
        val result = runCatching { provider.deleteById(id, path) }
        val failure = result.exceptionOrNull() ?: return true
        if (failure is kotlinx.coroutines.CancellationException) throw failure
        failures.add("$kind $path: ${failure.message}")
        return false
    }

    // Deletes folder [id] only when [path] still names it and a fresh listing shows nothing outside
    // [confirmedGone]: providers delete the whole subtree, so a file that landed after the walk, or one whose own
    // delete failed, would be trashed with it. The listing goes by path (no listing by id), and the metadata check
    // matters: a moved folder leaves its path to a new one, whose listing would pass while the delete by id took
    // the moved folder with files never migrated.
    private suspend fun deleteFolderWhenReListedClean(
        provider: CloudProvider,
        id: String,
        path: String,
        confirmedGone: MutableSet<String>,
        failures: MutableList<String>,
    ): Boolean {
        val current =
            runCatching { provider.getMetadata(path) }.getOrElse { failure ->
                if (failure is kotlinx.coroutines.CancellationException) throw failure
                failures.add("folder $path: could not be resolved before the delete (${failure.message}); not deleted")
                return false
            }
        if (!current.isFolder || current.id != id) {
            failures.add("folder $path: now names another item than the one the migration walked; not deleted")
            return false
        }
        val listed =
            runCatching { provider.listChildren(path) }.getOrElse { failure ->
                if (failure is kotlinx.coroutines.CancellationException) throw failure
                failures.add("folder $path: could not be re-listed before the delete (${failure.message}); not deleted")
                return false
            }
        val unaccounted = listed.filter { it.id !in confirmedGone }
        if (unaccounted.isNotEmpty()) {
            val names = unaccounted.take(3).joinToString(", ") { it.path }
            failures.add(
                "folder $path: ${unaccounted.size} item(s) the migration did not delete are still in it " +
                    "($names); folder not deleted",
            )
            return false
        }
        val deleted = deleteByIdReporting(provider, id, path, "folder", failures)
        if (deleted) confirmedGone.add(id)
        return deleted
    }

    // A negative count (quota over) prints as plain bytes.
    private fun formatSize(bytes: Long): String = if (bytes < 0) "$bytes B" else formatSizePrecise(bytes, ByteUnit.TiB)

    @Suppress("LongParameterList")
    private fun printSummaryBox(
        fromProfile: String,
        fromDisplayName: String,
        sourceQuota: QuotaInfo,
        sourceSize: Long,
        sourceCount: Int,
        toProfile: String,
        toDisplayName: String,
        targetQuota: QuotaInfo,
        doDeleteSource: Boolean,
    ) {
        val h = GlyphRenderer.boxHorizontal()
        val v = GlyphRenderer.boxVertical()
        val tl = GlyphRenderer.boxTopLeft()
        val tr = GlyphRenderer.boxTopRight()
        val bl = GlyphRenderer.boxBottomLeft()
        val br = GlyphRenderer.boxBottomRight()
        val teeD = GlyphRenderer.boxTeeDown()
        val teeU = GlyphRenderer.boxTeeUp()
        val teeR = GlyphRenderer.boxTeeRight()
        val teeL = GlyphRenderer.boxTeeLeft()
        val cross = GlyphRenderer.boxCross()
        val arrow = if (GlyphRenderer.isDingbatsSafe()) "►" else ">"

        // Box: total width 63 = │ + 30 + │ + 30 + │
        val colWidth = 30 // column width (content + padding)
        val innerWidth = colWidth - 2 // inner content width = 28

        fun hLine(n: Int) = h.repeat(n)

        fun cell(s: String) = " ${s.take(innerWidth).padEnd(innerWidth)} "

        fun row(
            l: String,
            r: String,
        ) = "$v${cell(l)}$v${cell(r)}$v"

        fun fullRow(s: String) = "$v ${s.take(colWidth * 2 - 1).padEnd(colWidth * 2 - 1)} $v"

        val topBorder = "$tl${hLine(colWidth)}$teeD${hLine(colWidth)}$tr"
        val colBorder = "$teeR${hLine(colWidth)}$cross${hLine(colWidth)}$teeL"
        val mergeBorder = "$teeR${hLine(colWidth)}$teeU${hLine(colWidth)}$teeL"
        val botBorder = "$bl${hLine(colWidth * 2 + 1)}$br"

        val fromUsed =
            if (sourceQuota.total > 0) {
                "${formatSize(sourceQuota.used)} / ${formatSize(sourceQuota.total)}"
            } else {
                "unknown"
            }
        val toAvail =
            if (targetQuota.total > 0) {
                "${formatSize(targetQuota.remaining)} available"
            } else {
                "unknown"
            }
        val countFmt = String.format(Locale.ROOT, "%,d", sourceCount).replace(',', ' ')
        val arrowPad = hLine(max(2, colWidth * 2 - 15 - formatSize(sourceSize).length))
        val transferLine = "Transfer  ${formatSize(sourceSize)}  $arrowPad$arrow"
        val afterFrom =
            if (sourceQuota.total > 0) {
                "~${formatSize(max(0L, sourceQuota.remaining - sourceSize))} free"
            } else {
                "unknown"
            }
        val afterTo =
            if (targetQuota.total > 0) {
                "~${formatSize(max(0L, targetQuota.remaining - sourceSize))} free"
            } else {
                "unknown"
            }
        val afterLine = "After     from: $afterFrom  ·  to: $afterTo"

        println()
        println(topBorder)
        println(row("  FROM  $fromProfile", "  TO  $toProfile"))
        println(colBorder)
        println(row("  $fromDisplayName", "  $toDisplayName"))
        println(row("  used: $fromUsed", "  avail: $toAvail"))
        println(row("  migrate: $countFmt files", "  ${formatSize(sourceSize)} total"))
        if (doDeleteSource) {
            println(mergeBorder)
            println(fullRow("  DELETE source after transfer:  YES ⚠"))
        }
        println(mergeBorder)
        println(fullRow("  $transferLine"))
        println(fullRow("  $afterLine"))
        println(botBorder)
        println()
    }
}
