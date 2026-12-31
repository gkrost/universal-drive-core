package org.krost.unidrive.cli

import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.ProviderException
import org.krost.unidrive.engine.RemoteErrors
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.cli.LegacyInventory.PathClass
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.ParentCommand
import org.krost.unidrive.io.stagingSiblingName
import org.krost.unidrive.sync.HashVerifier
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.AccessDeniedException
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.DosFileAttributeView
import java.time.Instant
import kotlin.io.path.name

/**
 * The one-time conversion of a legacy profile to an explicit mode, the only writer of `mode` on an existing
 * profile. Contract: a live lock holder refuses it; `conversion-journal.json` records phases, the original
 * section and every byte move, so an interrupted run resumes; the mode is published only after the byte work;
 * nothing touches the network. Every unique local byte survives: identical copies are retired, differing or
 * local-only ones quarantined with a manifest; hydration cache and state.db are never deleted.
 */
@Command(
    name = "convert",
    description = [
        "Convert a stopped legacy profile to an explicit mode. --mode mount retires the old",
        "sync_root (identical files retired, differing or local-only files quarantined with a",
        "manifest; upload them later with 'migrate upload-quarantined'). --mode mirror adopts",
        "the sync_root as the mirror root and resets the enumeration baseline so the first",
        "sync gathers fresh. Interrupted conversions resume; --restart starts over.",
    ],
    mixinStandardHelpOptions = true,
)
class MigrateConvertCommand : Runnable {
    @ParentCommand
    lateinit var migrate: MigrateCommand

    @Option(names = ["--mode"], required = true, description = ["Target mode: mount or mirror (fixed after conversion)"])
    lateinit var mode: String

    @Option(
        names = ["--sync-root"],
        description = ["What happens to the old sync_root: retire (move aside; mount target) or adopt (keep as the mirror root; mirror target)"],
    )
    var syncRootDisposition: String? = null

    @Option(names = ["--restart"], description = ["Discard an interrupted conversion journal and start over"])
    var restart: Boolean = false

    override fun run() {
        val main = migrate.parent
        val profile = main.resolveCurrentProfile()
        val setup =
            LegacyConversion.Setup(
                profileName = profile.name,
                providerType = profile.type,
                profileDir = main.providerConfigDir(),
                syncRoot = profile.syncRoot,
                dbPath = main.providerConfigDir().resolve("state.db"),
                configFile = main.configBaseDir().resolve("config.toml"),
                engineVersion = BuildInfo.versionString(),
            )
        System.exit(LegacyConversion.execute(setup, mode, syncRootDisposition, restart, main.verbose))
    }
}

/** Uploads what a retire conversion quarantined, as conflict copies at the original remote paths. */
@Command(
    name = "upload-quarantined",
    description = [
        "Upload the files a 'migrate convert --mode mount --sync-root retire' quarantined, as",
        "conflict copies at their original remote paths. Reads the conversion journal; touches",
        "nothing on disk except its own progress lines in the journal. A re-run skips what landed.",
    ],
    mixinStandardHelpOptions = true,
)
class MigrateUploadQuarantinedCommand : Runnable {
    @ParentCommand
    lateinit var migrate: MigrateCommand

    override fun run() {
        val main = migrate.parent
        val profile = main.resolveCurrentProfile()
        val journal = LegacyConversion.Journal.load(main.providerConfigDir())
        val quarantined = journal?.quarantined.orEmpty()
        if (journal == null || "CONVERTED" !in journal.phases || quarantined.isEmpty()) {
            System.err.println("No quarantined files to upload (no completed retire conversion found).")
            System.exit(1)
        }
        val provider = main.createProvider()
        try {
            kotlinx.coroutines.runBlocking(org.krost.unidrive.http.Priority.Foreground) {
                provider.authenticateOrSignIn()
                val done =
                    QuarantineUploadRun.run(main.providerConfigDir(), journal!!, provider) { local, remotePath, beforeUpload ->
                        uploadAsConflictCopy(provider, local, remotePath, beforeUpload)
                    }
                val earlier = done.alreadyUploaded + done.foundInCloud
                println(
                    "Done: ${done.uploaded} of ${quarantined.size} quarantined file(s) uploaded as conflict copies" +
                        (if (earlier > 0) "; $earlier uploaded by an earlier run." else "."),
                )
            }
        } finally {
            provider.close()
        }
    }

    /**
     * Uploads [local] to [remotePath], never over a taken name. Where create overwrites (S3's PUT, Dropbox) the
     * free name is probed first, and a probe that cannot tell throws; without a conditional create a name freed
     * between probe and upload can still race. [beforeUpload] hears each name; the one that took the bytes returns.
     */
    internal suspend fun uploadAsConflictCopy(
        provider: org.krost.unidrive.CloudProvider,
        local: Path,
        remotePath: String,
        beforeUpload: (String) -> Unit = {},
    ): String {
        if (!taken(provider, remotePath)) {
            try {
                beforeUpload(remotePath)
                provider.upload(local, remotePath)
                return remotePath
            } catch (_: ProviderException) {
                // taken since the probe, or transient: the conflict naming probes again
            }
        }
        val date = java.time.LocalDate.now().toString()
        val dir = remotePath.substringBeforeLast('/', missingDelimiterValue = "/")
        val leaf = remotePath.substringAfterLast('/')
        val plain = leaf.substringBeforeLast('.', missingDelimiterValue = leaf)
        val ext = if (leaf.contains('.')) "." + leaf.substringAfterLast('.') else ""
        for (counter in 1..20) {
            val candidate = "$dir/${LegacyConversion.conflictLeaf(plain, ext, date, counter)}"
            if (taken(provider, candidate)) continue
            try {
                beforeUpload(candidate)
                provider.upload(local, candidate)
                return candidate
            } catch (_: ProviderException) {
                // another conflict copy with this counter exists
            }
        }
        throw ProviderException("could not place a conflict copy for $remotePath after 20 attempts")
    }

    // True when [path] is provably present, false when provably absent (RemoteErrors.isNotFound); anything else
    // propagates: guessing past an unreadable probe would overwrite.
    @Suppress("TooGenericExceptionCaught") // classified by RemoteErrors.isNotFound, anything else is rethrown unchanged
    private suspend fun taken(
        provider: org.krost.unidrive.CloudProvider,
        path: String,
    ): Boolean =
        try {
            provider.getMetadata(path)
            true
        } catch (e: Exception) {
            if (RemoteErrors.isNotFound(e)) false else throw e
        }
}

/** The engine of [MigrateConvertCommand], apart from picocli so tests can drive it. */
@Suppress("TooManyFunctions")
internal object LegacyConversion {
    const val JOURNAL_FILE = "conversion-journal.json"

    /** Test seam between a file leaving the sync_root and the move being recorded. */
    internal var afterMove: ((Path) -> Unit)? = null

    // The house `*.unidrive-tmp` suffix every sweeper matches.
    private const val STAGING_SUFFIX = FrozenNames.STAGING_SUFFIX

    @Serializable
    data class MovedFile(
        val from: String,
        val to: String,
        val bytes: Long,
        val bucket: String,
    )

    @Serializable
    data class QuarantinedFile(
        val remotePath: String,
        val quarantinePath: String,
        val bytes: Long,
    )

    @Serializable
    data class Journal(
        val version: Int = 1,
        val engineVersion: String,
        val startedAt: String,
        val profileName: String,
        val targetMode: String,
        val disposition: String,
        val phases: List<String> = emptyList(),
        val originalSection: List<String> = emptyList(),
        val moves: List<MovedFile> = emptyList(),
        val quarantined: List<QuarantinedFile> = emptyList(),
        val conversionDir: String? = null,
        val baselineCleared: Boolean = false,
        val convertedAt: String? = null,
        /** Absent in a journal written before progress was recorded. */
        val uploads: List<QuarantineUpload> = emptyList(),
    ) {
        companion object {
            private val json = Json { prettyPrint = true; ignoreUnknownKeys = true }

            fun file(profileDir: Path): Path = profileDir.resolve(JOURNAL_FILE)

            /** The journal with the logged moves folded in. */
            fun load(profileDir: Path): Journal? {
                val f = file(profileDir)
                if (!Files.exists(f)) return null
                return ConversionJournalLog.fold(profileDir, json.decodeFromString(serializer(), Files.readString(f)))
            }

            /** Replaces the journal whole, then drops the log: [journal] must already hold it. */
            fun save(
                profileDir: Path,
                journal: Journal,
            ) {
                val f = file(profileDir)
                Files.createDirectories(profileDir)
                val bytes = json.encodeToString(serializer(), journal).toByteArray()
                org.krost.unidrive.io.OwnerOnlyAtomicWrite.replace(f, bytes)
                ConversionJournalLog.observeWrite?.invoke("journal", bytes.size)
                ConversionJournalLog.removeAfterSave(profileDir)
            }
        }

        fun withPhase(phase: String): Journal = copy(phases = phases + phase)
    }

    data class Setup(
        val profileName: String,
        val providerType: String,
        val profileDir: Path,
        val syncRoot: Path,
        val dbPath: Path,
        val configFile: Path,
        val engineVersion: String,
        /** null = the profile's canonical cache directory. */
        val cacheDir: Path? = null,
    )

    private data class Refusal(val message: String)

    /** The engine's "(conflict <date>)" leaf shape. */
    internal fun conflictLeaf(
        plain: String,
        ext: String,
        date: String,
        counter: Int,
    ): String {
        val base = "$plain (conflict $date)" + if (counter <= 1) "" else " ($counter)"
        return base + ext
    }

    /** Release part of `VERSION+COMMIT`, as comparable segments. */
    private fun releaseOf(version: String): List<Int> =
        version
            .substringBefore('+')
            .removePrefix("v")
            .split('.')
            .map { it.toIntOrNull() ?: 0 }

    private fun isNewerEngine(journalVersion: String, runningVersion: String): Boolean {
        val j = releaseOf(journalVersion)
        val r = releaseOf(runningVersion)
        for (i in 0 until maxOf(j.size, r.size)) {
            val a = j.getOrElse(i) { 0 }
            val b = r.getOrElse(i) { 0 }
            if (a != b) return a > b
        }
        return false
    }

    private fun sectionLines(
        configText: String,
        name: String,
    ): List<String> {
        val lines = configText.lines()
        val start = lines.indexOfFirst { it.trim() == "[providers.$name]" }
        if (start < 0) return emptyList()
        val end =
            lines
                .drop(start + 1)
                .indexOfFirst { it.trim().startsWith("[") }
                .let { if (it < 0) lines.size else start + 1 + it }
        return lines.subList(start, end)
    }

    private fun hasModeLine(section: List<String>): Boolean = section.any { it.trim().startsWith("mode") }

    /**
     * Returns the exit code (0 ok, 1 refused or failed). Every refusal precedes the first mutation; a mid-way
     * failure leaves journal and moved files as the resume point.
     */
    internal fun execute(
        setup: Setup,
        rawMode: String,
        rawDisposition: String?,
        restart: Boolean,
        verbose: Boolean,
    ): Int {
        val targetMode =
            when (rawMode.lowercase()) {
                "mount" -> "mount"
                "mirror" -> "mirror"
                else -> {
                    System.err.println("Error: --mode must be 'mount' or 'mirror', got '$rawMode'.")
                    return 1
                }
            }
        val disposition =
            when (rawDisposition?.lowercase()) {
                null, "" -> null
                "retire" -> "retire"
                "adopt" -> "adopt"
                else -> {
                    System.err.println("Error: --sync-root must be 'retire' or 'adopt', got '$rawDisposition'.")
                    return 1
                }
            }
        if (disposition == "adopt" && targetMode != "mirror") {
            System.err.println("Error: adopting the sync_root means the profile becomes a mirror profile; use --mode mirror.")
            return 1
        }
        if (disposition == "retire" && targetMode != "mount") {
            System.err.println("Error: retiring the sync_root belongs to a mount conversion; use --mode mount (a mirror keeps its sync_root).")
            return 1
        }

        // Refusal 1: any live lock holder is mutating the state.
        val pidFile = setup.profileDir.resolve(".lock").resolveSibling(".lock.pid")
        when (val lock = readLockPid(pidFile)) {
            is LockPidReadResult.Present -> {
                if (isLockHolderAlive(lock.contents.pid, pidFile)) {
                    System.err.println(
                        "Error: profile '${setup.profileName}' is in use by PID ${lock.contents.pid} " +
                            "(${lock.contents.modeToken ?: "unknown mode"}). Stop it first: " +
                            "'unidrive daemon stop -p ${setup.profileName}' (and 'unidrive-mount stop' on the client).",
                    )
                    return 1
                }
            }
            is LockPidReadResult.Malformed -> {
                System.err.println("Error: the profile lock sidecar is malformed ('${lock.raw.take(60)}') — remove it after checking no Universal Drive process runs for this profile.")
                return 1
            }
            LockPidReadResult.Absent -> Unit
        }

        // Journal before the mode check: publishing and recording PUBLISH are separate writes, and a crash between
        // them is a resume point, not an already-converted profile.
        var loaded = Journal.load(setup.profileDir)
        if (loaded != null && isNewerEngine(loaded.engineVersion, setup.engineVersion)) {
            System.err.println(
                "Error: the conversion journal was written by a newer engine (${loaded.engineVersion} > " +
                    "${setup.engineVersion}); upgrade this CLI before resuming.",
            )
            return 1
        }
        if (loaded != null && loaded.profileName != setup.profileName) {
            System.err.println("Error: the conversion journal belongs to profile '${loaded.profileName}', not '${setup.profileName}'.")
            return 1
        }
        if (loaded != null && "CONVERTED" in loaded.phases) {
            System.err.println("Error: profile '${setup.profileName}' was already converted at ${loaded.convertedAt}.")
            return 1
        }

        // Refusal 2: a mode without an unfinished journal means already converted.
        val configText =
            if (Files.exists(setup.configFile)) Files.readString(setup.configFile) else "[general]\n"
        val section = sectionLines(configText, setup.profileName)
        if (section.isEmpty()) {
            System.err.println("Error: no [providers.${setup.profileName}] section in ${setup.configFile} — nothing to convert.")
            return 1
        }
        if (hasModeLine(section) && loaded == null) {
            System.err.println("Error: profile '${setup.profileName}' already declares a mode — nothing to convert.")
            return 1
        }

        // INVENTORY before the journal exists, so a refusal leaves nothing behind that would pin --mode.
        val cacheDir =
            setup.cacheDir
                ?: org.krost.unidrive.sync.SyncEngine.hydrationCacheRoot(
                    org.krost.unidrive.sync.SyncEngine.defaultHydrationCacheRoot(),
                    setup.profileName,
                )
        val inventory =
            when (val outcome = LegacyInventory.collect(legacyInventoryInputs(setup, cacheDir))) {
                is LegacyInventory.Outcome.Refused -> {
                    System.err.println(outcome.message)
                    return 1
                }
                is LegacyInventory.Outcome.Collected -> outcome.report
            }

        // Refusal 3: a legacy hybrid profile cannot become a mirror: hydrated rows whose bytes are only in the
        // hydration cache are absent from the sync root, and the first mirror sync would plan DeleteRemote for them.
        // cache_backed = true always counts; NULL counts unless its sync_root file is present (only the mount engine
        // writes cache_backed, so every row of a plain mirror is NULL); false (an adopted sync-root baseline) passes.
        // A resume past PUBLISH has passed this before.
        if (targetMode == "mirror" && (loaded == null || "PUBLISH" !in loaded.phases)) {
            val flagged = inventory.db?.cacheBacked?.get("true") ?: 0
            val nullHydrated = inventory.db?.cacheBacked?.get("null") ?: 0
            // NULL rows with their sync_root file present: the mirror re-adopts them.
            val nullWithSyncRoot =
                inventory.files.count {
                    it.hydrated == true && it.cacheBacked == null && it.syncRootBytes != null
                }
            val cacheBackedHydrated = flagged + (nullHydrated - nullWithSyncRoot).coerceAtLeast(0)
            if (cacheBackedHydrated > 0) {
                System.err.println(
                    "Error: profile '${setup.profileName}' is a legacy hybrid profile with $cacheBackedHydrated hydrated " +
                        "file(s) whose bytes are absent from the sync_root (marked cache-backed, or a NULL row with no " +
                        "sync_root copy). Converting such a profile to a mirror is unsupported: the first mirror sync " +
                        "would read them as local deletes, mirror and mount profiles are independent, and no migration " +
                        "of hybrid state is supported in this phase. Convert it to a mount instead " +
                        "('migrate convert --mode mount'), or create a new mirror profile. Nothing was changed.",
                )
                return 1
            }
        }

        // Resume, or start over on --restart. A restart carries the quarantined list unchanged and leaves the old
        // directory where it is: the list is the only pointer to those bytes, and moving or rewriting paths orphaned
        // or dangled them.
        var carried: List<QuarantinedFile> = emptyList()
        if (loaded != null && restart) {
            carried = loaded.quarantined
            if (carried.isNotEmpty()) {
                println("Keeping ${carried.size} quarantined file(s) from the interrupted run at their recorded paths.")
            }
            loaded = null
        }
        val resumed = loaded
        var journal: Journal =
            if (resumed != null) {
                resumed
            } else {
                val fresh =
                    Journal(
                        engineVersion = setup.engineVersion,
                        startedAt = Instant.now().toString(),
                        profileName = setup.profileName,
                        targetMode = targetMode,
                        disposition = disposition ?: if (targetMode == "mount") "retire" else "adopt",
                        originalSection = section,
                        quarantined = carried,
                    ).withPhase("PLAN")
                Journal.save(setup.profileDir, fresh)
                fresh
            }
        if (resumed != null && journal.targetMode != targetMode) {
            System.err.println(
                "Error: the interrupted conversion targets mode '${journal.targetMode}'; " +
                    "resume with --mode ${journal.targetMode} (or --restart to start over).",
            )
            return 1
        }

        if ("INVENTORY" !in journal.phases) {
            journal = journal.withPhase("INVENTORY")
            Journal.save(setup.profileDir, journal)
        }

        val conversionDir = journal.conversionDir?.let { Path.of(it) }

        // PRESERVE (mount target): retire the sync_root into the conversion directory.
        var retired = 0
        var quarantinedCount = 0
        if (targetMode == "mount") {
            val rootRecords =
                inventory.files.filter {
                    it.syncRootBytes != null &&
                        it.cls in setOf(PathClass.BOTH_IDENTICAL, PathClass.BOTH_DIFFERENT, PathClass.SYNC_ROOT_ONLY, PathClass.UNTRACKED)
                }
            if (rootRecords.isNotEmpty() && disposition == null) {
                System.err.println(
                    "Error: the sync_root holds ${rootRecords.size} file(s). A mount conversion must say what happens to " +
                        "them: --sync-root retire moves identical copies aside and quarantines the rest (upload them later " +
                        "with 'migrate upload-quarantined'); converting to a mirror instead adopts the folder (--mode mirror).",
                )
                return 1
            }
            if (rootRecords.isNotEmpty()) {
                // A filesystem-unique directory, recorded before the first file moves, so a restart never reuses a quarantine.
                val dir = conversionDir ?: Files.createTempDirectory(setup.profileDir, "conversion-")
                Files.createDirectories(dir)
                if (journal.conversionDir != dir.toString()) {
                    journal = journal.copy(conversionDir = dir.toString())
                    Journal.save(setup.profileDir, journal)
                }
                reconcilePendingMoves(journal)
                val moveLog = ConversionJournalLog.open(setup.profileDir, journal)
                for (record in rootRecords) {
                    val source = setup.syncRoot.resolve(record.path.removePrefix("/"))
                    if (!Files.exists(source)) continue // already moved by an interrupted run, and journaled before it went
                    val bucket = if (record.cls == PathClass.BOTH_IDENTICAL) "retired" else "quarantine"
                    val destination = dir.resolve(bucket).resolve(record.path.removePrefix("/"))
                    // Journaled before the source is given up: a kill after the removal still leaves the copy named for upload.
                    fun journalMove() {
                        val bytes = record.syncRootBytes ?: 0L
                        moveLog.recordMove(
                            MovedFile(from = source.toString(), to = destination.toString(), bytes = bytes, bucket = bucket),
                            if (bucket == "quarantine") QuarantinedFile(record.path, destination.toString(), bytes) else null,
                        )
                    }
                    if (Files.exists(destination)) {
                        // A finished copy whose source delete never ran. Only equal SHA-256 proves it: a killed cross-volume copy can
                        // have the full size with an unwritten tail. Anything else there is a different file and refuses.
                        if (Files.isRegularFile(destination) &&
                            HashVerifier.computeSha256Hex(source) == HashVerifier.computeSha256Hex(destination)
                        ) {
                            journalMove()
                            deleteMovedSource(source)
                        } else {
                            System.err.println("Error: the resume destination already exists with different content: $destination")
                            return 1
                        }
                    } else {
                        journalMove()
                        moveAside(source, destination, record.syncRootBytes)
                    }
                    afterMove?.invoke(destination)
                    if (bucket == "retired") retired++ else quarantinedCount++
                    if (verbose) println("  moved ${record.path} -> $bucket")
                }
                deleteEmptyDirs(setup.syncRoot, keepRoot = true)
                journal = moveLog.journal() // folded; the PRESERVE save below writes it and drops the log
                val manifest = dir.resolve("manifest.json")
                Files.writeString(
                    manifest,
                    prettyJson.encodeToString(
                        Journal.serializer(),
                        journal,
                    ),
                )
                if ("PRESERVE" !in journal.phases) journal = journal.withPhase("PRESERVE")
                Journal.save(setup.profileDir, journal)
                println("Retired the sync_root: $retired identical file(s) moved aside, $quarantinedCount quarantined in $dir")
            } else {
                println("The sync_root holds no files — nothing to retire.")
                if ("PRESERVE" !in journal.phases) journal = journal.withPhase("PRESERVE")
                Journal.save(setup.profileDir, journal)
            }
        }

        // PUBLISH: the mode appears only after the byte work.
        if ("PUBLISH" !in journal.phases) {
            ConfigFileTransaction.withLock(setup.configFile) {
                val latestConfig = Files.readString(setup.configFile)
                val updated = org.krost.unidrive.sync.setProfileMode(latestConfig, setup.profileName, targetMode)
                ConfigFileTransaction.writeAtomically(setup.configFile, updated)
                journal = journal.withPhase("PUBLISH")
                Journal.save(setup.profileDir, journal)
            }
        }

        // Mirror adopt: reset the enumeration baseline, so a missing cloud row is never read as a delete.
        if (targetMode == "mirror" && !journal.baselineCleared) {
            if (Files.exists(setup.dbPath)) {
                val db = StateDatabase(setup.dbPath)
                try {
                    db.initialize()
                    db.clearEnumerationBaseline()
                } finally {
                    db.close()
                }
            }
            journal = journal.copy(baselineCleared = true)
            Journal.save(setup.profileDir, journal)
        }

        journal = journal.withPhase("CONVERTED").copy(convertedAt = Instant.now().toString())
        Journal.save(setup.profileDir, journal)
        println("Profile '${setup.profileName}' converted to mode '$targetMode'. Journal: ${Journal.file(setup.profileDir)}")
        if (targetMode == "mount" && quarantinedCount > 0) {
            println("Next: review the quarantined files, then 'unidrive -p ${setup.profileName} migrate upload-quarantined'.")
        }
        return 0
    }

    /** A journaled move whose source is gone must have its copy at the destination; else say so. */
    private fun reconcilePendingMoves(journal: Journal) {
        for (move in journal.moves) {
            if (Files.exists(Path.of(move.from))) continue
            if (!Files.isRegularFile(Path.of(move.to))) {
                System.err.println("Warning: '${move.from}' is gone and its copy is not at '${move.to}'.")
            }
        }
    }

    private fun legacyInventoryInputs(
        setup: Setup,
        cacheDir: Path,
    ): LegacyInventory.Inputs =
        LegacyInventory.Inputs(
            profileName = setup.profileName,
            providerType = setup.providerType,
            profileDir = setup.profileDir,
            syncRoot = setup.syncRoot,
            cacheDir = cacheDir,
            syncPaths = emptyList(),
            excludePatterns = SyncConfig.DEFAULT_EXCLUDE_PATTERNS,
            configFacts = emptyList(),
            clientStateDir = MigrateInventoryCommand.defaultClientStateDir(),
        )

    /**
     * Moves [source] whole before giving it up: atomic on one volume, else [copyAside]. A short copy must never
     * take the only copy of the bytes with it.
     */
    private fun moveAside(
        source: Path,
        destination: Path,
        expectedBytes: Long?,
    ) {
        Files.createDirectories(destination.parent)
        try {
            Files.move(source, destination, StandardCopyOption.ATOMIC_MOVE)
            return
        } catch (_: AtomicMoveNotSupportedException) {
            // Another volume.
        }
        copyAside(source, destination, expectedBytes)
    }

    /**
     * Cross-volume move: copy to a staging sibling (never [destination], where a killed copy would pass for the
     * finished move), [FileChannel.force], verify size against [expectedBytes] and SHA-256 against [source], rename
     * atomically, then delete the source. Internal so tests can drive the verification.
     */
    // Any failure removes the staging file before rethrowing.
    @Suppress("TooGenericExceptionCaught")
    internal fun copyAside(
        source: Path,
        destination: Path,
        expectedBytes: Long?,
    ) {
        Files.createDirectories(destination.parent)
        val staging = destination.resolveSibling(stagingSiblingName(destination.fileName.toString(), STAGING_SUFFIX))
        try {
            Files.copy(source, staging, StandardCopyOption.REPLACE_EXISTING)
            // A read-only source can leave staging unwritable, preventing the flush and cleanup.
            staging.toFile().setWritable(true)
            FileChannel.open(staging, StandardOpenOption.WRITE).use { it.force(true) }
            val copied = Files.size(staging)
            if (expectedBytes != null && copied != expectedBytes) {
                error("the copy of $source fell short: $copied of $expectedBytes bytes at $destination")
            }
            val expected = HashVerifier.computeSha256Hex(source)
            val actual = HashVerifier.computeSha256Hex(staging)
            if (actual != expected) {
                error("the copy of $source does not match its source (sha256 $actual, expected $expected) at $destination")
            }
            Files.move(staging, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
        } catch (e: Exception) {
            // No partial copy is left for a resume to trip on.
            Files.deleteIfExists(staging)
            throw e
        }
        deleteMovedSource(source)
    }

    /**
     * Windows refuses to delete a read-only file, so the bit is cleared through the DOS view (null on other
     * filesystems); a delete that fails again is a real failure.
     */
    private fun deleteMovedSource(source: Path) {
        try {
            Files.delete(source)
        } catch (e: AccessDeniedException) {
            val dos = Files.getFileAttributeView(source, DosFileAttributeView::class.java) ?: throw e
            dos.setReadOnly(false)
            Files.delete(source)
        }
    }

    /** Deletes empty directories under [root], deepest first, keeping [root]. */
    private fun deleteEmptyDirs(
        root: Path,
        keepRoot: Boolean,
    ) {
        Files
            .walk(root)
            .use { walked ->
                walked
                    .sorted(Comparator.reverseOrder())
                    .filter { Files.isDirectory(it) }
                    .forEach { d ->
                        if (!(keepRoot && d == root)) {
                            runCatching { Files.delete(d) }
                        }
                    }
            }
    }
}

// Json formats are expensive to build.
private val prettyJson = Json { prettyPrint = true }
