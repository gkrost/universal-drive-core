package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.add
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.put
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.engine.CursorState
import org.krost.unidrive.engine.CursorStateView
import org.krost.unidrive.engine.QuotaState
import org.krost.unidrive.engine.ScopeState
import org.krost.unidrive.io.engineKey
import org.krost.unidrive.io.formatSizePrecise
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.StateDbCorruptException
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.SyncEngine
import org.krost.unidrive.sync.UploadRefusals
import org.krost.unidrive.sync.ProfileInfo
import org.krost.unidrive.sync.DEFAULT_TOMBSTONE_RETENTION_DAYS
import org.krost.unidrive.sync.accumulating
import org.krost.unidrive.sync.deadLiveGaugeScan
import org.krost.unidrive.sync.deadRowReasons
import org.krost.unidrive.sync.tombstoneRetentionDays
import org.krost.unidrive.sync.hydratedFiles
import org.krost.unidrive.sync.summary
import org.krost.unidrive.sync.downloadQuarantinedPaths
import org.krost.unidrive.sync.writeUploadFailedPaths
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.ParentCommand
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset

/**
 * Read-only one-shot diagnostic of drift, staleness and health. **Read-only by contract:** no `setSyncState`,
 * no `upsertEntry`, no provider sign-in, so it is safe on a wedged or rate-limited profile; the tests check that
 * state.db stays untouched. The only network requests are the S3 exposure probes. Exit code is the worst
 * severity: 0 OK or INFO, 1 warning, 2 error.
 */
@Command(
    name = "doctor",
    description = ["Read-only diagnostic: drift, staleness, destructive-activity, scope, hydration"],
    mixinStandardHelpOptions = true,
)
@Suppress("TooManyFunctions") // one command, one function per diagnostic section
class DoctorCommand : Runnable {
    @ParentCommand
    lateinit var parent: Main

    @Option(names = ["--json"], description = ["Emit a structured JSON report (one object per check + a summary)"])
    var json: Boolean = false

    @Option(
        names = ["--full"],
        description = [
            "Run expensive checks at full fidelity (full-disk-walk for orphans, full-table hydration scan).",
            "Default samples up to 5000 rows / 5000 disk files instead.",
        ],
    )
    var full: Boolean = false

    @Option(
        names = ["--offline"],
        description = [
            "Skip the one network check (an S3 profile's bucket-exposure probe, gkrost/unidrive-cli#1221).",
            "Everything else is local already. For scripted and air-gapped runs, where the endpoint must not be asked.",
        ],
    )
    var offline: Boolean = false

    override fun run() {
        // -v adds per-row detail under each check.
        val detail = parent.verbose

        val profile = parent.resolveCurrentProfile()
        val profileDir = parent.providerConfigDir()
        val syncRoot = profile.syncRoot

        // A config that cannot be read falls back to no excludes: doctor must still run on a wedged config.
        val excludePatterns: List<String> =
            try {
                parent.loadSyncConfig().effectiveExcludePatterns(profile.name)
            } catch (_: Throwable) {
                emptyList()
            }

        // Likewise for the cache folder and budget: fall back to the default (off).
        val cacheDir = SyncEngine.hydrationCacheRoot(SyncEngine.defaultHydrationCacheRoot(), profile.name)
        val cacheBudget: Long =
            try {
                parent.loadSyncConfig().hydrationCacheMaxBytes(profile.name)
            } catch (_: Throwable) {
                SyncConfig.DEFAULT_HYDRATION_CACHE_MAX_BYTES
            }

        val checks =
            runChecks(
                profileDir,
                syncRoot,
                full,
                excludePatterns = excludePatterns,
                cacheDir = cacheDir,
                cacheBudgetBytes = cacheBudget,
                mode = profile.mode,
                tombstoneRetentionDays = runCatching { parent.loadSyncConfig().tombstoneRetentionDays(profile.name) }.getOrDefault(DEFAULT_TOMBSTONE_RETENTION_DAYS),
            ) + credentialProtectionCheck(profileDir, parent.configBaseDir().resolve("config.toml"), profile.name) +
            listOfNotNull(sharedAccountCheck(parent.configBaseDir(), profile.name)) +
            listOfNotNull(bucketExposureCheck(profile), objectExposureCheck(profile, profileDir), changeChannelCheck(runningDaemonStatusReply(profile.name, parent.configBaseDir().resolve(profile.name))))
        if (json) {
            println(renderJson(checks))
        } else {
            println(renderText(profile.name, checks, detail))
        }

        val worst = checks.maxOfOrNull { it.severity.rank } ?: 0
        if (worst > 0) System.exit(worst)
    }

    // Live and dead rows, why the dead ones stay, WARN once they pile up.
    private fun checkStateRows(
        db: StateDatabase,
        retentionDays: Int,
        now: Instant,
    ): CheckResult {
        val gauge = db.deadLiveGaugeScan()
        val summary = gauge.summary() + if (gauge.dead > 0) "; " + db.deadRowReasons(retentionDays, now).summary(retentionDays) else ""
        return CheckResult("state-rows", if (gauge.accumulating()) Severity.WARN else Severity.OK, summary, emptyList())
    }

    /** Runs every check against the profile dir and sync root; internal for tests. */
    // Each input is its own parameter so a test can seed one at a time.
    @Suppress("LongParameterList")
    internal fun runChecks(
        profileDir: Path,
        syncRoot: Path,
        full: Boolean,
        nowOverride: Instant? = null,
        excludePatterns: List<String> = emptyList(),
        cacheDir: Path? = null,
        cacheBudgetBytes: Long = SyncConfig.DEFAULT_HYDRATION_CACHE_MAX_BYTES,
        mode: ProfileMode? = null,
        tombstoneRetentionDays: Int = DEFAULT_TOMBSTONE_RETENTION_DAYS,
    ): List<CheckResult> {
        val now = nowOverride ?: Instant.now()
        val results = mutableListOf<CheckResult>()
        results += checkLockLiveness(profileDir)
        // One state.db handle for all checks.
        val stateDb = profileDir.resolve("state.db")
        if (Files.exists(stateDb)) {
            // Read-only (mode=ro): no schema stamp or migration, so state.db stays byte-identical.
            val db = StateDatabase(stateDb, readOnly = true)
            try {
                val marker = results.size
                val outcome =
                    runCatching {
                        db.initialize()
                        results += checkCursorFreshness(db, now)
                        // A mount profile keeps hydrated bytes in its hydration cache.
                        results +=
                            if (mode == ProfileMode.MOUNT && cacheDir != null) {
                                checkHydrationDrift(db, cacheDir, full, "missing from the hydration cache")
                            } else {
                                checkHydrationDrift(db, syncRoot, full)
                            }
                        // Nothing local to orphan on a mount.
                        results +=
                            if (mode == ProfileMode.MOUNT) {
                                CheckResult("local-orphans", Severity.OK, "skipped: no sync root (a mount profile)", emptyList())
                            } else {
                                checkLocalOrphans(db, syncRoot, full, excludePatterns)
                            }
                        results += checkEffectiveScope(db)
                        results += checkStateRows(db, tombstoneRetentionDays, now)
                        results += checkQuotaFreshness(db, now)
                        results += checkWriteUploadFailures(db, mode, full)
                        results += checkBlockedRowsWithRemoteId(db, full)
                        results += checkUnresolvableRows(db, mode, full)
                    }
                if (outcome.isFailure) {
                    // A read-only open runs no additive migrations, so the first read of a missing column throws: report it as a
                    // state-db error.
                    results.subList(marker, results.size).clear()
                    val failure = outcome.exceptionOrNull()
                    // A damaged file is not an older schema: "run sync once" would be wrong advice.
                    results += CheckResult(
                        "state-db",
                        Severity.ERR,
                        if (failure != null && StateDbCorruptException.isCorruption(failure)) {
                            (failure as? StateDbCorruptException ?: StateDbCorruptException(stateDb, failure)).message.orEmpty()
                        } else {
                            "state.db could not be read read-only (an older schema or an incomplete one): ${failure?.message}"
                        },
                        emptyList(),
                    )
                }
            } finally {
                db.close()
            }
        } else {
            results += CheckResult(
                "cursor-freshness",
                Severity.WARN,
                "no state.db at $stateDb — profile has never synced",
                emptyList(),
            )
        }
        if (cacheDir != null) results += checkHydrationCache(cacheDir, cacheBudgetBytes)
        results += checkRecentDestructive(profileDir, now)
        return results
    }

    // Individual checks, one CheckResult each.

    /** Check 1: the pid of `.lock.pid` against the live processes. */
    internal fun checkLockLiveness(profileDir: Path): CheckResult {
        val name = "lock-liveness"
        val lockPid = profileDir.resolve(".lock.pid")
        if (!Files.exists(lockPid)) {
            return CheckResult(name, Severity.OK, "no lock file (no daemon running)", emptyList())
        }
        val pidStr = try {
            Files.readString(lockPid).trim()
        } catch (e: Exception) {
            return CheckResult(name, Severity.WARN, "lock file unreadable: ${e.message}", emptyList())
        }
        // `<pid> <mode>`; a legacy file holds the pid only.
        val pid = pidStr.substringBefore(' ').toLongOrNull()
            ?: return CheckResult(name, Severity.WARN, "lock file contents not a PID: '$pidStr'", emptyList())
        return if (isLockHolderAlive(pid, lockPid)) {
            CheckResult(name, Severity.OK, "daemon alive (PID $pid)", emptyList())
        } else {
            CheckResult(
                name,
                Severity.WARN,
                "stale lock — PID $pid is not running (consider removing $lockPid)",
                emptyList(),
            )
        }
    }

    /**
     * Check 2: warns when `last_full_scan` is unset or over 7 days old, or `pending_cursor_complete` is false: then
     * changes are under-reported until the next full scan.
     */
    internal fun checkCursorFreshness(
        db: StateDatabase,
        now: Instant,
    ): CheckResult {
        val name = "cursor-freshness"
        val cursor: CursorStateView = CursorState(db)
        val lastFullScan = cursor.lastFullScan
        val deltaCursor = cursor.deltaCursor
        val pendingCursor = cursor.pendingCursor
        val pendingComplete = cursor.pendingComplete.raw
        // What the gather could not read.
        val skippedPaths = cursor.skippedPaths
            ?.split('\n')?.filter { it.isNotEmpty() }.orEmpty()
        val detail = mutableListOf<String>()
        detail += "last_full_scan = ${lastFullScan ?: "(unset)"}"
        detail += "delta_cursor = ${deltaCursor ?: "(unset)"}"
        detail += "pending_cursor = ${pendingCursor ?: "(unset)"}"
        detail += "pending_cursor_complete = ${pendingComplete ?: "(unset)"}"
        detail += "pending_cursor_skipped_paths = ${skippedPaths.take(5).ifEmpty { listOf("(none)") }.joinToString()}"

        var severity = Severity.OK
        var summary = "fresh"

        if (lastFullScan != null) {
            val age = ageDaysOrNull(lastFullScan, now)
            if (age != null && age > 7) {
                severity = Severity.WARN
                summary = "last_full_scan is $age days old (> 7-day threshold)"
            }
        } else {
            severity = Severity.WARN
            summary = "last_full_scan never recorded"
        }
        if (pendingComplete == "false") {
            severity = Severity.WARN
            // Survives the run: a folder the walk could not list reads the same as a mid-pass interruption.
            summary =
                if (skippedPaths.isEmpty()) {
                    "pending_cursor_complete=false (the last gather was incomplete: a folder could not be listed, or the pass was interrupted — re-run sync; consider --reset if the skipped subtree matters)"
                } else {
                    val more = if (skippedPaths.size == 1) "" else " (and ${skippedPaths.size - 1} more)"
                    "pending_cursor_complete=false (the last gather could not read ${skippedPaths.first()}$more — items under it are not in the view; re-run sync; consider --reset if the skipped subtree matters)"
                }
        }
        return CheckResult(name, severity, summary, detail)
    }

    /** Check 3: up to 5000 hydrated rows (all with `--full`) whose file is missing. WARN > 50, ERR > 1000. */
    internal fun checkHydrationDrift(
        db: StateDatabase,
        syncRoot: Path,
        full: Boolean,
        where: String = "missing on disk",
    ): CheckResult {
        val name = "hydration-drift"
        // The sample alone, not every row as an object.
        val hydratedFiles = db.hydratedFiles(if (full) null else HYDRATION_SAMPLE)
        var missing = 0
        var invalid = 0
        val sampleMissing = mutableListOf<String>()
        for (entry in hydratedFiles) {
            val local = runCatching { syncRoot.resolve(entry.path.trimStart('/')) }.getOrNull()
            if (local == null) {
                invalid++
                if (sampleMissing.size < SAMPLE_DETAIL) sampleMissing += entry.path
            } else if (!Files.exists(local)) {
                missing++
                if (sampleMissing.size < SAMPLE_DETAIL) sampleMissing += entry.path
            }
        }
        val scope = if (full) "full table" else "sample ${hydratedFiles.size} rows"
        val severity = when {
            missing > 1000 -> Severity.ERR
            missing > 50 || invalid > 0 -> Severity.WARN
            else -> Severity.OK
        }
        val summary = "$missing of ${hydratedFiles.size} hydrated rows $where, $invalid invalid local name(s) ($scope)"
        val detail = mutableListOf<String>()
        if (sampleMissing.isNotEmpty()) {
            detail += "sample missing paths:"
            sampleMissing.forEach { detail += "  $it" }
        }
        return CheckResult(name, severity, summary, detail)
    }

    /**
     * Check 4: files under the sync root (5000 sampled, all with `--full`) without a row. Sidecar folders are
     * skipped.
     */
    internal fun checkLocalOrphans(
        db: StateDatabase,
        syncRoot: Path,
        full: Boolean,
        excludePatterns: List<String> = emptyList(),
    ): CheckResult {
        val name = "local-orphans"
        if (!Files.exists(syncRoot)) {
            return CheckResult(name, Severity.WARN, "sync root does not exist: $syncRoot", emptyList())
        }
        var orphanCount = 0
        var scanned = 0
        var excluded = 0
        val sampleOrphans = mutableListOf<String>()
        val sidecarDirs = setOf(FrozenNames.TRASH_DIR_NAME, FrozenNames.VERSIONS_DIR_NAME)
        Files.walk(syncRoot).use { stream ->
            for (p in stream.iterator()) {
                if (p == syncRoot) continue
                if (Files.isDirectory(p)) continue
                val dbPath = engineKey(syncRoot.relativize(p))
                if (dbPath == "/") continue
                val rel = dbPath.removePrefix("/")
                // Skip sidecar dirs
                if (sidecarDirs.any { rel == it || rel.startsWith("$it/") }) continue
                // Configured excludes (same key shape as LocalScanner.isExcluded), or every excluded file reads as an orphan.
                if (excludePatterns.any { pattern -> org.krost.unidrive.sync.Reconciler.matchesGlob(dbPath, pattern) }) {
                    excluded++
                    continue
                }
                scanned++
                if (db.getEntry(dbPath) == null) {
                    orphanCount++
                    if (sampleOrphans.size < SAMPLE_DETAIL) sampleOrphans += dbPath
                }
                if (!full && scanned >= ORPHAN_SAMPLE) break
            }
        }
        val scope = if (full) "full walk" else "sample $scanned files"
        val severity = if (orphanCount > 100) Severity.WARN else Severity.OK
        val excludedNote = if (excluded > 0) " (skipped $excluded excluded files)" else ""
        val summary = "$orphanCount orphans of $scanned files scanned ($scope)$excludedNote"
        val detail = mutableListOf<String>()
        if (sampleOrphans.isNotEmpty()) {
            detail += "sample orphans (on disk, no state.db row):"
            sampleOrphans.forEach { detail += "  $it" }
        }
        return CheckResult(name, severity, summary, detail)
    }

    /** Check 5: prints `effective_scope`; informational, SyncEngine enforces it. */
    internal fun checkEffectiveScope(db: StateDatabase): CheckResult {
        val name = "effective-scope"
        val scope = ScopeState(db).effectiveScope
        return if (scope == null) {
            CheckResult(name, Severity.OK, "no narrowed scope (full-tree sync)", emptyList())
        } else {
            CheckResult(
                name,
                Severity.OK,
                "scope = $scope (UD-256: bare bidirectional would refuse without --full-tree)",
                emptyList(),
            )
        }
    }

    /** Check 6: warns when `quota_fetched_at` is over 7 days old. */
    internal fun checkQuotaFreshness(
        db: StateDatabase,
        now: Instant,
    ): CheckResult {
        val name = "quota-freshness"
        val fetchedAt = QuotaState(db).fetchedAtText
        if (fetchedAt == null) {
            // A fresh state has never cached a quota: not a warning.
            return CheckResult(name, Severity.OK, "no cached quota yet (run `unidrive quota` to enable the freshness check)", emptyList())
        }
        val age = ageDaysOrNull(fetchedAt, now)
        return if (age != null && age > 7) {
            CheckResult(name, Severity.WARN, "quota cache is $age days old (> 7-day threshold)", listOf("fetched_at = $fetchedAt"))
        } else {
            CheckResult(name, Severity.OK, "quota cache is fresh (age=${age ?: "?"} days)", listOf("fetched_at = $fetchedAt"))
        }
    }

    /**
     * Rows written through a mount and never uploaded (`local:` remote_id with `last_error_at`): close() already
     * told the user it succeeded, so without this the data sits on disk silently. WARN while any can still recover.
     * The advice follows [mode] (a mount profile has no `sync`). Plan refusals are their own OK check: only the
     * plan or new content uploads them. [full] lists every path; the summary points to it, as the detail only
     * prints under -v.
     */
    internal fun checkWriteUploadFailures(
        db: StateDatabase,
        mode: ProfileMode? = null,
        full: Boolean = false,
    ): List<CheckResult> {
        val name = "write-upload-failures"
        // Every matching row, so the counts are exact even where the detail is a sample.
        val rows = db.writeUploadFailedPaths(Int.MAX_VALUE)
        if (rows.isEmpty()) {
            return listOf(CheckResult(name, Severity.OK, "no files written locally but unsynced", emptyList()))
        }
        fun sampled(lines: List<String>): List<String> =
            if (full || lines.size <= SAMPLE_DETAIL) lines else lines.take(SAMPLE_DETAIL)

        // In the summary, because the detail only prints under -v.
        fun fullListPointer(total: Int): String =
            if (!full && total > SAMPLE_DETAIL) "; `unidrive doctor --full --verbose` lists every path" else ""

        // By cause, most specific first: name block, request refusal, plain failure.
        val (nameBlocked, afterNames) = rows.partition { it.nameBlock != null }
        val (refused, failed) = afterNames.partition { it.uploadRefused != null }
        // A refusal with a deadline (plan, insecure shard URL) declines these bytes as such: it informs, not warns.
        val (planRefused, otherRefused) = refused.partition {
            UploadRefusals.reason(it.uploadRefused, it.localMtime, it.localSize)?.let(UploadRefusals::isDeadlineToken) == true
        }
        val results = mutableListOf<CheckResult>()
        val recoverableLines = buildList {
            for (row in nameBlocked) add("  ${row.path} — blocked by name: ${row.nameBlock?.substringBefore('|')}")
            for (row in otherRefused) {
                val reason = UploadRefusals.reason(row.uploadRefused, row.localMtime, row.localSize)
                add("  ${row.path} — refused by the provider${reason?.let { ": $it" } ?: ""}")
            }
            for (row in failed) add("  ${row.path} — upload attempt failed")
        }
        if (recoverableLines.isNotEmpty()) {
            val advice =
                if (mode == ProfileMode.MOUNT) {
                    "the daemon replays these uploads at startup — check it is running"
                } else {
                    "re-run sync to retry"
                }
            results +=
                CheckResult(
                    name,
                    Severity.WARN,
                    "${recoverableLines.size} file(s) written locally but not uploaded to cloud ($advice)" +
                        fullListPointer(recoverableLines.size),
                    listOf(if (full) "all unsynced paths (written locally, not uploaded), by cause:" else "sample unsynced paths (written locally, not uploaded), by cause:") +
                        sampled(recoverableLines),
                )
        }
        // Stays present as OK, so a consumer keyed on the name never reads "not run".
        if (recoverableLines.isEmpty() && planRefused.isNotEmpty()) {
            results += CheckResult(name, Severity.OK, "no recoverable files written locally but unsynced", emptyList())
        }
        if (planRefused.isNotEmpty()) {
            val planLines =
                planRefused.map { row ->
                    "  ${row.path} — refused until its deadline: ${UploadRefusals.reason(row.uploadRefused, row.localMtime, row.localSize)}"
                }
            results +=
                CheckResult(
                    "write-upload-plan-refusals",
                    Severity.OK,
                    "${planLines.size} file(s) the provider refuses for now (a changed plan, or https served again, uploads them)" +
                        fullListPointer(planLines.size),
                    sampled(planLines),
                )
        }
        return results
    }

    /**
     * Alive rows blocked by name (other than strict-name `name_incompatible` checks) that also carry a real cloud
     * `remote_id`: the item exists on the drive, yet the row is marked refused by name.
     */
    internal fun checkBlockedRowsWithRemoteId(
        db: StateDatabase,
        full: Boolean = false,
    ): CheckResult {
        val name = "blocked-rows-with-remote-id"
        val rows = db.blockedRowsWithRemoteId()
        if (rows.isEmpty()) {
            return CheckResult(name, Severity.OK, "no name-blocked rows carry a cloud remote_id", emptyList())
        }
        val lines = rows.map { "  ${it.path} — blocked by name: ${it.block.reason}" }
        val detail = if (full || lines.size <= SAMPLE_DETAIL) lines else lines.take(SAMPLE_DETAIL)
        val pointer = if (!full && lines.size > SAMPLE_DETAIL) "; `unidrive doctor --full --verbose` lists every path" else ""
        return CheckResult(
            name,
            Severity.WARN,
            "${rows.size} row(s) blocked by name yet carrying a cloud remote_id$pointer",
            listOf(if (full) "all name-blocked rows with a cloud remote_id:" else "sample name-blocked rows with a cloud remote_id:") + detail,
        )
    }

    /**
     * Alive rows whose download by remote id answered "gone" and that nothing healed: listed but not readable. A
     * refresh that delivers the path, or a read that succeeds, ends the mark.
     */
    internal fun checkUnresolvableRows(
        db: StateDatabase,
        mode: ProfileMode? = null,
        full: Boolean = false,
    ): CheckResult {
        val name = "unresolvable-rows"
        val rows = db.downloadQuarantinedPaths(Int.MAX_VALUE)
        if (rows.isEmpty()) return CheckResult(name, Severity.OK, "every listed file resolved when it was last read", emptyList())
        val advice =
            if (mode == ProfileMode.MOUNT) {
                "run `unidrive refresh`; the daemon log names each with its reason (#40)"
            } else {
                "a re-run of sync leaves these rows alone: the mark ends only when the cloud delivers the item changed or renamed, or, for a strict-name refusal, once strict mode is off"
            }
        val pointer = if (!full && rows.size > SAMPLE_DETAIL) "; `unidrive doctor --full --verbose` lists every path" else ""
        val lines = rows.map { (path, at) -> "  $path${at?.let { " — since $it" } ?: ""}" }
        return CheckResult(
            name,
            Severity.WARN,
            "${rows.size} listed file(s) whose cloud copy does not resolve by the id the state keeps ($advice)$pointer",
            listOf(if (full) "all unresolvable rows:" else "sample unresolvable rows:") +
                if (full || lines.size <= SAMPLE_DETAIL) lines else lines.take(SAMPLE_DETAIL),
        )
    }

    /**
     * Hydration cache size against `hydration_cache_max_bytes` (0 = unlimited, below 0 = off). Over budget is worth
     * a WARN: eviction keeps open, queued, failed and unsynced files, so a cache that stays over holds bytes that
     * exist nowhere else (or no pass has run yet).
     */
    internal fun checkHydrationCache(
        cacheDir: Path,
        budgetBytes: Long,
    ): CheckResult {
        val name = "hydration-cache"
        var bytes = 0L
        var files = 0
        if (Files.isDirectory(cacheDir)) {
            Files.walk(cacheDir).use { stream ->
                for (p in stream.iterator()) {
                    if (Files.isRegularFile(p)) {
                        files++
                        bytes += runCatching { Files.size(p) }.getOrDefault(0L)
                    }
                }
            }
        }
        val budget =
            when {
                budgetBytes > 0 -> formatBytes(budgetBytes)
                budgetBytes == 0L -> "unlimited"
                else -> "off (no content cache)"
            }
        val summary = "$files file(s), ${formatBytes(bytes)} of $budget budget ($cacheDir)"
        val over = budgetBytes > 0 && bytes > budgetBytes
        return CheckResult(
            name,
            if (over) Severity.WARN else Severity.OK,
            if (over) "$summary: over budget (protected files cannot be evicted; the daemon trims at start and after each close)" else summary,
            emptyList(),
        )
    }

    private fun formatBytes(n: Long): String = if (n < 0) "$n B" else formatSizePrecise(n)

    /**
     * Check 7: `Delete` actions per day in the last 7 days of `audit-*.jsonl`. WARN over 50, ERR over 200. Only the
     * two needed fields are parsed, as the schema may change.
     */
    internal fun checkRecentDestructive(
        profileDir: Path,
        now: Instant,
    ): CheckResult {
        val name = "recent-destructive"
        if (!Files.isDirectory(profileDir)) {
            return CheckResult(name, Severity.OK, "no profile dir at $profileDir — nothing to check", emptyList())
        }
        val today = LocalDate.ofInstant(now, ZoneOffset.UTC)
        val perDay = sortedMapOf<LocalDate, Int>()
        val sampleDeletes = mutableListOf<String>()
        val parser = Json { ignoreUnknownKeys = true; isLenient = true }

        Files.list(profileDir).use { stream ->
            stream
                .filter { it.fileName.toString().startsWith("audit-") && it.fileName.toString().endsWith(".jsonl") }
                .forEach { file ->
                    // audit-YYYY-MM-DD.jsonl
                    val dateStr = file.fileName.toString().removePrefix("audit-").removeSuffix(".jsonl")
                    val date = try {
                        LocalDate.parse(dateStr)
                    } catch (_: Exception) {
                        return@forEach
                    }
                    if (today.toEpochDay() - date.toEpochDay() > 7) return@forEach
                    try {
                        Files.newBufferedReader(file).useLines { lines ->
                            for (line in lines) {
                                if (line.isBlank()) continue
                                val obj = try {
                                    parser.parseToJsonElement(line)
                                } catch (_: Exception) {
                                    continue
                                }
                                val action = obj.fieldString("action") ?: continue
                                if (action != "Delete") continue
                                perDay.merge(date, 1) { a, b -> a + b }
                                if (sampleDeletes.size < 3) {
                                    val path = obj.fieldString("path") ?: "?"
                                    sampleDeletes += "[$date] $path"
                                }
                            }
                        }
                    } catch (_: Exception) {
                        // unreadable audit file: skip
                    }
                }
        }
        val worstDay = perDay.maxByOrNull { it.value }
        val severity = when {
            worstDay != null && worstDay.value > 200 -> Severity.ERR
            worstDay != null && worstDay.value > 50 -> Severity.WARN
            else -> Severity.OK
        }
        val summary = if (worstDay != null) {
            "worst day: ${worstDay.value} deletes on ${worstDay.key} " +
                "(total over ${perDay.size} day(s): ${perDay.values.sum()})"
        } else {
            "no deletes in last 7 days"
        }
        val detail = mutableListOf<String>()
        if (perDay.isNotEmpty()) {
            detail += "per-day delete counts:"
            for ((date, count) in perDay) detail += "  $date  $count"
        }
        if (sampleDeletes.isNotEmpty()) {
            detail += "sample destructive paths:"
            sampleDeletes.forEach { detail += "  $it" }
        }
        return CheckResult(name, severity, summary, detail)
    }

    /** Check 8's probe: a status, an unreached endpoint, or the 10 s guard. A redirect carries the answer's region. */
    internal sealed interface BucketAnswer {
        data class Status(
            val code: Int,
            val bucketRegion: String? = null,
        ) : BucketAnswer

        data object Unreachable : BucketAnswer

        data object TimedOut : BucketAnswer
    }

    /** For the object probe: a key, nothing, or unreadable state. */
    internal sealed interface KnownObject {
        data class Key(
            val key: String,
        ) : KnownObject

        data object None : KnownObject

        data object Unreadable : KnownObject
    }

    // Rendering.

    internal fun renderText(
        profileName: String,
        checks: List<CheckResult>,
        detail: Boolean,
    ): String =
        buildString {
            appendLine("unidrive doctor — profile '$profileName'")
            appendLine("build: ${BuildInfoReport.versionLine()}")
            appendLine()
            for (c in checks) {
                val glyph = when (c.severity) {
                    Severity.OK -> "OK "
                    Severity.INFO -> "INFO"
                    Severity.WARN -> "WARN"
                    Severity.ERR -> "ERR "
                }
                appendLine("[$glyph] ${c.check}: ${c.summary}")
                if (detail && c.detail.isNotEmpty()) {
                    for (line in c.detail) appendLine("       $line")
                }
            }
            appendLine()
            val warnCount = checks.count { it.severity == Severity.WARN }
            val errCount = checks.count { it.severity == Severity.ERR }
            appendLine("Summary: ${checks.size} checks, $warnCount warning(s), $errCount error(s)")
        }

    internal fun renderJson(checks: List<CheckResult>): String {
        val json = Json { prettyPrint = true }
        val element = buildJsonObject {
            put("version", JsonPrimitive(1))
            put("build", BuildInfoReport.json())
            put("warn_count", JsonPrimitive(checks.count { it.severity == Severity.WARN }))
            put("err_count", JsonPrimitive(checks.count { it.severity == Severity.ERR }))
            put(
                "checks",
                buildJsonArray {
                    for (c in checks) {
                        add(
                            buildJsonObject {
                                put("check", JsonPrimitive(c.check))
                                put("severity", JsonPrimitive(c.severity.name.lowercase()))
                                put("summary", JsonPrimitive(c.summary))
                                put(
                                    "detail",
                                    buildJsonArray { c.detail.forEach { add(JsonPrimitive(it)) } },
                                )
                            },
                        )
                    }
                },
            )
        }
        return json.encodeToString(JsonElement.serializer(), element)
    }

    // Internals.

    internal data class CheckResult(
        val check: String,
        val severity: Severity,
        val summary: String,
        val detail: List<String>,
    )

    // INFO: not a problem; like OK it leaves the exit code and counts alone.
    internal enum class Severity(val rank: Int) {
        OK(0),
        INFO(0),
        WARN(1),
        ERR(2),
    }

    companion object {
        // 5000 rows: enough to catch the thresholds on a 200k-entry profile in bounded time.
        internal const val HYDRATION_SAMPLE = 5_000
        internal const val ORPHAN_SAMPLE = 5_000

        // Bound of the one bucket-exposure request.
        internal const val BUCKET_PROBE_TIMEOUT_MS = 10_000L

        // Sample size of the detail blocks.
        internal const val SAMPLE_DETAIL = 5

        /** Age in whole days of an ISO-8601 instant; null if unparseable. */
        internal fun ageDaysOrNull(
            isoTimestamp: String,
            now: Instant,
        ): Long? =
            try {
                val ts = Instant.parse(isoTimestamp)
                Duration.between(ts, now).toDays()
            } catch (_: Exception) {
                null
            }

        /** Flat string fields only. */
        internal fun JsonElement.fieldString(key: String): String? =
            try {
                val obj = (this as? JsonObject) ?: return null
                val v = obj[key] as? JsonPrimitive ?: return null
                v.contentOrNull
            } catch (_: Exception) {
                null
            }
    }
}

// Not checked yet: state-vs-config drift, recent failure spike (failures.jsonl), credential health, scan rate.
