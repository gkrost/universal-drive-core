package org.krost.unidrive.cli

import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.CredentialHealth
import org.krost.unidrive.engine.CursorState
import org.krost.unidrive.engine.CursorStateView
import org.krost.unidrive.engine.DuplicateNames
import org.krost.unidrive.engine.ScopeState
import org.krost.unidrive.ProviderRegistry
import org.krost.unidrive.authenticateAndLog
import org.krost.unidrive.sync.ExcludePatterns
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.NoDefaultProfileException
import org.krost.unidrive.sync.ProfileInfo
import org.krost.unidrive.sync.RawSyncConfig
import org.krost.unidrive.sync.Reconciler
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.SyncScope
import org.krost.unidrive.sync.UploadRefusals
import org.krost.unidrive.sync.fileTotals
import org.krost.unidrive.sync.scanAliveRowsOncePerPath
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.ParentCommand
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter
import java.util.concurrent.Callable

// HYDRATED: downloaded bytes physically on disk. PENDING: bytes added locally and not yet uploaded.
data class AccountRow(
    val profileName: String,
    val status: String, // "ok", "err", "auth", "dim"
    val statusLabel: String, // "[✔ OK]", "[✘ ERR]", "[✘ AUTH]", "[– –]"
    val sparse: Int,
    val cloudSize: String,
    val hydratedSize: String,
    val pendingSize: String,
    val lastSync: String,
)

data class ProviderGroup(
    val type: String,
    val displayName: String,
    val accounts: List<AccountRow>,
)

/**
 * HYDRATED (`remoteId != null`) and PENDING (`remoteId == null`) bytes of the status table. Folders and
 * placeholders count in neither.
 */
internal data class LocalSizeBuckets(
    val hydratedBytes: Long,
    val pendingBytes: Long,
)

/** Counts read from a `tracking.db`; [synced] is state `TrackedSynced`, [pending] any `Pending*` state. */
internal data class TrackingDbCounts(
    val total: Int,
    val synced: Int,
    val pending: Int,
    val cloudBytes: Long,
    val localBytes: Long,
)

/** Plain JDBC; null when [dbPath] is missing, not SQLite, or lacks `tracking_entries`. */
internal fun readTrackingDbCounts(dbPath: Path): TrackingDbCounts? {
    if (!Files.exists(dbPath)) return null
    return try {
        DriverManager.getConnection("jdbc:sqlite:$dbPath").use { conn ->
            var total = 0
            var synced = 0
            var pending = 0
            var cloudBytes = 0L
            var localBytes = 0L
            conn.createStatement().use { stmt ->
                stmt.executeQuery(
                    "SELECT state, COUNT(*), " +
                        "SUM(CASE WHEN remote_file_id IS NOT NULL THEN COALESCE(remote_size,0) ELSE 0 END), " +
                        "SUM(COALESCE(local_size,0)) " +
                        "FROM tracking_entries GROUP BY state",
                ).use { rs ->
                    while (rs.next()) {
                        val state = rs.getString(1) ?: continue
                        val count = rs.getInt(2)
                        val cloud = rs.getLong(3)
                        val local = rs.getLong(4)
                        total += count
                        cloudBytes += cloud
                        localBytes += local
                        if (state == "TrackedSynced") synced += count
                        if (state.startsWith("Pending")) pending += count
                    }
                }
            }
            TrackingDbCounts(total, synced, pending, cloudBytes, localBytes)
        }
    } catch (_: Exception) {
        null
    }
}

internal fun computeLocalSizeBuckets(entries: List<org.krost.unidrive.sync.model.SyncEntry>): LocalSizeBuckets {
    var hydrated = 0L
    var pending = 0L
    for (e in entries) {
        // Outside the predicate on purpose: a sparse partial download (remoteId null, not hydrated) has no real bytes and
        // belongs in neither bucket. For the rest, pending is the whole predicate, not its remoteId half.
        if (e.isFolder || !e.isHydrated) continue
        val size = e.localSize ?: 0L
        if (e.isPendingUpload) pending += size else hydrated += size
    }
    return LocalSizeBuckets(hydrated, pending)
}

@Command(name = "status", description = ["Show sync status"], mixinStandardHelpOptions = true)
class StatusCommand : Callable<Int> {
    @ParentCommand
    lateinit var parent: Main

    @Option(names = ["-a", "--all"], description = ["Show status for all configured providers and accounts"])
    var all: Boolean = false

    @Option(names = ["--check-auth"], description = ["Check credential health for configured profiles (offline, no network calls)"])
    var checkAuth: Boolean = false

    @Option(names = ["--audit"], description = ["Cross-check state.db against remote quota and surface the enumeration gap (UD-316)"])
    var audit: Boolean = false

    @Option(
        names = ["--pending"],
        description = [
            "Print the count of pending transfers (downloads + uploads) that a follow-up `unidrive apply`",
            "would drain. Reads state.db only — no network calls. Useful as a no-op preview.",
        ],
    )
    var pending: Boolean = false

    @Option(names = ["--json"], description = ["Print the status of one profile as JSON (its row and its duplicate names); with --pending, the read-only pending-writes report"])
    var json: Boolean = false

    override fun call(): Int {
        // Without -p and no default_profile, resolution falls back to implicit localfs, which looks like nothing is
        // configured: name the remedy instead. -a and --check-auth answer without a default.
        if (!all && !checkAuth && parent.provider == null) {
            val configFile = parent.configBaseDir().resolve("config.toml")
            val raw =
                if (Files.exists(configFile)) {
                    SyncConfig.parseRaw(Files.readString(configFile), configFile.toString())
                } else {
                    SyncConfig.parseRaw("[general]\n")
                }
            noDefaultProfileNotice(parent.provider, raw)?.let {
                System.err.println(it)
                System.exit(1)
            }
        }
        statusJsonConflict(json, all, checkAuth, audit)?.let {
            System.err.println(it)
            return 2
        }
        return when {
            checkAuth -> if (showCredentialHealthReport()) 0 else 1
            audit -> showAuditReport().let { 0 }
            pending -> (if (json) PendingWritesReport.printFor(parent) else showPendingReport()).let { 0 }
            all -> showMultiProviderStatus().let { 0 }
            else -> showSingleProviderStatus().let { 0 }
        }
    }

    /**
     * Pending transfers from state.db alone, no network: non-hydrated non-folder rows (download) and `remoteId IS
     * NULL` rows (upload) that the keep-local rules do not hold here.
     */
    private fun showPendingReport() {
        val profile = parent.resolveCurrentProfile()
        val configDir = parent.configBaseDir().resolve(profile.name)
        if (runningDaemonStatusReply(profile.name, configDir)?.let { printDaemonPending(profile.name, it) } == true) return // #706
        val stateDbPath = configDir.resolve("state.db")
        if (!Files.exists(stateDbPath)) {
            println("No state.db for profile '${profile.name}' — nothing pending.")
            return
        }
        val db = StateDatabase(stateDbPath, readOnly = true)
        var downloadsPending = 0
        var uploadsPending = 0
        var downloadBytes = 0L
        var uploadBytes = 0L
        val refusedUploads = mutableListOf<Pair<String, String>>()
        try {
            db.initialize()
            // The daemon's rule behind `uploads.pending`: what the rules keep here is never uploaded.
            val keepsLocal = PendingGate.keepsLocal(parent.configBaseDir(), profile.name, db)
            val changedOnBothSides = waitingConflictsOf(profile, db)
            db.scanAliveRowsOncePerPath { row ->
                val entry = row.entry().takeUnless { it.isFolder || changedOnBothSides.add(it) } ?: return@scanAliveRowsOncePerPath
                if (!entry.isHydrated) {
                    downloadsPending++
                    downloadBytes += entry.remoteSize
                    return@scanAliveRowsOncePerPath
                }
                if (!entry.isPendingUpload || keepsLocal(entry.path)) return@scanAliveRowsOncePerPath
                val refusal = db.uploadRefusal(entry.path)
                if (UploadRefusals.holds(refusal, entry.localMtime, entry.localSize)) {
                    refusedUploads += entry.path to UploadRefusals.reason(refusal, entry.localMtime, entry.localSize).orEmpty()
                    return@scanAliveRowsOncePerPath
                }
                uploadsPending++
                uploadBytes += entry.localSize ?: 0L
            }
            waitingText(profile, db, changedOnBothSides.count).forEach(::println)
        } finally {
            db.close()
        }
        val total = downloadsPending + uploadsPending
        if (total == 0) {
            if (refusedUploads.isEmpty()) {
                println("No pending transfers for profile '${profile.name}'. (state.db has no UD-225/UD-901 markers — nothing for `apply` to do.)")
            } else {
                println("No retryable transfers for profile '${profile.name}'.")
                refusedUploads.forEach { (path, reason) -> println("  Upload refused: $path — $reason") }
            }
            return
        }
        println("Pending transfers for ${AnsiHelper.bold(profile.name)}:")
        if (downloadsPending > 0) {
            println("  Download: $downloadsPending file(s), ${CliProgressReporter.formatSize(downloadBytes)}")
        }
        if (uploadsPending > 0) {
            println("  Upload:   $uploadsPending file(s), ${CliProgressReporter.formatSize(uploadBytes)}")
        }
        refusedUploads.forEach { (path, reason) -> println("  Upload refused: $path — $reason") }
        println("Run `unidrive -p ${profile.name} apply` to drain.")
    }

    private fun showAuditReport() {
        val profile = parent.resolveCurrentProfile()
        val baseDir = parent.configBaseDir()
        val configDir = baseDir.resolve(profile.name)
        val provider = parent.createProvider()
        val report =
            try {
                buildAuditReport(profile, configDir, provider)
            } catch (e: AuthenticationException) {
                parent.handleAuthError(e, provider)
                return
            }
        println(StatusAudit.formatAuditReport(report))
    }

    private fun buildAuditReport(
        profile: ProfileInfo,
        configDir: Path,
        provider: CloudProvider,
    ): AuditReport {
        // Local state aggregates (no writes).
        var trackedFiles = 0
        var trackedBytes = 0L
        var nonHydrated = 0
        var lastFullScan: String? = null
        var pendingCursor: String? = null
        var duplicateNames: List<Pair<String, String>> = emptyList()

        val stateDbPath = configDir.resolve("state.db")
        if (Files.exists(stateDbPath)) {
            val db = StateDatabase(stateDbPath, readOnly = true)
            try {
                db.initialize()
                val totals = db.fileTotals() // #841 (#749-8): one aggregate query, not every row as an object
                trackedFiles = totals.files
                trackedBytes = totals.remoteBytes
                nonHydrated = totals.notHydrated
                val cursor: CursorStateView = CursorState(db)
                lastFullScan = cursor.lastFullScan
                pendingCursor = cursor.pendingCursor
                // Items kept under a decorated name (unresolved duplicates).
                duplicateNames = duplicateNamesOf(db)
            } finally {
                db.close()
            }
        }

        // Quota only with QuotaExact: others (S3, SFTP, WebDAV) would show a misleading "0 B used".
        val quota =
            if (Capability.QuotaExact in provider.capabilities()) {
                runBlocking(org.krost.unidrive.http.Priority.Foreground) {
                    provider.authenticateAndLog()
                    StatusAudit.quotaOrNull(provider)
                }
            } else {
                null
            }

        val extraFields = provider.statusFields()

        return AuditReport(
            profileName = profile.name,
            providerDisplayName = providerDisplayName(profile.type),
            quota = quota,
            trackedFiles = trackedFiles,
            trackedBytes = trackedBytes,
            nonHydrated = nonHydrated,
            pendingCursor = pendingCursor,
            lastFullScan = lastFullScan,
            extraFields = extraFields,
            duplicateNames = duplicateNames,
        )
    }

    private fun showSingleProviderStatus() {
        val baseDir = parent.configBaseDir()
        // No profile to name: resolveCurrentProfile prints why and exits.
        val requestedName =
            parent.provider
                ?: try {
                    SyncConfig.resolveDefaultProfile(baseDir)
                } catch (_: NoDefaultProfileException) {
                    parent.resolveCurrentProfile().name
                }
        val configFile = baseDir.resolve("config.toml")
        val raw =
            if (Files.exists(configFile)) SyncConfig.parseRaw(Files.readString(configFile), configFile.toString())
            else SyncConfig.parseRaw("[general]\n")
        val profile =
            if (resolvesSingleProfileViaConfig(requestedName, raw)) {
                // A configured or type-resolved name takes the full resolution path, and must be tried before the orphan dir.
                parent.resolveCurrentProfile()
            } else {
                // An orphan dir of that exact name; else resolveCurrentProfile reports the error and exits.
                discoverProfiles(baseDir).find { it.name == requestedName && it.isOrphan }
                    ?: parent.resolveCurrentProfile()
            }
        val configDir = baseDir.resolve(profile.name)
        val row = buildAccountRow(profile, baseDir, configDir, fetchQuotaUsedIfSupported(profile, configDir))
        if (json) {
            println(statusJson(profile, row, readDuplicateNames(configDir)))
            return
        }
        val group = ProviderGroup(profile.type, providerDisplayName(profile.type), listOf(row))
        val ansi = AnsiHelper.isAnsiSupported()
        renderTable(listOf(group), ansi)
        printScopeLine(profile, configDir, raw)
        StatusAudit.duplicateNameLines(readDuplicateNames(configDir)).forEach(::println)
    }

    // (decorated local path, cloud path); empty on any read failure: status must not crash on an unreadable state.db.
    private fun readDuplicateNames(configDir: Path): List<Pair<String, String>> =
        runCatching {
            val stateDbPath = configDir.resolve("state.db")
            if (!Files.exists(stateDbPath)) return emptyList()
            val db = StateDatabase(stateDbPath, readOnly = true)
            try {
                db.initialize()
                duplicateNamesOf(db)
            } finally {
                db.close()
            }
        }.getOrDefault(emptyList())

    private fun duplicateNamesOf(db: StateDatabase): List<Pair<String, String>> =
        DuplicateNames.decoratedTwins(db.rowsWithRemotePath()).map { (path, remotePath, _) -> path to remotePath }

    // `status --json`: the table's row and the duplicate names.
    private fun statusJson(
        profile: ProfileInfo,
        row: AccountRow,
        duplicateNames: List<Pair<String, String>>,
    ): JsonObject =
        buildJsonObject {
            put("profile", profile.name)
            put("type", profile.type)
            put("status", row.status)
            put("sparse", row.sparse)
            put("cloud_size", row.cloudSize)
            put("hydrated_size", row.hydratedSize)
            put("pending_size", row.pendingSize)
            put("last_sync", row.lastSync)
            put("duplicate_names", StatusAudit.duplicateNamesJson(duplicateNames))
        }

    private fun printScopeLine(
        profile: ProfileInfo,
        configDir: Path,
        raw: RawSyncConfig,
    ) {
        val configured =
            try {
                SyncScope.fromConfig(profile.rawProvider?.sync_path, profile.name)
            } catch (e: IllegalArgumentException) {
                println("Sync scope: invalid: ${e.message}")
                return
            }
        scopeStatusLine(configured, try { persistedScope(configDir) } catch (_: IllegalStateException) { emptyList() })?.let { println(it) } // an older schema has no scope to show
        if (configured.isNotEmpty()) {
            val excludes = scopeExcludes(profile, raw)
            val outside =
                SyncScope.outOfScopeLocal(profile.syncRoot, configured) { path ->
                    excludes.any { Reconciler.matchesGlob(path, it) }
                }
            outOfScopeLine(outside)?.let { println(it) }
        }
    }

    // Built-in, [general] and profile excludes, as sync matches them. A config that will not load still has these.
    private fun scopeExcludes(
        profile: ProfileInfo,
        raw: RawSyncConfig,
    ): List<String> =
        runCatching { parent.loadSyncConfig().effectiveExcludePatterns(profile.name) }
            .getOrElse {
                ExcludePatterns.accepted(
                    SyncConfig.DEFAULT_EXCLUDE_PATTERNS +
                        raw.general.exclude_patterns.orEmpty() +
                        profile.rawProvider?.exclude_patterns.orEmpty(),
                )
            }

    private fun showMultiProviderStatus() {
        val baseDir = parent.configBaseDir()
        val ansi = AnsiHelper.isAnsiSupported()
        val profiles = discoverProfiles(baseDir)
        // Nothing configured: answer as plain `status` does, not with registered provider types as accounts.
        if (profiles.isEmpty()) parent.reportConfigMissingAndExit(baseDir.resolve("config.toml"))
        val accountsByType = mutableMapOf<String, MutableList<AccountRow>>()

        for (profile in profiles) {
            val configDir = baseDir.resolve(profile.name)
            val row = buildAccountRow(profile, baseDir, configDir, fetchQuotaUsedIfSupported(profile, configDir))
            accountsByType.getOrPut(profile.type) { mutableListOf() }.add(row)
        }

        val groups =
            accountsByType
                .map { (type, accounts) ->
                    val sorted = accounts.sortedWith(compareBy<AccountRow> { it.status != "ok" }.thenBy { it.profileName })
                    ProviderGroup(type, providerDisplayName(type), sorted)
                }.sortedBy { it.displayName }

        renderTable(groups, ansi)
        // No room for a scope column, and a scoped profile must not look like a whole-drive one.
        scopeLinesForProfiles(profiles, baseDir).forEach { println(it) }
    }

    private fun showCredentialHealthReport(): Boolean {
        val baseDir = parent.configBaseDir()
        val profiles = discoverProfiles(baseDir)
        if (profiles.isEmpty()) {
            println("No configured profiles found.")
            return true
        }

        println("Credential health check (offline — no network calls):")
        println()
        var allHealthy = true
        for (profile in profiles) {
            val configDir = baseDir.resolve(profile.name)
            val displayName = profileDisplayLabel(profile)
            val health = parent.checkCredentialHealth(profile, configDir)
            val (icon, message) =
                when (health) {
                    is CredentialHealth.Ok -> GlyphRenderer.tick() to "OK"
                    is CredentialHealth.Warning -> GlyphRenderer.warn() to health.message
                    is CredentialHealth.Missing -> GlyphRenderer.cross() to health.message
                    is CredentialHealth.ExpiresIn -> GlyphRenderer.warn() to health.message
                }
            val hint = if (credentialNeedsReauth(health)) " — ${reauthHint(profile.name)}" else ""
            if (credentialNeedsReauth(health)) allHealthy = false
            val line = "  $icon  $displayName: $message$hint"
            if (health is CredentialHealth.Ok) println(line) else System.err.println(line)
        }
        return allHealthy
    }

    /**
     * The provider's authoritative quota.used for QuotaExact providers (the enumerated sum under-reports: no version
     * history, recycle bin or OneNote metadata). null = fall back to that sum.
     *
     * status never prompts: it does not authenticate a profile whose offline health is not `Ok`.
     */
    private fun fetchQuotaUsedIfSupported(
        profile: ProfileInfo,
        configDir: Path,
    ): Long? {
        if (!shouldProbeRemoteForStatus(parent.checkCredentialHealth(profile, configDir))) return null
        return statusQuotaUsed(
            holder = profileLockHolder(configDir),
            fromDaemon = { daemonQuotaUsed(profile, configDir) },
            fromProvider = { providerQuotaUsed(profile, configDir) },
        )
    }

    // The running daemon's quota.used_bytes; null when it does not answer or keeps no account quota.
    private fun daemonQuotaUsed(
        profile: ProfileInfo,
        configDir: Path,
    ): Long? =
        try {
            val socketPath = IpcServer.defaultSocketPath(profile.name)
            requestDaemonStatus(IpcEndpoint(socketPath, configDir, profile.name))?.let(::quotaUsedOfStatusReply)
        } catch (_: Exception) {
            null
        }

    // This command's own provider: no process holds the profile, so its sign-in races nobody's.
    private fun providerQuotaUsed(
        profile: ProfileInfo,
        configDir: Path,
    ): Long? {
        val provider =
            try {
                parent.createProviderFor(profile, configDir)
            } catch (_: Exception) {
                return null
            }
        return try {
            if (Capability.QuotaExact !in provider.capabilities()) return null
            runBlocking(org.krost.unidrive.http.Priority.Foreground) {
                provider.authenticateAndLog()
                if (!provider.isAuthenticated) return@runBlocking null
                provider.quota().used
            }
        } catch (_: Exception) {
            // Auth, network or config failure: the caller uses the enumerated sum.
            null
        } finally {
            runCatching { provider.close() }
        }
    }

    private fun buildAccountRow(
        profile: ProfileInfo,
        baseDir: Path,
        configDir: Path,
        // null = use the enumerated remoteSize sum.
        quotaUsed: Long? = null,
    ): AccountRow {
        val stateDbPath = configDir.resolve("state.db")
        val hasDb = Files.exists(stateDbPath)
        // Always the profile name: "default" was ambiguous with two profiles of one type.
        val label = profile.name

        // An orphan has no provider type to authenticate against; show what its state.db holds.
        if (profile.isOrphan) {
            return buildOrphanAccountRow(label, stateDbPath, hasDb)
        }

        // tracking.db marks the tracking-set engine and wins over a co-existing state.db. The credential health still
        // applies: a broken sign-in must not show as [TS].
        val trackingDbPath = configDir.resolve("tracking.db")
        val tsCounts = readTrackingDbCounts(trackingDbPath)
        if (tsCounts != null) {
            val tsHealth = parent.checkCredentialHealth(profile, configDir)
            return buildTrackingSetAccountRow(label, tsCounts, tsHealth)
        }

        val health = parent.checkCredentialHealth(profile, configDir)
        val effectiveCanAuth =
            health is org.krost.unidrive.CredentialHealth.Ok ||
                health is org.krost.unidrive.CredentialHealth.ExpiresIn
        val isExpiring = health is org.krost.unidrive.CredentialHealth.ExpiresIn

        if (!hasDb && !effectiveCanAuth) {
            return AccountRow(
                profileName = label,
                status = "dim",
                statusLabel = GlyphRenderer.inactiveLabel(),
                sparse = 0,
                cloudSize = "0 B",
                hydratedSize = "0 B",
                pendingSize = "0 B",
                lastSync = "never",
            )
        }

        if (!hasDb && effectiveCanAuth) {
            // ExpiresIn renders as STALE: the STATUS column is 10 chars wide; `--check-auth` shows health.message.
            val statusLabel = if (isExpiring) GlyphRenderer.warnLabel("STALE") else GlyphRenderer.okLabel()
            return AccountRow(
                profileName = label,
                status = if (isExpiring) "warn" else "ok",
                statusLabel = statusLabel,
                sparse = 0,
                cloudSize = "0 B",
                hydratedSize = "0 B",
                pendingSize = "0 B",
                lastSync = "never",
            )
        }

        try {
            // One aggregate query, not every row as an object.
            val db = StateDatabase(stateDbPath, readOnly = true)
            val (aggregates, lastSyncRaw) =
                try {
                    db.initialize()
                    db.statusAggregates() to CursorState(db).lastFullScan
                } finally {
                    db.close()
                }
            val sparseCount = aggregates.sparseFiles
            val totalRemoteSize = aggregates.remoteBytes
            // The authoritative quota.used where there is one.
            val cloudSizeBytes = quotaUsed ?: totalRemoteSize
            // HYDRATED and PENDING: see LocalSizeBuckets.
            val hydratedBytes = aggregates.hydratedBytes
            val pendingBytes = aggregates.pendingBytes
            val lastSyncFormatted = formatLastSync(lastSyncRaw)

            if (!effectiveCanAuth) {
                return AccountRow(
                    profileName = label,
                    status = "auth",
                    statusLabel = GlyphRenderer.authFailLabel(),
                    sparse = sparseCount,
                    cloudSize = CliProgressReporter.formatSize(cloudSizeBytes),
                    hydratedSize = CliProgressReporter.formatSize(hydratedBytes),
                    pendingSize = CliProgressReporter.formatSize(pendingBytes),
                    lastSync = lastSyncFormatted,
                )
            } else {
                // A live `sync --watch` refreshes last_full_scan every poll, so an expiring token with a recent scan is OK, not
                // STALE. The grace scales with max_poll_interval.
                val (rowStatus, statusLabel) =
                    legacyRowStatus(isExpiring, lastSyncRaw, Instant.now(), staleGraceFor(baseDir))
                return AccountRow(
                    profileName = label,
                    status = rowStatus,
                    statusLabel = statusLabel,
                    sparse = sparseCount,
                    cloudSize = CliProgressReporter.formatSize(cloudSizeBytes),
                    hydratedSize = CliProgressReporter.formatSize(hydratedBytes),
                    pendingSize = CliProgressReporter.formatSize(pendingBytes),
                    lastSync = lastSyncFormatted,
                )
            }
        } catch (_: Exception) {
            return AccountRow(
                profileName = label,
                status = "err",
                statusLabel = GlyphRenderer.errLabel(),
                sparse = 0,
                cloudSize = "0 B",
                hydratedSize = "0 B",
                pendingSize = "0 B",
                lastSync = "unknown",
            )
        }
    }

    /** A profile directory with no `[providers.*]` section: always `[? ORPHAN]`, figures from state.db if any. */
    private fun buildOrphanAccountRow(
        label: String,
        stateDbPath: Path,
        hasDb: Boolean,
    ): AccountRow {
        if (!hasDb) {
            return AccountRow(
                profileName = label,
                status = "orphan",
                statusLabel = GlyphRenderer.orphanLabel(),
                sparse = 0,
                cloudSize = "0 B",
                hydratedSize = "0 B",
                pendingSize = "0 B",
                lastSync = "never",
            )
        }
        return try {
            // One aggregate query, not every row as an object.
            val db = StateDatabase(stateDbPath, readOnly = true)
            val (aggregates, lastSyncRaw) =
                try {
                    db.initialize()
                    db.statusAggregates() to CursorState(db).lastFullScan
                } finally {
                    db.close()
                }
            val sparseCount = aggregates.sparseFiles
            val totalRemoteSize = aggregates.remoteBytes
            val buckets = LocalSizeBuckets(aggregates.hydratedBytes, aggregates.pendingBytes)
            AccountRow(
                profileName = label,
                status = "orphan",
                statusLabel = GlyphRenderer.orphanLabel(),
                sparse = sparseCount,
                cloudSize = CliProgressReporter.formatSize(totalRemoteSize),
                hydratedSize = CliProgressReporter.formatSize(buckets.hydratedBytes),
                pendingSize = CliProgressReporter.formatSize(buckets.pendingBytes),
                lastSync = formatLastSync(lastSyncRaw),
            )
        } catch (_: Exception) {
            AccountRow(
                profileName = label,
                status = "orphan",
                statusLabel = GlyphRenderer.orphanLabel(),
                sparse = 0,
                cloudSize = "0 B",
                hydratedSize = "0 B",
                pendingSize = "0 B",
                lastSync = "unknown",
            )
        }
    }

    /**
     * Row for a tracking-set profile: figures always from `tracking.db`; STATUS is `[TS]`, or the auth problem when
     * [health] is not Ok.
     */
    private fun buildTrackingSetAccountRow(
        label: String,
        counts: TrackingDbCounts,
        health: CredentialHealth,
    ): AccountRow {
        val (status, statusLabel) = trackingSetRowStatus(health)
        return AccountRow(
            profileName = label,
            status = status,
            statusLabel = statusLabel,
            sparse = 0,
            cloudSize = CliProgressReporter.formatSize(counts.cloudBytes),
            hydratedSize = CliProgressReporter.formatSize(counts.localBytes),
            pendingSize = if (counts.pending > 0) counts.pending.toString() else "0 B",
            lastSync = "ts:${counts.synced}/${counts.total}",
        )
    }

    private fun renderTable(
        groups: List<ProviderGroup>,
        ansi: Boolean,
    ) {
        // Column widths.
        val wName = 38
        val wStatus = 11
        val wSparse = 10
        val wCloud = 10
        val wHydrated = 10
        val wPending = 10
        val wSync = 14

        // Box-drawing helpers (ASCII-safe via GlyphRenderer for non-UTF-8 stdout)
        val h = GlyphRenderer.boxHorizontal()
        val v = GlyphRenderer.boxVertical()
        val tl = GlyphRenderer.boxTopLeft()
        val tr = GlyphRenderer.boxTopRight()
        val bl = GlyphRenderer.boxBottomLeft()
        val br = GlyphRenderer.boxBottomRight()
        val td = GlyphRenderer.boxTeeDown()
        val tu = GlyphRenderer.boxTeeUp()
        val teeR = GlyphRenderer.boxTeeRight()
        val teeL = GlyphRenderer.boxTeeLeft()
        val x = GlyphRenderer.boxCross()

        fun hLine(w: Int) = h.repeat(w)
        val topBorder = "$tl${hLine(
            wName,
        )}$td${hLine(
            wStatus,
        )}$td${hLine(wSparse)}$td${hLine(wCloud)}$td${hLine(wHydrated)}$td${hLine(wPending)}$td${hLine(wSync)}$tr"
        val midBorder = "$teeR${hLine(
            wName,
        )}$x${hLine(
            wStatus,
        )}$x${hLine(wSparse)}$x${hLine(wCloud)}$x${hLine(wHydrated)}$x${hLine(wPending)}$x${hLine(wSync)}$teeL"
        val botBorder = "$bl${hLine(
            wName,
        )}$tu${hLine(
            wStatus,
        )}$tu${hLine(wSparse)}$tu${hLine(wCloud)}$tu${hLine(wHydrated)}$tu${hLine(wPending)}$tu${hLine(wSync)}$br"

        fun cell(
            text: String,
            width: Int,
            rightAlign: Boolean = false,
        ): String {
            val inner = width - 2
            val truncated = truncateToCells(text, inner)
            val pad = " ".repeat((inner - cellWidth(truncated)).coerceAtLeast(0))
            return if (rightAlign) " $pad$truncated " else " $truncated$pad "
        }

        fun row(
            name: String,
            status: String,
            sparse: String,
            cloud: String,
            hydrated: String,
            pending: String,
            sync: String,
        ): String =
            "$v${cell(
                name,
                wName,
            )}$v${cell(
                status,
                wStatus,
            )}$v${cell(
                sparse,
                wSparse,
                true,
            )}$v${cell(cloud, wCloud, true)}$v${cell(hydrated, wHydrated, true)}$v${cell(pending, wPending, true)}$v${cell(sync, wSync)}$v"

        fun colorize(
            line: String,
            color: String,
        ): String =
            when {
                !ansi -> line
                color == "green" -> AnsiHelper.green(line)
                color == "yellow" -> AnsiHelper.yellow(line)
                color == "dim" -> AnsiHelper.dim(line)
                else -> line
            }

        println(topBorder)
        println(row("STORAGE PROVIDER / ACCOUNT", "STATUS", "SPARSE", "CLOUD", "HYDRATED", "PENDING", "LAST SYNC"))
        println(midBorder)

        for ((gi, group) in groups.withIndex()) {
            // "ts" counts as healthy.
            val anyOk = group.accounts.any { it.status == "ok" || it.status == "ts" }
            val icon = if (anyOk) GlyphRenderer.cloud() else GlyphRenderer.warn()
            val allError = group.accounts.all { it.status != "ok" && it.status != "ts" }

            // Single-account provider with error: inline status on provider row
            if (group.accounts.size == 1 && allError) {
                val acct = group.accounts[0]
                val headerColor = if (acct.status == "dim") "dim" else "yellow"
                val provLine =
                    row(
                        "$icon ${group.displayName}",
                        acct.statusLabel,
                        "%,d".format(acct.sparse),
                        acct.cloudSize,
                        acct.hydratedSize,
                        acct.pendingSize,
                        acct.lastSync,
                    )
                println(colorize(provLine, headerColor))
            } else {
                // Provider header (empty data cells)
                val headerIcon = if (anyOk) GlyphRenderer.cloud() else GlyphRenderer.warn()
                val provHeader = row("$headerIcon ${group.displayName}", "", "", "", "", "", "")
                val headerColor = if (anyOk) "" else "yellow"
                println(colorize(provHeader, headerColor))

                for ((ai, acct) in group.accounts.withIndex()) {
                    val isLast = ai == group.accounts.size - 1
                    val connector = if (isLast) " ${GlyphRenderer.treeLast()} " else " ${GlyphRenderer.treeBranch()} "
                    val acctColor =
                        when (acct.status) {
                            "ok", "ts" -> "green"
                            "dim" -> "dim"
                            else -> "yellow"
                        }
                    val acctLine =
                        row(
                            "$connector${acct.profileName}",
                            acct.statusLabel,
                            "%,d".format(acct.sparse),
                            acct.cloudSize,
                            acct.hydratedSize,
                            acct.pendingSize,
                            acct.lastSync,
                        )
                    println(colorize(acctLine, acctColor))
                }
            }

            // Mid border between groups, bottom border after the last
            if (gi < groups.size - 1) println(midBorder)
        }

        println(botBorder)
    }

    /** The profiles of --all mode; see [discoverProfilesFromRaw]. */
    private fun discoverProfiles(baseDir: Path): List<ProfileInfo> {
        val configFile = baseDir.resolve("config.toml")
        val raw =
            if (Files.exists(configFile)) {
                SyncConfig.parseRaw(Files.readString(configFile), configFile.toString())
            } else {
                SyncConfig.parseRaw("[general]\n")
            }
        return discoverProfilesFromRaw(raw, baseDir)
    }

    private fun providerDisplayName(type: String): String {
        val meta = ProviderRegistry.getMetadata(type)
        if (meta != null) return meta.displayName
        return type.replaceFirstChar { it.uppercase() }
    }

    private fun profileDisplayLabel(profile: ProfileInfo): String {
        val base = providerDisplayName(profile.type)
        return if (profile.name != profile.type) "$base (${profile.name})" else base
    }

    companion object {
        private val SYNC_TIME_FORMAT = DateTimeFormatter.ofPattern("d MMM HH:mm")

        fun formatLastSync(raw: String?): String {
            if (raw == null) return "never"
            return try {
                val instant = Instant.parse(raw)
                SYNC_TIME_FORMAT.format(instant.atZone(ZoneId.systemDefault()))
            } catch (_: Exception) {
                raw
            }
        }
    }
}

/**
 * status is read-only: only [CredentialHealth.Ok] licenses a network round trip. [CredentialHealth.ExpiresIn]
 * does not; it renders as `[⚠ STALE]`.
 */
internal fun shouldProbeRemoteForStatus(health: CredentialHealth): Boolean = health is CredentialHealth.Ok

/** The notice instead of an implicit profile: no `-p`, no default_profile, more than one configured. */
internal fun noDefaultProfileNotice(
    explicitProvider: String?,
    raw: RawSyncConfig,
): String? =
    when {
        explicitProvider != null -> null
        !raw.general.default_profile.isNullOrBlank() -> null
        raw.providers.size <= 1 -> null
        else -> SyncConfig.noDefaultProfileMessage(raw) + " Or use -a to show all profiles."
    }

/** A token merely close to expiry ([CredentialHealth.ExpiresIn] with hours left) still works. */
internal fun credentialNeedsReauth(health: CredentialHealth): Boolean =
    when (health) {
        is CredentialHealth.Ok -> false
        is CredentialHealth.ExpiresIn -> health.hours <= 0
        is CredentialHealth.Warning, is CredentialHealth.Missing -> true
    }

/** Names the profile, not the provider type. */
internal fun reauthHint(profileName: String): String = "run 'unidrive -p $profileName auth'"

/** (status code, label) of a tracking-set row; only the STATUS column depends on [health]. */
internal fun trackingSetRowStatus(health: CredentialHealth): Pair<String, String> =
    when {
        health is CredentialHealth.Ok -> "ts" to GlyphRenderer.trackingSetLabel()
        health is CredentialHealth.ExpiresIn -> "warn" to GlyphRenderer.warnLabel("STALE")
        else -> "auth" to GlyphRenderer.authFailLabel()
    }

// Floor of the grace within which a recent last_full_scan shows a live daemon; a dead one's ages out to STALE.
internal val STALE_GRACE: Duration = Duration.ofMinutes(15)

// Two poll intervals, floored at STALE_GRACE, so a healthy slow-polling daemon is not labelled STALE.
internal fun effectiveStaleGrace(maxPollIntervalSeconds: Int): Duration =
    maxOf(STALE_GRACE, Duration.ofSeconds(maxPollIntervalSeconds.toLong()).multipliedBy(2))

/** From the config's `max_poll_interval`; 300 s when it cannot be read. */
internal fun staleGraceFor(baseDir: Path): Duration {
    val maxPoll =
        runCatching {
            val cfg = baseDir.resolve("config.toml")
            val raw =
                if (Files.exists(cfg)) SyncConfig.parseRaw(Files.readString(cfg), cfg.toString()) else SyncConfig.parseRaw("[general]\n")
            raw.general.max_poll_interval ?: 300
        }.getOrDefault(300)
    return effectiveStaleGrace(maxPoll)
}

/** Absent, blank or unparseable [lastSyncRaw] is not recent. */
internal fun lastScanIsRecent(
    lastSyncRaw: String?,
    now: Instant,
    grace: Duration = STALE_GRACE,
): Boolean {
    if (lastSyncRaw.isNullOrBlank()) return false
    val ts = runCatching { Instant.parse(lastSyncRaw) }.getOrNull() ?: return false
    return Duration.between(ts, now) < grace
}

/** As [trackingSetRowStatus] for state.db rows: an expiring token with a recent scan renders OK. */
internal fun legacyRowStatus(
    isExpiring: Boolean,
    lastSyncRaw: String?,
    now: Instant,
    grace: Duration = STALE_GRACE,
): Pair<String, String> {
    val showStale = isExpiring && !lastScanIsRecent(lastSyncRaw, now, grace)
    return if (showStale) "warn" to GlyphRenderer.warnLabel("STALE") else "ok" to GlyphRenderer.okLabel()
}

/**
 * Profiles of `status --all`, apart from [StatusCommand] so tests can synthesise the config. Order:
 *   1. `[providers.*]` sections in file order (ktoml gives a LinkedHashMap). One whose type is not on the
 *      classpath is skipped but stays in `seen`, so step 3 does not list it.
 *   2. Directories with a `state.db` and a config section that step 1 missed, sorted.
 *   3. Orphan directories (no config section), sorted, `isOrphan = true`.
 *
 * Empty when nothing is configured and no profile dir exists; registered provider types are not accounts.
 */
internal fun discoverProfilesFromRaw(
    raw: RawSyncConfig,
    baseDir: Path,
): List<ProfileInfo> {
    val seen = mutableSetOf<String>()
    val profiles = mutableListOf<ProfileInfo>()

    // 1. Configured profiles.
    for ((name, _) in raw.providers) {
        try {
            profiles.add(SyncConfig.resolveProfile(name, raw))
            seen.add(name)
        } catch (_: IllegalArgumentException) {
            // Provider type not on classpath: skip
            seen.add(name)
        }
    }

    // 2. Legacy dirs with state.db not in config but with a config section
    if (Files.isDirectory(baseDir)) {
        Files.list(baseDir).use { stream ->
            stream
                .filter { Files.isDirectory(it) && Files.exists(it.resolve("state.db")) }
                .map { it.fileName.toString() }
                .filter { it !in seen && it in raw.providers }
                .sorted()
                .forEach { dirName ->
                    try {
                        val profile = SyncConfig.resolveProfile(dirName, raw)
                        profiles.add(profile)
                        seen.add(dirName)
                    } catch (_: IllegalArgumentException) {
                        // Config section exists but invalid, skip
                    }
                }
        }
    }

    // 3. Orphan dirs.
    if (Files.isDirectory(baseDir)) {
        Files.list(baseDir).use { stream ->
            stream
                .filter { Files.isDirectory(it) }
                .map { it.fileName.toString() }
                .filter { it !in seen && it !in raw.providers }
                .sorted()
                .forEach { dirName ->
                    // Skip hidden dirs
                    if (!dirName.startsWith(".")) {
                        profiles.add(
                            ProfileInfo(
                                name = dirName,
                                type = dirName,
                                syncRoot = SyncConfig.defaultSyncRoot(dirName),
                                rawProvider = null,
                                isOrphan = true,
                            ),
                        )
                        seen.add(dirName)
                    }
                }
        }
    }

    return profiles
}

/** The dirname serves as name and type; no provider operation is performed on it. */
internal fun buildOrphanProfile(dirName: String): ProfileInfo =
    ProfileInfo(
        name = dirName,
        type = dirName,
        syncRoot = SyncConfig.defaultSyncRoot(dirName),
        rawProvider = null,
        isOrphan = true,
    )

/**
 * true when [requestedName] is a section key, a known provider type, or the type of exactly one profile; only
 * otherwise may an orphan directory of that name answer.
 */
internal fun resolvesSingleProfileViaConfig(
    requestedName: String,
    raw: org.krost.unidrive.sync.RawSyncConfig,
): Boolean {
    if (requestedName in raw.providers) return true
    // A known provider type resolves to a synthetic profile even without a section.
    if (requestedName in SyncConfig.KNOWN_TYPES) return true
    // "-p Internxt" with one internxt profile, as tryResolveByType in Main.resolveCurrentProfile.
    if (tryResolveByType(requestedName, raw) != null) return true
    return false
}

// The effective_scope history; empty without a state.db.
internal fun persistedScope(configDir: Path): List<String> {
    val stateDbPath = configDir.resolve("state.db")
    if (!Files.exists(stateDbPath)) return emptyList()
    val db = StateDatabase(stateDbPath, readOnly = true)
    return try {
        db.initialize()
        ScopeState(db).effectiveScope.orEmpty().split("\t").filter { it.isNotEmpty() }
    } finally {
        db.close()
    }
}

// Silent for whole-drive profiles and orphans.
internal fun scopeLinesForProfiles(
    profiles: List<ProfileInfo>,
    baseDir: Path,
): List<String> =
    profiles.filter { !it.isOrphan }.sortedBy { it.name }.mapNotNull { profile ->
        val configured =
            try {
                SyncScope.fromConfig(profile.rawProvider?.sync_path, profile.name)
            } catch (e: IllegalArgumentException) {
                return@mapNotNull "Sync scope (${profile.name}): invalid: ${e.message}"
            }
        val persisted = runCatching { persistedScope(baseDir.resolve(profile.name)) }.getOrDefault(emptyList())
        scopeStatusLine(configured, persisted, profile.name)
    }

internal fun outOfScopeLine(outside: List<String>): String? {
    if (outside.isEmpty()) return null
    val shown = outside.take(5).joinToString(", ")
    val more = if (outside.size > 5) ", and ${outside.size - 5} more" else ""
    return "Out of scope on disk (left untouched): $shown$more"
}

internal fun scopeStatusLine(
    configured: List<String>,
    persisted: List<String>,
    profileName: String? = null,
): String? {
    val label = if (profileName == null) "Sync scope" else "Sync scope ($profileName)"
    return when {
        configured.isNotEmpty() -> "$label: ${configured.joinToString(", ")}"
        persisted.isNotEmpty() ->
            "$label: whole drive, but this profile has scoped history (${persisted.joinToString(", ")}); " +
                "bare bidirectional sync is refused until 'unidrive scope clear' is run (or --full-tree is passed)."
        else -> null
    }
}
