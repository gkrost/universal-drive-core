package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.EntryStatus
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import picocli.CommandLine
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * UD-268: unit tests for DoctorCommand.
 *
 * These tests drive the pure check functions directly (DoctorCommand.runChecks)
 * against a seeded profile dir rather than invoking the full picocli pipeline.
 * The seeding pattern matches SweepCommandTest — temp dirs for sync root +
 * profile, plus an in-process StateDatabase. No network, no provider creation.
 */
class DoctorCommandTest {
    private lateinit var profileDir: Path
    private lateinit var syncRoot: Path
    private lateinit var dbPath: Path

    @BeforeTest
    fun setUp() {
        profileDir = TestScratch.directory("unidrive-doctor-profile")
        syncRoot = TestScratch.directory("unidrive-doctor-syncroot")
        dbPath = profileDir.resolve("state.db")
    }

    @AfterTest
    fun tearDown() {
        // best-effort cleanup; not load-bearing.
    }

    private fun seedDb(block: (StateDatabase) -> Unit) {
        val db = StateDatabase(dbPath)
        try {
            db.initialize()
            block(db)
        } finally {
            db.close()
        }
    }

    private fun runDoctor(
        full: Boolean = false,
        now: Instant = Instant.parse("2026-05-17T12:00:00Z"),
        excludePatterns: List<String> = emptyList(),
        mode: ProfileMode? = null,
    ): List<DoctorCommand.CheckResult> {
        val cmd = DoctorCommand()
        return cmd.runChecks(profileDir, syncRoot, full, nowOverride = now, excludePatterns = excludePatterns, mode = mode)
    }

    private fun result(
        checks: List<DoctorCommand.CheckResult>,
        name: String,
    ): DoctorCommand.CheckResult =
        checks.firstOrNull { it.check == name }
            ?: error("expected check '$name' in $checks")

    // ── Command registration ──────────────────────────────────────────────

    @Test
    fun `doctor command is registered`() {
        val cmd = CommandLine(Main())
        assertNotNull(cmd.subcommands["doctor"], "doctor subcommand should be registered")
    }

    @Test
    fun `doctor command exposes --json and --full flags`() {
        val cmd = CommandLine(Main())
        val doctorCmd = cmd.subcommands["doctor"]!!
        val options = doctorCmd.commandSpec.options().map { it.longestName() }
        assertTrue("--json" in options, "expected --json; got $options")
        assertTrue("--full" in options, "expected --full; got $options")
    }

    @Test
    fun `doctor_leaves_state_db_byte_identical`() {
        seedDb { db -> db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString()) }
        val before = Files.readAllBytes(dbPath)
        runDoctor()
        runDoctor(full = true)
        assertTrue(before.contentEquals(Files.readAllBytes(dbPath)), "doctor must not write to state.db")
    }

    @Test
    fun `doctor_reports_an_unreadable_state_db_as_an_error_instead_of_crashing`() {
        java.sql.DriverManager.getConnection("jdbc:sqlite:$dbPath").use {
            it.createStatement().use { st -> st.execute("CREATE TABLE unrelated(x)") }
        }
        val before = Files.readAllBytes(dbPath)
        val checks = runDoctor()
        assertEquals(DoctorCommand.Severity.ERR, result(checks, "state-db").severity)
        assertTrue(before.contentEquals(Files.readAllBytes(dbPath)), "a refused open must not rewrite the file")
    }

    @Test
    fun `doctor_reports_a_state_db_whose_read_schema_is_incomplete_as_an_error_instead_of_crashing`() {
        seedDb { db -> db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString()) }
        // Passes the read-only open's schema-version check, but a read path is missing: a read-only open
        // does not run the additive migrations createTables() applies on a normal open, so the checks
        // must report this instead of aborting doctor with a stack trace.
        java.sql.DriverManager.getConnection("jdbc:sqlite:$dbPath").use {
            it.createStatement().use { st -> st.execute("DROP VIEW alive_entries") }
        }
        val before = Files.readAllBytes(dbPath)
        val checks = runDoctor()
        assertEquals(DoctorCommand.Severity.ERR, result(checks, "state-db").severity)
        assertTrue(before.contentEquals(Files.readAllBytes(dbPath)), "a read-only run must not rewrite the file")
    }

    @Test
    fun `doctor_says_a_truncated_state_db_is_corrupt_and_names_the_recovery_not_the_upgrade`() {
        seedDb { db -> for (i in 0 until 300) db.setSyncState("key-$i", "v".repeat(200)) }
        Files.deleteIfExists(profileDir.resolve("state.db-wal"))
        Files.deleteIfExists(profileDir.resolve("state.db-shm"))
        Files.write(dbPath, Files.readAllBytes(dbPath).copyOf(5000))
        assertCorruptReported()
    }

    @Test
    fun `doctor_says_a_garbage_state_db_is_corrupt_and_names_the_recovery_not_the_upgrade`() {
        Files.write(dbPath, ByteArray(8192) { (it * 31 + 7).toByte() })
        assertCorruptReported()
    }

    private fun assertCorruptReported() {
        val before = Files.readAllBytes(dbPath)
        val check = result(runDoctor(), "state-db")
        assertEquals(DoctorCommand.Severity.ERR, check.severity)
        val msg = check.summary
        assertTrue("corrupt" in msg, msg)
        assertTrue("move" in msg && "aside" in msg && "cloud" in msg, "names the recovery: $msg")
        assertTrue("lost" in msg, "says what the recovery costs: $msg")
        assertFalse("unidrive sync" in msg || "older Universal Drive" in msg, "not the upgrade advice: $msg")
        assertTrue(before.contentEquals(Files.readAllBytes(dbPath)), "doctor must not write to state.db")
    }

    @Test
    fun `doctor_still_advises_the_upgrade_for_a_state_db_without_a_schema_version`() {
        java.sql.DriverManager.getConnection("jdbc:sqlite:$dbPath").use {
            it.createStatement().use { st -> st.execute("CREATE TABLE sync_state(key TEXT PRIMARY KEY, value TEXT)") }
        }
        val check = result(runDoctor(), "state-db")
        assertEquals(DoctorCommand.Severity.ERR, check.severity)
        assertTrue("older Universal Drive" in check.summary && "unidrive sync" in check.summary, check.summary)
        assertFalse("corrupt" in check.summary, check.summary)
    }

    // ── Clean profile → exit 0 ────────────────────────────────────────────

    @Test
    fun `a fresh state without any cached quota is ok, not a warning`() {
        // archive#532: the missing-quota branch used to return WARN — the single warning that
        // made `doctor` exit non-zero on a profile that had never run `quota`. Expected
        // state, not a finding.
        seedDb { }
        val checks = runDoctor()
        val quota = result(checks, "quota-freshness")
        assertEquals(DoctorCommand.Severity.OK, quota.severity, "fresh state: got ${quota.summary}")
    }

    @Test
    fun `clean profile reports no warnings or errors`() {
        seedDb { db ->
            // Recent cursors + fresh quota — nothing for any check to flag.
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }

        val checks = runDoctor()
        val warnings = checks.filter { it.severity == DoctorCommand.Severity.WARN }
        val errors = checks.filter { it.severity == DoctorCommand.Severity.ERR }
        assertTrue(
            warnings.isEmpty(),
            "expected no warnings on a clean profile; got ${warnings.map { it.summary }}",
        )
        assertTrue(
            errors.isEmpty(),
            "expected no errors on a clean profile; got ${errors.map { it.summary }}",
        )

        val worstRank = checks.maxOf { it.severity.rank }
        assertEquals(0, worstRank, "worst severity rank → exit 0")
    }

    // ── Stale cursor → WARN, exit 1 ───────────────────────────────────────

    @Test
    fun `stale last_full_scan triggers cursor-freshness WARN`() {
        seedDb { db ->
            // 30 days ago vs the pinned "now" — well past the 7-day threshold.
            db.setSyncState("last_full_scan", Instant.parse("2026-04-17T12:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }

        val checks = runDoctor()
        val cursor = result(checks, "cursor-freshness")
        assertEquals(DoctorCommand.Severity.WARN, cursor.severity)
        assertTrue(
            cursor.summary.contains("30 days old"),
            "expected '30 days old' in summary; got '${cursor.summary}'",
        )

        val worstRank = checks.maxOf { it.severity.rank }
        assertEquals(1, worstRank, "stale-cursor profile → exit 1")
    }

    @Test
    fun `pending_cursor_complete=false triggers cursor-freshness WARN even with fresh scan`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "false")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }
        val checks = runDoctor()
        val cursor = result(checks, "cursor-freshness")
        assertEquals(DoctorCommand.Severity.WARN, cursor.severity)
        assertTrue(
            cursor.summary.contains("pending_cursor_complete=false"),
            "expected pending-cursor-incomplete summary; got '${cursor.summary}'",
        )
    }

    @Test
    fun `pending_cursor_skipped_paths names the blocked folder in the cursor check`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "false")
            db.setSyncState("pending_cursor_skipped_paths", "E:\\\$RECYCLE.BIN\\S-1-5-21\nE:\\System Volume Information")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }
        val checks = runDoctor()
        val cursor = result(checks, "cursor-freshness")
        assertEquals(DoctorCommand.Severity.WARN, cursor.severity)
        assertTrue(
            cursor.summary.contains("E:\\\$RECYCLE.BIN\\S-1-5-21"),
            "the summary must name the folder the gather could not read; got '${cursor.summary}'",
        )
        assertTrue(
            cursor.detail.any { it.contains("System Volume Information") },
            "the detail must list the skipped paths; got ${cursor.detail}",
        )
    }

    // ── High-delete-day audit log → WARN, exit 1 ──────────────────────────

    @Test
    fun `100 deletes in today's audit log triggers recent-destructive WARN`() {
        // Seed an audit log with 100 Delete actions on today's UTC date.
        val now = Instant.parse("2026-05-17T12:00:00Z")
        val today = LocalDate.ofInstant(now, ZoneOffset.UTC)
        val auditFile = profileDir.resolve("audit-$today.jsonl")
        val lines = buildString {
            repeat(100) { i ->
                append(
                    """{"ts":"$now","action":"Delete","path":"/doomed/file-$i.bin","result":"success","profile":"test"}""",
                )
                append("\n")
            }
        }
        Files.writeString(auditFile, lines)

        // Seed a clean state.db so the other checks don't escalate.
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }

        val checks = runDoctor(now = now)
        val destructive = result(checks, "recent-destructive")
        assertEquals(DoctorCommand.Severity.WARN, destructive.severity)
        assertTrue(
            destructive.summary.contains("100"),
            "expected delete count 100 in summary; got '${destructive.summary}'",
        )
    }

    @Test
    fun `250 deletes escalates recent-destructive to ERR exit 2`() {
        val now = Instant.parse("2026-05-17T12:00:00Z")
        val today = LocalDate.ofInstant(now, ZoneOffset.UTC)
        val auditFile = profileDir.resolve("audit-$today.jsonl")
        val lines = buildString {
            repeat(250) { i ->
                append(
                    """{"ts":"$now","action":"Delete","path":"/d/file-$i.bin","result":"success","profile":"test"}""",
                )
                append("\n")
            }
        }
        Files.writeString(auditFile, lines)
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }

        val checks = runDoctor(now = now)
        val destructive = result(checks, "recent-destructive")
        assertEquals(DoctorCommand.Severity.ERR, destructive.severity)
        val worstRank = checks.maxOf { it.severity.rank }
        assertEquals(2, worstRank, "high-delete profile → exit 2")
    }

    @Test
    fun `the text report opens with the build line and the json carries the channel and the commit`() {
        val cmd = DoctorCommand()
        val text = cmd.renderText("work", emptyList(), false)
        assertTrue(text.lines().any { it == "build: ${BuildInfoReport.versionLine()}" }, "build line missing in: $text")
        val build = Json.parseToJsonElement(cmd.renderJson(emptyList())).jsonObject["build"]!!.jsonObject
        assertEquals(BuildInfo.CHANNEL, (build["channel"] as JsonPrimitive).content)
        assertEquals(BuildInfo.COMMIT, (build["commit"] as JsonPrimitive).content)
        assertEquals(BuildInfo.versionString(), (build["version"] as JsonPrimitive).content)
        assertEquals(DaemonRuntime.IPC_CONTRACT_LEVEL.toString(), (build["contract_level"] as JsonPrimitive).content)
    }

    // ── --json output is well-formed ──────────────────────────────────────

    @Test
    fun `--json output parses cleanly with kotlinx-serialization`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-04-01T12:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }
        val checks = runDoctor()
        val cmd = DoctorCommand()
        val jsonText = cmd.renderJson(checks)

        // Must parse without throwing.
        val parsed = Json.parseToJsonElement(jsonText)
        val obj = parsed as? JsonObject
            ?: error("expected JsonObject at root; got $parsed")
        assertNotNull(obj["version"])
        assertEquals(1, (obj["version"] as JsonPrimitive).content.toInt())
        assertNotNull(obj["checks"])
        val checkArray = obj["checks"]!!.jsonArray
        assertTrue(checkArray.size >= 4, "expected >= 4 checks in JSON; got ${checkArray.size}")

        // Every check object has the required keys.
        for (el in checkArray) {
            val co = el.jsonObject
            assertNotNull(co["check"], "missing 'check' key in $co")
            assertNotNull(co["severity"], "missing 'severity' key in $co")
            assertNotNull(co["summary"], "missing 'summary' key in $co")
            assertNotNull(co["detail"], "missing 'detail' key in $co")
            // Severity is one of the lowercase enum names.
            val sev = (co["severity"] as JsonPrimitive).content
            assertTrue(sev in setOf("ok", "warn", "err"), "unexpected severity '$sev'")
        }
    }

    // ── Effective scope check surfaces UD-256 state ───────────────────────

    @Test
    fun `effective-scope check reports the persisted scope when set`() {
        seedDb { db ->
            db.setSyncState("effective_scope", "/Documents/Projects")
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }
        val checks = runDoctor()
        val scope = result(checks, "effective-scope")
        assertEquals(DoctorCommand.Severity.OK, scope.severity, "scope info is always OK")
        assertTrue(
            scope.summary.contains("/Documents/Projects"),
            "expected scope path in summary; got '${scope.summary}'",
        )
    }

    // ── Lock liveness — stale PID ─────────────────────────────────────────

    @Test
    fun `stale lock pid triggers lock-liveness WARN`() {
        // PID 1 is unlikely to be a running JVM under our user on most hosts;
        // but to make this test deterministic across platforms we use a PID
        // that's astronomically unlikely to exist (max-uint32-ish).
        Files.writeString(profileDir.resolve(".lock.pid"), "4294967290")
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }
        val checks = runDoctor()
        val lock = result(checks, "lock-liveness")
        assertEquals(DoctorCommand.Severity.WARN, lock.severity)
        assertTrue(
            lock.summary.contains("stale"),
            "expected 'stale' in summary; got '${lock.summary}'",
        )
    }

    // ── Lock liveness — mode-mutex `<pid> <mode>` sidecar format ──────────
    // The `.lock.pid` sidecar now carries `<pid> <mode>` (e.g. `551057 daemon`)
    // per the mode-mutex wire format. Doctor must parse the first token as the
    // PID; the prior `pidStr.toLongOrNull()` on the whole string always tripped
    // the false "lock file contents not a PID" WARN.

    @Test
    fun `live pid with mode token reports lock-liveness OK`() {
        // The current JVM process is guaranteed alive — use its PID with a
        // trailing mode token, exactly the sidecar a running daemon writes.
        val livePid = ProcessHandle.current().pid()
        Files.writeString(profileDir.resolve(".lock.pid"), "$livePid daemon")
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }
        val lock = result(runDoctor(), "lock-liveness")
        assertEquals(
            DoctorCommand.Severity.OK,
            lock.severity,
            "live `<pid> daemon` sidecar must report OK, not the false 'not a PID' WARN; got '${lock.summary}'",
        )
        assertTrue(
            lock.summary.contains("alive"),
            "expected 'alive' in summary; got '${lock.summary}'",
        )
    }

    @Test
    fun `stale pid with mode token reports lock-liveness WARN not malformed`() {
        // A dead PID carrying the mode token must surface the stale-lock WARN,
        // NOT the "contents not a PID" parse-failure WARN — the bug this fixes.
        Files.writeString(profileDir.resolve(".lock.pid"), "4294967290 daemon")
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }
        val lock = result(runDoctor(), "lock-liveness")
        assertEquals(DoctorCommand.Severity.WARN, lock.severity)
        assertTrue(
            lock.summary.contains("stale"),
            "expected the stale-lock WARN (not the parse-failure WARN); got '${lock.summary}'",
        )
        assertFalse(
            lock.summary.contains("not a PID"),
            "mode token must not trip the 'not a PID' branch; got '${lock.summary}'",
        )
    }

    // ── Write-upload durability — unsynced local writes trip WARN ─────────
    // A file created through the mount (remoteId = null) whose write-back
    // upload failed (last_error_at stamped) sits only on disk. The user's
    // close() already returned 0, so doctor is the operator's only signal.

    @Test
    fun `write-upload-failures check WARNs when an unsynced local write exists`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
            // never-uploaded row (remoteId = null) ...
            db.upsertEntry(
                SyncEntry(
                    path = "/draft.txt",
                    remoteId = null,
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = null,
                    localMtime = Instant.parse("2026-05-17T08:00:00Z").toEpochMilli(),
                    localSize = 0L,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = Instant.parse("2026-05-17T08:00:00Z"),
                ),
            )
            // ... whose upload was attempted and failed.
            db.markUploadFailed("/draft.txt", Instant.parse("2026-05-17T08:30:00Z"))
        }
        val check = result(runDoctor(), "write-upload-failures")
        assertEquals(DoctorCommand.Severity.WARN, check.severity)
        assertTrue(
            check.summary.contains("1 file(s)") && check.summary.contains("not uploaded"),
            "summary must name the unsynced count; got '${check.summary}'",
        )
    }

    @Test
    fun `write-upload-failures check is OK when no unsynced writes exist`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
            // A normally-synced row (real remoteId, no error) must NOT trip it.
            db.upsertEntry(
                SyncEntry(
                    path = "/synced.txt",
                    remoteId = "rid-synced",
                    remoteHash = "h",
                    remoteSize = 3L,
                    remoteModified = Instant.parse("2026-05-17T08:00:00Z"),
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = false,
                    lastSynced = Instant.parse("2026-05-17T08:00:00Z"),
                ),
            )
        }
        val check = result(runDoctor(), "write-upload-failures")
        assertEquals(DoctorCommand.Severity.OK, check.severity)
    }

    // gkrost/unidrive-cli#852: the WARN must say WHY each unsynced file did not
    // upload, and must not tell a mount profile to re-run sync.

    /** A row the mount holds but the cloud has never seen: the `local:` synthetic, hydrated. */
    private fun neverUploaded(
        db: StateDatabase,
        path: String,
    ) {
        db.upsertEntry(
            SyncEntry(
                path = path,
                remoteId = null,
                remoteHash = null,
                remoteSize = 0L,
                remoteModified = null,
                localMtime = Instant.parse("2026-05-17T08:00:00Z").toEpochMilli(),
                localSize = 0L,
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.parse("2026-05-17T08:00:00Z"),
            ),
        )
    }

    @Test
    fun `write-upload-failures check names a reason per sampled path for each cause`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
            neverUploaded(db, "/failed.txt")
            db.markUploadFailed("/failed.txt", Instant.parse("2026-05-17T08:30:00Z"))
            neverUploaded(db, "/refused.txt")
            // What the refusal path does (HydrationImpl.completeRefused): the failed
            // attempt stamp AND the refusal, or the row would not match the predicate.
            // A refusal that is not the plan's (it carries a deadline like every mount
            // refusal, but a reason other than plan_limit) stays a warning.
            db.markUploadFailed("/refused.txt", Instant.parse("2026-05-17T08:30:00Z"))
            db.markUploadRefused(
                "/refused.txt",
                "1747459200000|9|1747459800000|blocked by the parent folder's name",
                keepCloudBaseline = true,
            )
            neverUploaded(db, "/blocked.txt")
            db.markNameBlocked("/blocked.txt", "name_incompatible", "Blocked.TXT")
        }
        val check = result(runDoctor(), "write-upload-failures")
        assertEquals(DoctorCommand.Severity.WARN, check.severity)
        val blockedLine = check.detail.first { it.contains("/blocked.txt") }
        assertTrue("blocked by name: name_incompatible" in blockedLine, blockedLine)
        val refusedLine = check.detail.first { it.contains("/refused.txt") }
        assertTrue("refused by the provider" in refusedLine, refusedLine)
        assertTrue("blocked by the parent folder's name" in refusedLine, refusedLine)
        // The refusal's deadline is stored in the row, but the display text must not carry it (gkrost/unidrive-cli#852 review).
        assertFalse("|" in refusedLine, refusedLine)
        val failedLine = check.detail.first { it.contains("/failed.txt") }
        assertTrue("upload attempt failed" in failedLine, failedLine)
        // The sample is grouped by cause: name-blocked, then refused, then failed.
        assertTrue(
            check.detail.indexOfFirst { it.contains("/blocked.txt") } <
                check.detail.indexOfFirst { it.contains("/refused.txt") } &&
                check.detail.indexOfFirst { it.contains("/refused.txt") } <
                check.detail.indexOfFirst { it.contains("/failed.txt") },
            check.detail.toString(),
        )
    }

    @Test
    fun `write-upload-failures check does not advise re-running sync on a mount profile`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
            neverUploaded(db, "/draft.txt")
            db.markUploadFailed("/draft.txt", Instant.parse("2026-05-17T08:30:00Z"))
        }
        val mount = result(runDoctor(mode = ProfileMode.MOUNT), "write-upload-failures")
        assertEquals(DoctorCommand.Severity.WARN, mount.severity)
        assertFalse("re-run sync" in mount.summary, mount.summary)
        assertTrue("daemon" in mount.summary, mount.summary)
        // The sync advice is deliberately kept for the modes that have a sync.
        val mirror = result(runDoctor(mode = ProfileMode.MIRROR), "write-upload-failures")
        assertTrue("re-run sync" in mirror.summary, mirror.summary)
    }

    @Test
    fun `write-upload-failures check demotes the plan-refused rows to an informational check`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
            neverUploaded(db, "/failed.txt")
            db.markUploadFailed("/failed.txt", Instant.parse("2026-05-17T08:30:00Z"))
            neverUploaded(db, "/empty.txt")
            // The free plan's empty-file refusal (gkrost/unidrive-cli#852): the provider
            // declines these bytes as such; only a changed plan or content uploads them.
            db.markUploadFailed("/empty.txt", Instant.parse("2026-05-17T08:30:00Z"))
            db.markUploadRefused(
                "/empty.txt",
                "1747459200000|9|1747459800000|plan_limit: upgrade your plan",
                keepCloudBaseline = true,
            )
        }
        val checks = runDoctor()
        // The warning counts only the rows the operator can still recover: the failed attempt.
        val warn = result(checks, "write-upload-failures")
        assertEquals(DoctorCommand.Severity.WARN, warn.severity)
        assertTrue("1 file(s)" in warn.summary, warn.summary)
        assertFalse("/empty.txt" in warn.detail.joinToString(), warn.detail.joinToString())
        // The plan refusal informs with its reason instead of warning.
        val info = result(checks, "write-upload-plan-refusals")
        assertEquals(DoctorCommand.Severity.OK, info.severity)
        assertTrue("1 file(s) the provider refuses for now" in info.summary, info.summary)
        val refusedLine = info.detail.first { it.contains("/empty.txt") }
        assertTrue("refused until its deadline: plan_limit: upgrade your plan" in refusedLine, refusedLine)
    }

    @Test
    fun `write-upload-failures check stays quiet when every unsynced row is refused by the plan`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
            neverUploaded(db, "/empty.txt")
            db.markUploadFailed("/empty.txt", Instant.parse("2026-05-17T08:30:00Z"))
            db.markUploadRefused(
                "/empty.txt",
                "1747459200000|9|1747459800000|plan_limit: upgrade your plan",
                keepCloudBaseline = true,
            )
        }
        val checks = runDoctor()
        // The check stays present (OK) so a consumer keyed on the name never reads "not run" for "nothing to warn about".
        val quiet = result(checks, "write-upload-failures")
        assertEquals(DoctorCommand.Severity.OK, quiet.severity)
        assertEquals("no recoverable files written locally but unsynced", quiet.summary)
        assertEquals(DoctorCommand.Severity.OK, result(checks, "write-upload-plan-refusals").severity)
    }

    @Test
    fun `write-upload-failures check lists every path under --full and points at it when sampled`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
            for (i in 1..7) {
                val path = "/unsynced-$i.txt"
                neverUploaded(db, path)
                db.markUploadFailed(path, Instant.parse("2026-05-17T08:30:00Z"))
            }
        }
        // The default samples SAMPLE_DETAIL paths and names the full list in the summary
        // (the detail block is only visible under -v, so the pointer must not live there).
        val sampled = result(runDoctor(), "write-upload-failures")
        assertEquals(DoctorCommand.SAMPLE_DETAIL, sampled.detail.filter { it.contains("/unsynced-") }.size, sampled.detail.toString())
        assertTrue("doctor --full" in sampled.summary, sampled.summary)
        // --full lists every path and drops the pointer.
        val all = result(runDoctor(full = true), "write-upload-failures")
        assertEquals(7, all.detail.filter { it.contains("/unsynced-") }.size, all.detail.toString())
        assertFalse("doctor --full" in all.summary, all.summary)
    }

    // ── Hydration cache size (archive#450) ───────────────────────────────────────

    // ── gkrost/unidrive-cli#40: rows listed but not resolvable ─────────────

    private fun cloudRow(
        db: StateDatabase,
        path: String,
        remoteId: String,
    ) = db.upsertEntry(
        SyncEntry(
            path = path,
            remoteId = remoteId,
            remoteHash = null,
            remoteSize = 5L,
            remoteModified = Instant.parse("2026-05-18T04:15:00Z"),
            localMtime = null,
            localSize = null,
            isFolder = false,
            isPinned = false,
            isHydrated = false,
            lastSynced = Instant.parse("2026-05-17T08:00:00Z"),
        ),
    )

    private fun freshCursors(db: StateDatabase) {
        db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
        db.setSyncState("pending_cursor_complete", "true")
        db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
    }

    @Test
    fun `unresolvable-rows check names a listed row whose download by id answered gone`() {
        seedDb { db ->
            freshCursors(db)
            cloudRow(db, "/ops/benchmark/run.py", "stale-uuid")
            cloudRow(db, "/ops/providers/notes.md", "fine-uuid")
            db.setDownloadQuarantine("stale-uuid", Instant.parse("2026-05-17T09:00:00Z"))
        }
        val check = result(runDoctor(full = true, mode = ProfileMode.MOUNT), "unresolvable-rows")
        assertEquals(DoctorCommand.Severity.WARN, check.severity)
        assertTrue(check.summary.startsWith("1 listed file(s)"), check.summary)
        assertTrue("unidrive refresh" in check.summary, check.summary)
        assertTrue(check.detail.any { "/ops/benchmark/run.py" in it }, "${check.detail}")
        assertFalse(check.detail.any { "notes.md" in it }, "a row that resolves is not named: ${check.detail}")
    }

    @Test
    fun `unresolvable-rows check is OK when every row resolved`() {
        seedDb { db ->
            freshCursors(db)
            cloudRow(db, "/a.txt", "a-uuid")
        }
        assertEquals(DoctorCommand.Severity.OK, result(runDoctor(), "unresolvable-rows").severity)
    }

    @Test
    fun `unresolvable-rows check samples the paths and points at --full`() {
        seedDb { db ->
            freshCursors(db)
            for (i in 1..(DoctorCommand.SAMPLE_DETAIL + 2)) {
                cloudRow(db, "/f$i.txt", "u$i")
                db.setDownloadQuarantine("u$i", Instant.parse("2026-05-17T09:00:00Z"))
            }
        }
        val sampled = result(runDoctor(), "unresolvable-rows")
        assertEquals(DoctorCommand.SAMPLE_DETAIL, sampled.detail.size - 1, "${sampled.detail}")
        assertTrue("--full" in sampled.summary, sampled.summary)
        val all = result(runDoctor(full = true), "unresolvable-rows")
        assertEquals(DoctorCommand.SAMPLE_DETAIL + 2, all.detail.size - 1)
    }

    @Test
    fun `blocked-rows-with-remote-id check WARNs on non-strict name_block with cloud remote_id and ignores local or strict rows`() {
        seedDb { db ->
            freshCursors(db)
            cloudRow(db, "/bad.txt", "cloud-bad")
            db.markNameBlocked("/bad.txt", "similar_name", "BAD.txt")

            cloudRow(db, "/strict.txt", "cloud-strict")
            db.markNameBlocked("/strict.txt", "name_incompatible: trailing_dot", null)

            db.upsertEntry(
                SyncEntry(
                    path = "/pending.txt",
                    remoteId = null,
                    remoteHash = null,
                    remoteSize = 10,
                    remoteModified = null,
                    localMtime = 1L,
                    localSize = 10,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = Instant.parse("2026-05-17T08:00:00Z"),
                ),
            )
            db.markNameBlocked("/pending.txt", "similar_name", "PENDING.txt")
        }
        val check = result(runDoctor(full = true, mode = ProfileMode.MOUNT), "blocked-rows-with-remote-id")
        assertEquals(DoctorCommand.Severity.WARN, check.severity)
        assertTrue(check.summary.startsWith("1 row(s)"), check.summary)
        assertTrue(check.detail.any { "/bad.txt" in it && "similar_name" in it }, "${check.detail}")
        assertFalse(check.detail.any { "/strict.txt" in it }, "strict-name row is excluded: ${check.detail}")
        assertFalse(check.detail.any { "/pending.txt" in it }, "local pending row is excluded: ${check.detail}")
    }

    @Test
    fun `blocked-rows-with-remote-id check is OK when none exist`() {
        seedDb { db ->
            freshCursors(db)
            cloudRow(db, "/ok.txt", "cloud-ok")
        }
        assertEquals(DoctorCommand.Severity.OK, result(runDoctor(), "blocked-rows-with-remote-id").severity)
    }

    @Test
    fun `hydration-cache check reports size against the budget and warns over it`() {
        val cacheDir = TestScratch.directory("unidrive-doctor-cache")
        Files.write(cacheDir.resolve("a.bin"), ByteArray(3000))
        Files.createDirectories(cacheDir.resolve("sub"))
        Files.write(cacheDir.resolve("sub/b.bin"), ByteArray(2000))
        val cmd = DoctorCommand()

        val under = cmd.checkHydrationCache(cacheDir, budgetBytes = 10_000)
        assertEquals(DoctorCommand.Severity.OK, under.severity)
        assertTrue("2 file(s)" in under.summary && "4.9 KiB" in under.summary && "9.8 KiB" in under.summary, under.summary)

        val over = cmd.checkHydrationCache(cacheDir, budgetBytes = 4_000)
        assertEquals(DoctorCommand.Severity.WARN, over.severity)
        assertTrue("over budget" in over.summary, over.summary)

        val unlimited = cmd.checkHydrationCache(cacheDir, budgetBytes = 0)
        assertEquals(DoctorCommand.Severity.OK, unlimited.severity)
        assertTrue("unlimited" in unlimited.summary, unlimited.summary)

        val missing = cmd.checkHydrationCache(cacheDir.resolve("nope"), budgetBytes = 10_000)
        assertEquals(DoctorCommand.Severity.OK, missing.severity)
        assertTrue("0 file(s)" in missing.summary, missing.summary)
    }

    @Test
    fun `runChecks includes the hydration-cache line only when given a cache directory`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
        }
        assertTrue(runDoctor().none { it.check == "hydration-cache" })
        val withCache = DoctorCommand().runChecks(
            profileDir,
            syncRoot,
            false,
            nowOverride = Instant.parse("2026-05-17T12:00:00Z"),
            cacheDir = TestScratch.directory("unidrive-doctor-cache2"),
            cacheBudgetBytes = 1000,
        )
        assertEquals(DoctorCommand.Severity.OK, result(withCache, "hydration-cache").severity)
    }

    // ── Hydration drift — 60 missing files trips WARN ─────────────────────

    @Test
    fun `60 missing hydrated files trips hydration-drift WARN`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
            // 60 hydrated rows with no matching file on disk → > 50 → WARN.
            repeat(60) { i ->
                db.upsertEntry(
                    SyncEntry(
                        path = "/missing-$i.bin",
                        remoteId = "r$i",
                        remoteHash = "h$i",
                        remoteSize = 100,
                        remoteModified = Instant.now(),
                        localMtime = 0L,
                        localSize = 100,
                        isFolder = false,
                        isPinned = false,
                        isHydrated = true,
                        lastSynced = Instant.now(),
                    ),
                )
            }
        }
        val checks = runDoctor()
        val drift = result(checks, "hydration-drift")
        assertEquals(DoctorCommand.Severity.WARN, drift.severity)
        assertTrue(
            drift.summary.contains("60 of 60"),
            "expected '60 of 60' in summary; got '${drift.summary}'",
        )
    }

    // archive#1083: a mount profile keeps the bytes of a hydrated row in its hydration cache; its sync root holds nothing.

    private fun seedHydratedRows(
        count: Int,
        cacheDir: Path?,
    ) {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
            repeat(count) { i ->
                if (cacheDir != null) Files.writeString(cacheDir.resolve("f-$i.bin"), "x")
                db.upsertEntry(
                    SyncEntry(
                        path = "/f-$i.bin",
                        remoteId = "r$i",
                        remoteHash = "h$i",
                        remoteSize = 1,
                        remoteModified = Instant.now(),
                        localMtime = 0L,
                        localSize = 1,
                        isFolder = false,
                        isPinned = false,
                        isHydrated = true,
                        lastSynced = Instant.now(),
                    ),
                )
            }
        }
    }

    @Test
    fun `a mount profile's hydrated rows are looked for in the hydration cache, not the sync root`() {
        val cacheDir = TestScratch.directory("unidrive-doctor-mountcache")
        seedHydratedRows(60, cacheDir)
        val now = Instant.parse("2026-05-17T12:00:00Z")

        val mount = DoctorCommand().runChecks(profileDir, syncRoot, false, nowOverride = now, cacheDir = cacheDir, mode = ProfileMode.MOUNT)
        assertEquals(DoctorCommand.Severity.OK, result(mount, "hydration-drift").severity, result(mount, "hydration-drift").summary)

        // The same rows under a mirror profile: the sync root is where the bytes belong, and it is empty.
        val mirror = DoctorCommand().runChecks(profileDir, syncRoot, false, nowOverride = now, cacheDir = cacheDir, mode = ProfileMode.MIRROR)
        assertEquals(DoctorCommand.Severity.WARN, result(mirror, "hydration-drift").severity)
    }

    // archive#1190: a mount profile has no sync root, so local-orphans must not warn about its absence.
    @Test
    fun `local-orphans is skipped on a mount profile and still warns on a mirror without a sync root`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }
        val absentRoot = profileDir.resolve("no-such-sync-root")

        val mount = DoctorCommand().runChecks(profileDir, absentRoot, false, mode = ProfileMode.MOUNT)
        val skipped = result(mount, "local-orphans")
        assertEquals(DoctorCommand.Severity.OK, skipped.severity, skipped.summary)
        assertTrue("no sync root" in skipped.summary, skipped.summary)

        val mirror = DoctorCommand().runChecks(profileDir, absentRoot, false, mode = ProfileMode.MIRROR)
        val warned = result(mirror, "local-orphans")
        assertEquals(DoctorCommand.Severity.WARN, warned.severity)
        assertTrue("sync root does not exist" in warned.summary, warned.summary)
    }

    @Test
    fun `a mount profile with hydrated rows missing from the cache still warns, naming the cache`() {
        val cacheDir = TestScratch.directory("unidrive-doctor-mountcache-empty")
        seedHydratedRows(60, null)

        val mount =
            DoctorCommand().runChecks(
                profileDir,
                syncRoot,
                false,
                nowOverride = Instant.parse("2026-05-17T12:00:00Z"),
                cacheDir = cacheDir,
                mode = ProfileMode.MOUNT,
            )
        val drift = result(mount, "hydration-drift")
        assertEquals(DoctorCommand.Severity.WARN, drift.severity)
        assertTrue("hydration cache" in drift.summary, drift.summary)
    }

    // PR archive#47 Codex P2 -- local-orphans must respect exclude_patterns

    @Test
    fun `PR47-Codex local-orphans skips files matching exclude_patterns`() {
        // A profile with /Videos/** excluded (mirrors the audit-of-record's
        // onedrive-test config). Put 150 files in /Videos on disk; do NOT
        // seed state.db rows for them. Without the fix, doctor counts 150
        // orphans and trips WARN (> 100). With the fix, all 150 are skipped
        // as excluded and the check reports OK.
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
        }
        Files.createDirectories(syncRoot.resolve("Videos"))
        repeat(150) { i -> Files.writeString(syncRoot.resolve("Videos").resolve("clip-$i.mp4"), "x") }

        // Without exclude pattern -> 150 orphans -> WARN.
        val withoutExclude = result(runDoctor(), "local-orphans")
        assertEquals(
            DoctorCommand.Severity.WARN,
            withoutExclude.severity,
            "expected WARN without excludes; got summary=${withoutExclude.summary}",
        )
        assertTrue(
            withoutExclude.summary.contains("150 orphans"),
            "expected 150 orphans without excludes; got '${withoutExclude.summary}'",
        )

        // With exclude pattern -> 0 orphans -> OK.
        val withExclude = result(runDoctor(excludePatterns = listOf("/Videos/**")), "local-orphans")
        assertEquals(
            DoctorCommand.Severity.OK,
            withExclude.severity,
            "expected OK with /Videos/** excluded; got summary=${withExclude.summary}",
        )
        assertTrue(
            withExclude.summary.contains("0 orphans"),
            "expected 0 orphans with /Videos/** excluded; got '${withExclude.summary}'",
        )
        assertTrue(
            withExclude.summary.contains("skipped 150 excluded files"),
            "expected excluded-count note in summary; got '${withExclude.summary}'",
        )
    }

    // Doctor is read-only -- sync_state must be untouched after a run

    @Test
    fun `doctor does not mutate sync_state`() {
        seedDb { db ->
            db.setSyncState("last_full_scan", Instant.parse("2026-04-01T12:00:00Z").toString())
            db.setSyncState("pending_cursor_complete", "true")
            db.setSyncState("quota_fetched_at", Instant.parse("2026-05-17T08:00:00Z").toString())
            db.setSyncState("test_canary", "before")
        }
        runDoctor()
        // Re-open and confirm canary is intact + no extra keys appeared.
        val db = StateDatabase(dbPath)
        try {
            db.initialize()
            assertEquals("before", db.getSyncState("test_canary"), "doctor must not touch sync_state")
            // Doctor must never write a new "doctor_*" or similar key.
            assertFalse(db.getSyncState("doctor_last_run") != null, "doctor must not write its own state")
        } finally {
            db.close()
        }
    }

    // cli#222 item 6: the cache-budget line keeps the one-decimal text it had, GiB as its largest unit.
    @Test
    fun `formatBytes keeps its one-decimal text, stops at GiB and prints a negative count as plain bytes`() {
        val cmd = DoctorCommand()
        val method = cmd.javaClass.getDeclaredMethod("formatBytes", Long::class.java)
        method.isAccessible = true
        assertEquals("512 B", method.invoke(cmd, 512L))
        assertEquals("1.5 KiB", method.invoke(cmd, 1536L))
        assertEquals("1.0 MiB", method.invoke(cmd, 1024L * 1024))
        assertEquals("1.0 GiB", method.invoke(cmd, 1024L * 1024 * 1024))
        assertEquals("1024.0 GiB", method.invoke(cmd, 1024L * 1024 * 1024 * 1024))
        assertEquals("-5000 B", method.invoke(cmd, -5000L))
    }

    @Test
    fun `state-rows line gives the live and dead counts of the profile without touching state_db`() {
        seedDb { db ->
            repeat(3) { cloudRow(db, "/live-$it", "l$it") }
            repeat(5) { cloudRow(db, "/dead-$it", "d$it") }
            db.recovery.allEntriesAnyStatus().filter { it.path.startsWith("/dead-") }.forEach { db.upsertEntry(it.copy(status = EntryStatus.DELETED)) }
        }
        val before = Files.readAllBytes(dbPath)

        val line = result(runDoctor(), "state-rows")

        assertEquals(DoctorCommand.Severity.OK, line.severity)
        assertTrue("3 live, 5 dead" in line.summary && "1.67 dead per live row" in line.summary, line.summary)
        assertTrue(before.contentEquals(Files.readAllBytes(dbPath)), "doctor opened state.db read-only")
    }

    @Test
    fun `state-rows line says why the dead rows are still there`() {
        seedDb { db ->
            cloudRow(db, "/live", "l")
            repeat(2) { cloudRow(db, "/dead-$it", "d$it") }
            db.recovery.allEntriesAnyStatus().filter { it.path.startsWith("/dead-") }.forEach { db.upsertEntry(it.copy(status = EntryStatus.DELETED)) }
        }

        val line = result(runDoctor(), "state-rows")

        assertEquals(DoctorCommand.Severity.OK, line.severity, "two dead rows are no pile-up")
        assertTrue("of the dead: 0 purgeable now, 2 younger than 30 days, 0 held by a pending operation" in line.summary, line.summary)
    }

    // ──── Check 8 — Bucket exposure (gkrost/unidrive-cli#1221, plan S9) ────

    @Test
    fun `an_anonymous_bucket_is_reported`() {
        val line = DoctorCommand().checkBucketExposure(DoctorCommand.BucketAnswer.Status(200), "bench")

        assertEquals(DoctorCommand.Severity.WARN, line.severity)
        assertTrue("bench" in line.summary && "no credentials" in line.summary, line.summary)
        assertTrue(line.detail.isNotEmpty(), "the finding names the remedy")
    }

    @Test
    fun `a_closed_bucket_is_clean`() {
        val line = DoctorCommand().checkBucketExposure(DoctorCommand.BucketAnswer.Status(403), "bench")

        assertEquals(DoctorCommand.Severity.OK, line.severity)
        assertTrue("403" in line.summary, line.summary)
        assertTrue(line.detail.isEmpty())
    }

    @Test
    fun `a_bucket_that_cannot_be_reached_says_not_checked`() {
        val unreachable = DoctorCommand().checkBucketExposure(DoctorCommand.BucketAnswer.Unreachable, "bench")
        assertEquals(DoctorCommand.Severity.OK, unreachable.severity)
        assertTrue("not checked" in unreachable.summary, unreachable.summary)

        val gone = DoctorCommand().checkBucketExposure(DoctorCommand.BucketAnswer.Status(404), "bench")
        assertEquals(DoctorCommand.Severity.OK, gone.severity)
        assertTrue("not checked" in gone.summary && "404" in gone.summary, gone.summary)
    }

    @Test
    fun `a_timed_out_probe_says_it_waited_and_gave_up`() {
        val line = DoctorCommand().checkBucketExposure(DoctorCommand.BucketAnswer.TimedOut, "bench")

        assertEquals(DoctorCommand.Severity.OK, line.severity)
        assertTrue("not checked" in line.summary && "10 s" in line.summary, line.summary)
    }

    @Test
    fun `a_redirect_names_the_region_the_profile_did_not_say`() {
        val line = DoctorCommand().checkBucketExposure(DoctorCommand.BucketAnswer.Status(301, "fr-par"), "bench")

        assertEquals(DoctorCommand.Severity.OK, line.severity)
        assertTrue("not checked" in line.summary && "fr-par" in line.summary, line.summary)
    }

    @Test
    fun `the_offline_switch_skips_the_network_check_without_probing`() {
        val cmd = DoctorCommand()
        cmd.offline = true
        val profile =
            org.krost.unidrive.sync.ProfileInfo(
                name = "bench",
                type = "s3",
                syncRoot = syncRoot,
                rawProvider = org.krost.unidrive.sync.RawProvider(type = "s3", bucket = "bench", endpoint = "http://localhost:9/"),
            )

        val line = cmd.bucketExposureCheck(profile)

        assertEquals(DoctorCommand.Severity.OK, line!!.severity)
        assertTrue("not checked: --offline" in line.summary, line.summary)
    }

    @Test
    fun `a_non_s3_profile_contributes_no_bucket_line`() {
        val profile =
            org.krost.unidrive.sync.ProfileInfo(
                name = "i",
                type = "internxt",
                syncRoot = syncRoot,
                rawProvider = null,
            )

        assertEquals(null, DoctorCommand().bucketExposureCheck(profile))
    }

    // ──── Check 9 — Object exposure (gkrost/unidrive-cli#1233): one credential-less HEAD of a key the state knows ────

    @Test
    fun `an_anonymous_readable_object_is_reported`() {
        val line = DoctorCommand().checkObjectExposure(DoctorCommand.BucketAnswer.Status(200), "bench", DoctorCommand.KnownObject.Key("docs/a.txt"))

        assertEquals("object-exposure", line.check)
        assertEquals(DoctorCommand.Severity.WARN, line.severity)
        assertTrue("bench" in line.summary && "objects" in line.summary && "no credentials" in line.summary, line.summary)
        assertTrue(line.detail.isNotEmpty(), "the finding names the remedy")
    }

    @Test
    fun `a_refusing_object_head_is_clean`() {
        val refused = DoctorCommand().checkObjectExposure(DoctorCommand.BucketAnswer.Status(403), "bench", DoctorCommand.KnownObject.Key("docs/a.txt"))
        assertEquals(DoctorCommand.Severity.OK, refused.severity)
        assertTrue("403" in refused.summary && "not checked" !in refused.summary, refused.summary)

        // A 404 for a key the state knows is clean too, but odd: the wording says the object may be gone.
        val missing = DoctorCommand().checkObjectExposure(DoctorCommand.BucketAnswer.Status(404), "bench", DoctorCommand.KnownObject.Key("docs/a.txt"))
        assertEquals(DoctorCommand.Severity.OK, missing.severity)
        assertTrue("404" in missing.summary && "gone" in missing.summary, missing.summary)
        assertTrue("bucket-exposure" in missing.summary, "a 404 also means the bucket may be listable: ${missing.summary}")
    }

    @Test
    fun `no_known_key_says_not_checked`() {
        val line = DoctorCommand().checkObjectExposure(null, "bench", DoctorCommand.KnownObject.None)

        assertEquals(DoctorCommand.Severity.OK, line.severity)
        assertTrue("not checked" in line.summary && "no known object" in line.summary, line.summary)
    }

    @Test
    fun `an_object_probe_that_got_no_answer_says_not_checked`() {
        listOf(DoctorCommand.BucketAnswer.Unreachable, DoctorCommand.BucketAnswer.TimedOut, DoctorCommand.BucketAnswer.Status(500), DoctorCommand.BucketAnswer.Status(301, "fr-par")).forEach {
            val line = DoctorCommand().checkObjectExposure(it, "bench", DoctorCommand.KnownObject.Key("docs/a.txt"))
            assertEquals(DoctorCommand.Severity.OK, line.severity, it.toString())
            assertTrue("not checked" in line.summary, line.summary)
        }
    }

    @Test
    fun `the_object_check_never_writes_and_skips_the_network_offline_and_without_a_key`() {
        val cmd = DoctorCommand()
        cmd.parent = Main()
        cmd.offline = true
        val profile =
            org.krost.unidrive.sync.ProfileInfo(
                name = "bench",
                type = "s3",
                syncRoot = syncRoot,
                rawProvider = org.krost.unidrive.sync.RawProvider(type = "s3", bucket = "bench", endpoint = "http://localhost:9/"),
            )
        val dbFile = profileDir.resolve("state.db")
        seedDb { cloudRow(it, "/docs/a.txt", "docs/a.txt") }
        val before = java.nio.file.Files.readAllBytes(dbFile)

        val offline = cmd.objectExposureCheck(profile, profileDir)
        assertTrue("not checked: --offline" in offline!!.summary, offline.summary)

        cmd.offline = false
        // No state.db row at all (a fresh folder): nothing to ask about, and no request is made.
        val fresh = java.nio.file.Files.createTempDirectory(profileDir.parent, "fresh")
        val none = cmd.objectExposureCheck(profile, fresh)
        assertTrue("no known object" in none!!.summary, none.summary)

        assertTrue(before.contentEquals(java.nio.file.Files.readAllBytes(dbFile)), "state.db is byte-identical")
    }

    @Test
    fun `the_object_check_picks_a_known_key_from_the_state`() {
        seedDb { cloudRow(it, "/docs/a.txt", "docs/a.txt") }

        assertEquals(DoctorCommand.KnownObject.Key("docs/a.txt"), knownObjectKey(profileDir))
        assertEquals(DoctorCommand.KnownObject.None, knownObjectKey(java.nio.file.Files.createTempDirectory(profileDir.parent, "empty")))
    }

    @Test
    fun `an_unreadable_state_is_not_reported_as_no_known_object`() {
        val line = DoctorCommand().checkObjectExposure(null, "bench", DoctorCommand.KnownObject.Unreadable)

        assertEquals(DoctorCommand.Severity.OK, line.severity)
        assertTrue("not checked" in line.summary && "could not be read" in line.summary, line.summary)
        assertTrue("no known object" !in line.summary, line.summary)
    }

    @Test
    fun `a_state_that_cannot_be_read_gives_the_unreadable_answer`() {
        java.nio.file.Files.write(profileDir.resolve("state.db"), ByteArray(64) { 0x41 })

        assertEquals(DoctorCommand.KnownObject.Unreadable, knownObjectKey(profileDir))
    }

    @Test
    fun `a_profile_without_a_bucket_is_not_checked_before_the_state_is_opened`() {
        val cmd = DoctorCommand()
        cmd.parent = Main()
        cmd.offline = false
        val profile = org.krost.unidrive.sync.ProfileInfo(name = "b", type = "s3", syncRoot = syncRoot, rawProvider = org.krost.unidrive.sync.RawProvider(type = "s3"))
        java.nio.file.Files.write(profileDir.resolve("state.db"), ByteArray(64) { 0x41 })

        val line = cmd.objectExposureCheck(profile, profileDir)

        assertTrue("names no bucket" in line!!.summary, line.summary)
    }

    @Test
    fun `a_region_the_endpoint_names_is_printed_only_when_it_looks_like_a_region`() {
        val clean = DoctorCommand().checkObjectExposure(DoctorCommand.BucketAnswer.Status(301, "fr-par"), "bench", DoctorCommand.KnownObject.Key("k"))
        val hostile = DoctorCommand().checkObjectExposure(DoctorCommand.BucketAnswer.Status(301, "x\u001b[31m evil"), "bench", DoctorCommand.KnownObject.Key("k"))
        val hostileBucket = DoctorCommand().checkBucketExposure(DoctorCommand.BucketAnswer.Status(301, "x\u001b[31m evil"), "bench")

        assertTrue("fr-par" in clean.summary, clean.summary)
        assertTrue("\u001b" !in hostile.summary && "evil" !in hostile.summary, hostile.summary)
        assertTrue("\u001b" !in hostileBucket.summary && "evil" !in hostileBucket.summary, hostileBucket.summary)
    }

    @Test
    fun `a_non_s3_profile_contributes_no_object_line`() {
        val profile = org.krost.unidrive.sync.ProfileInfo(name = "i", type = "internxt", syncRoot = syncRoot, rawProvider = null)

        assertEquals(null, DoctorCommand().objectExposureCheck(profile, profileDir))
    }
}
