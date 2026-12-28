package org.krost.unidrive.cli

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.sync.EnumerateResult
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.SyncEngine
import java.nio.file.Files
import java.nio.file.Path
import kotlin.coroutines.coroutineContext
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

class RefreshRoutingTest {
    private lateinit var db: StateDatabase
    private lateinit var server: IpcServer

    @BeforeTest
    fun setUp() {
        db = StateDatabase(TestScratch.directory("ud-route-db").resolve("state.db")).also { it.initialize() }
        server = IpcServer(TestScratch.directory("ud-route-sock").resolve("d.sock"))
    }

    @AfterTest
    fun tearDown() {
        db.close()
    }

    @Test
    fun refresh_routes_to_enumerate_when_a_mount_client_is_connected(): Unit = runBlocking {
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val emitted = mutableListOf<String>()
        val handler =
            RefreshRpcHandler(
                server,
                engine,
                db,
                scope,
                mountClientConnected = { true },
                emit = { emitted.add(it) },
            )

        handler.handle("conn-1", """{"verb":"refresh.run"}""")
        handler.awaitInFlight()

        assertTrue(engine.enumerateCalled, "mount client connected must route to enumerateRemoteIntoState")
        assertFalse(engine.syncOnceCalled, "legacy syncOnce must NOT run for a mounted profile")
    }

    // gkrost/unidrive-cli#863: a reset on a mounted profile leaves the alive rows (the mount's view) alone and drops the old
    // tombstones no pending operation names; a plain refresh drops none.
    @Test
    fun refresh_reset_on_a_mounted_profile_purges_old_tombstones_and_keeps_the_view(): Unit = runBlocking {
        val old = java.time.Instant.parse("2026-01-01T00:00:00Z")
        fun row(path: String, status: org.krost.unidrive.sync.model.EntryStatus, lastSynced: java.time.Instant) =
            org.krost.unidrive.sync.model.SyncEntry(
                path = path, remoteId = "id-$path", remoteHash = "h", remoteSize = 1, remoteModified = old, localMtime = 1, localSize = 1,
                isFolder = false, isPinned = false, isHydrated = false, lastSynced = lastSynced, status = status,
            )
        db.upsertEntry(row("/alive.txt", org.krost.unidrive.sync.model.EntryStatus.EXISTS, old))
        db.upsertEntry(row("/old-a.txt", org.krost.unidrive.sync.model.EntryStatus.DELETED, old))
        db.upsertEntry(row("/old-b.txt", org.krost.unidrive.sync.model.EntryStatus.DELETED, old))
        db.recordRenameIntent(org.krost.unidrive.sync.model.RenameIntent("/old-b.txt", "/moved.txt", null, ghost = true))
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val handler =
            RefreshRpcHandler(server, RecordingEngine(enumerateResult = EnumerateResult(ok = true)), db, scope, mountClientConnected = { true }, emit = {})

        handler.handle("conn-1", """{"verb":"refresh.run"}""")
        handler.awaitInFlight()
        assertEquals(listOf("/alive.txt", "/old-a.txt", "/old-b.txt"), db.recovery.allEntriesAnyStatus().map { it.path }.sorted(), "a plain refresh purges nothing")

        handler.handle("conn-1", """{"verb":"refresh.run","reset":true}""")
        handler.awaitInFlight()
        assertEquals(listOf("/alive.txt", "/old-b.txt"), db.recovery.allEntriesAnyStatus().map { it.path }.sorted(), "the named tombstone and the alive row stay")
    }

    // gkrost/unidrive-cli#863 (review of #869): a reset that did not run (another pass holds the single-flight flag, or the provider
    // failed) answers busy / provider_error, so it must not have dropped the tombstones the operator was told it left alone.
    @Test
    fun a_mounted_refresh_reset_that_did_not_run_purges_no_tombstone(): Unit = runBlocking {
        val old = java.time.Instant.parse("2026-01-01T00:00:00Z")
        for (result in listOf(EnumerateResult(ok = true, skipped = true), EnumerateResult(ok = false, error = "boom"))) {
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/old.txt", remoteId = "id-old", remoteHash = "h", remoteSize = 1, remoteModified = old, localMtime = 1, localSize = 1,
                    isFolder = false, isPinned = false, isHydrated = false, lastSynced = old, status = org.krost.unidrive.sync.model.EntryStatus.DELETED,
                ),
            )
            val scope = CoroutineScope(coroutineContext + SupervisorJob())
            val handler = RefreshRpcHandler(server, RecordingEngine(enumerateResult = result), db, scope, mountClientConnected = { true }, emit = {})

            handler.handle("conn-1", """{"verb":"refresh.run","reset":true}""")
            handler.awaitInFlight()

            assertEquals(listOf("/old.txt"), db.recovery.allEntriesAnyStatus().map { it.path }, "reset did not run ($result): the tombstone stays")
        }
    }

    // gkrost/unidrive-cli#863 (review of #869): the daemon serves while it resets. A VACUUM of state.db there holds the database's
    // monitor for the whole rewrite (#531), so the daemon's reset leaves the rewrite to the next start (the reset drops the
    // compacted_at record, so that start asks again).
    @Test
    fun refresh_reset_without_a_mount_client_does_not_rewrite_state_db_while_the_daemon_serves(): Unit = runBlocking {
        val old = java.time.Instant.parse("2026-01-01T00:00:00Z")
        db.batch {
            for (i in 0 until 6_000) {
                db.upsertEntry(
                    org.krost.unidrive.sync.model.SyncEntry(
                        path = "/emptied/account/folder/f$i.txt", remoteId = "id-$i", remoteHash = "h", remoteSize = 1, remoteModified = old,
                        localMtime = 1, localSize = 1, isFolder = false, isPinned = false, isHydrated = false, lastSynced = old,
                        status = org.krost.unidrive.sync.model.EntryStatus.DELETED,
                    ),
                )
            }
        }
        val logger = org.slf4j.LoggerFactory.getLogger(StateDatabase::class.java) as ch.qos.logback.classic.Logger
        val appender = ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>().apply { start() }
        logger.addAppender(appender)
        try {
            val scope = CoroutineScope(coroutineContext + SupervisorJob())
            val handler = RefreshRpcHandler(server, RecordingEngine(enumerateResult = EnumerateResult(ok = true)), db, scope, mountClientConnected = { false }, emit = {})

            handler.handle("conn-1", """{"verb":"refresh.run","reset":true}""")
            handler.awaitInFlight()

            assertEquals(emptyList(), db.recovery.allEntriesAnyStatus(), "the reset cleared the rows")
            assertTrue(appender.list.none { it.formattedMessage.startsWith("Rewrote") }, "no VACUUM under the live daemon: ${appender.list.map { it.formattedMessage }}")
            assertTrue(db.compactOnce(), "the next start's compaction still gives the pages back")
        } finally {
            logger.detachAppender(appender)
        }
    }

    // archive#778: refresh.run enumerates the cloud on either path, so a paused daemon refuses it.
    @Test
    fun refresh_is_refused_while_paused_on_both_paths(): Unit = runBlocking {
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        for (mounted in listOf(true, false)) {
            val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
            var paused = true
            val handler =
                RefreshRpcHandler(
                    server,
                    engine,
                    db,
                    scope,
                    mountClientConnected = { mounted },
                    paused = { paused },
                    emit = {},
                )

            assertEquals("""{"ok":false,"error":"paused"}""", handler.handle("conn-1", """{"verb":"refresh.run"}"""), "mounted=$mounted")
            assertFalse(handler.isInFlight(), "mounted=$mounted: a refusal reserves nothing")
            assertFalse(engine.enumerateCalled || engine.syncOnceCalled, "mounted=$mounted: nothing reached the cloud")

            paused = false
            assertTrue(handler.handle("conn-1", """{"verb":"refresh.run"}""").contains("\"ok\":true"), "mounted=$mounted: after resume")
            handler.awaitInFlight()
            assertTrue(engine.enumerateCalled || engine.syncOnceCalled, "mounted=$mounted: after resume it runs")
        }
    }

    @Test
    fun refresh_uses_legacy_reconcile_when_no_mount_client_is_connected(): Unit = runBlocking {
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val handler =
            RefreshRpcHandler(
                server,
                engine,
                db,
                scope,
                mountClientConnected = { false },
                emit = {},
            )

        handler.handle("conn-1", """{"verb":"refresh.run"}""")
        handler.awaitInFlight()

        assertTrue(engine.syncOnceCalled, "no mount client must use the legacy syncOnce path")
        assertFalse(engine.enumerateCalled, "enumerate must NOT run when no mount client is connected")
    }

    @Test
    fun refresh_surfaces_force_delete_ignored_on_the_enumerate_branch(): Unit = runBlocking {
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val emitted = mutableListOf<String>()
        val handler =
            RefreshRpcHandler(
                server,
                engine,
                db,
                scope,
                mountClientConnected = { true },
                emit = { emitted.add(it) },
            )

        handler.handle("conn-1", """{"verb":"refresh.run","force_delete":true}""")
        handler.awaitInFlight()

        val ev = emitted.single()
        assertTrue(ev.contains("\"event\":\"refresh.done\""), ev)
        assertTrue(ev.contains("\"ok\":true"), ev)
        assertTrue(
            ev.contains("\"force_delete_ignored\":true"),
            "force_delete on the enumerate branch must be surfaced, not silently dropped: $ev",
        )
    }

    @Test
    fun refresh_propagates_enumerate_failure_on_the_mount_branch(): Unit = runBlocking {
        // enumerateRemoteIntoState converts provider failures to EnumerateResult(ok=false) rather
        // than throwing; the handler must report that, not emit a false success to subscribers.
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = false, error = "delta 503"))
        val emitted = mutableListOf<String>()
        val handler =
            RefreshRpcHandler(
                server,
                engine,
                db,
                scope,
                mountClientConnected = { true },
                emit = { emitted.add(it) },
            )

        handler.handle("conn-1", """{"verb":"refresh.run"}""")
        handler.awaitInFlight()

        val ev = emitted.single()
        assertTrue(ev.contains("\"event\":\"refresh.done\""), ev)
        assertTrue(ev.contains("\"ok\":false"), "a failed enumerate must report ok:false, not success: $ev")
        assertTrue(ev.contains("\"error\":\"provider_error\""), ev)
        assertTrue(ev.contains("delta 503"), "the enumerate error message must propagate: $ev")
    }

    // archive#1060: the message of a provider failure can quote a pre-authenticated URL.
    @Test
    fun refresh_failure_messages_carry_no_url_query(): Unit = runBlocking {
        val text = "Request timeout has expired [url=https://x/y?tempauth=SECRET, request_timeout=600000 ms]"
        for (engine in listOf<SyncEngine>(RecordingEngine(enumerateResult = EnumerateResult(ok = false, error = text)), ThrowingEngine(java.io.IOException(text)))) {
            val scope = CoroutineScope(coroutineContext + SupervisorJob())
            val emitted = mutableListOf<String>()
            val handler = RefreshRpcHandler(server, engine, db, scope, mountClientConnected = { true }, emit = { emitted.add(it) })

            handler.handle("conn-1", """{"verb":"refresh.run"}""")
            handler.awaitInFlight()

            val ev = emitted.single()
            assertTrue("SECRET" !in ev, ev)
            assertTrue("[url=https://x/y?<redacted>, request_timeout=600000 ms]" in ev, ev)
        }
    }


    // archive#1037: the engine answers ok+skipped when another pass holds the single-flight flag, before it clears the delta
    // cursor of a reset. Told "ok" by `refresh --reset`, an operator recovering from a poisoned cursor keeps it.
    @Test
    fun refresh_reset_that_met_a_running_pass_is_not_reported_as_success(): Unit = runBlocking {
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true, skipped = true))
        val emitted = mutableListOf<String>()
        val handler =
            RefreshRpcHandler(
                server,
                engine,
                db,
                scope,
                mountClientConnected = { true },
                emit = { emitted.add(it) },
            )

        handler.handle("conn-1", """{"verb":"refresh.run","reset":true}""")
        handler.awaitInFlight()

        val ev = emitted.single()
        assertTrue(ev.contains("\"event\":\"refresh.done\""), ev)
        assertTrue(ev.contains("\"ok\":false"), "a reset that did not run must not be reported as done: $ev")
        assertTrue(ev.contains("\"error\":\"busy\""), ev)
    }

    @Test
    fun refresh_without_reset_that_met_a_running_pass_answers_when_that_pass_has_ended(): Unit = runBlocking {
        // gkrost/unidrive-cli#442: `done` at once would come before the running pass has written the view.
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true, skipped = true))
        val running = kotlinx.coroutines.CompletableDeferred<EnumerateResult>()
        engine.runningPass = running
        val emitted = java.util.concurrent.CopyOnWriteArrayList<String>()
        val handler =
            RefreshRpcHandler(
                server,
                engine,
                db,
                scope,
                mountClientConnected = { true },
                emit = { emitted.add(it) },
            )

        handler.handle("conn-1", """{"verb":"refresh.run"}""")
        kotlinx.coroutines.withTimeout(5_000) { while (!engine.enumerateCalled) kotlinx.coroutines.delay(10) }
        kotlinx.coroutines.delay(200)
        assertTrue(emitted.isEmpty(), "no done while the running pass runs: $emitted")

        running.complete(EnumerateResult(ok = true, upserted = 3))
        handler.awaitInFlight()

        assertTrue(emitted.single().contains("\"ok\":true"), emitted.single())
    }

    @Test
    fun refresh_without_reset_that_met_a_running_pass_reports_that_pass_failing(): Unit = runBlocking {
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true, skipped = true))
        engine.runningPass = kotlinx.coroutines.CompletableDeferred(EnumerateResult(ok = false, error = "listing failed"))
        val emitted = mutableListOf<String>()
        val handler =
            RefreshRpcHandler(server, engine, db, scope, mountClientConnected = { true }, emit = { emitted.add(it) })

        handler.handle("conn-1", """{"verb":"refresh.run"}""")
        handler.awaitInFlight()

        assertTrue(emitted.single().contains("\"ok\":false") && emitted.single().contains("provider_error"), emitted.single())
    }

    @Test
    fun refresh_without_reset_that_met_a_pass_already_ended_is_done(): Unit = runBlocking {
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true, skipped = true))
        val emitted = mutableListOf<String>()
        val handler =
            RefreshRpcHandler(server, engine, db, scope, mountClientConnected = { true }, emit = { emitted.add(it) })

        handler.handle("conn-1", """{"verb":"refresh.run"}""")
        handler.awaitInFlight()

        assertTrue(emitted.single().contains("\"ok\":true"), emitted.single())
    }

    @Test
    fun refresh_does_not_surface_force_delete_ignored_without_force_delete(): Unit = runBlocking {
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val emitted = mutableListOf<String>()
        val handler =
            RefreshRpcHandler(
                server,
                engine,
                db,
                scope,
                mountClientConnected = { true },
                emit = { emitted.add(it) },
            )

        handler.handle("conn-1", """{"verb":"refresh.run"}""")
        handler.awaitInFlight()

        val ev = emitted.single()
        assertFalse(ev.contains("force_delete_ignored"), "no force_delete in request → no force_delete_ignored: $ev")
    }

    @Test
    fun refresh_run_returns_busy_when_concurrent(): Unit = runBlocking {
        // Invariant I6: at most one refresh.run in flight per daemon. A second
        // request while the first is still running must be rejected with "busy",
        // not started concurrently. The gate holds the first refresh open across
        // the second handle() call.
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val gate = CompletableDeferred<Unit>()
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true), gate = gate)
        val handler =
            RefreshRpcHandler(
                server,
                engine,
                db,
                scope,
                mountClientConnected = { true },
                emit = {},
            )

        val first = handler.handle("conn-1", """{"verb":"refresh.run"}""")
        assertTrue(first.contains("\"ok\":true"), "first refresh must be accepted: $first")

        // Wait until the launched job has actually entered the engine (gated open): the entry signal is completed
        // inside the engine, so the worker's progress is observed, not hoped for by yielding this event loop — a
        // worker on another dispatcher never runs because of a yield.
        withTimeout(10_000) { engine.entered.await() }
        assertTrue(engine.enumerateCalled, "first refresh must be in flight before the busy check")

        val second = handler.handle("conn-2", """{"verb":"refresh.run"}""")
        assertTrue(second.contains("\"ok\":false"), "second concurrent refresh must be rejected: $second")
        assertTrue(second.contains("\"error\":\"busy\""), "concurrent refresh must report busy: $second")

        gate.complete(Unit)
        handler.awaitInFlight()
    }

    @Test
    fun refresh_run_emits_engine_guard_on_guard_failure(): Unit = runBlocking {
        // A throwing engine (vs. an EnumerateResult(ok=false)) must be caught and
        // surfaced as a failed terminal event, never an uncaught crash or a false
        // success. An IllegalStateException is the engine's guard shape (the scope
        // and empty-local guards throw it before any provider call), so the token is
        // engine_guard — provider_error would misattribute it (archive#532).
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val engine = ThrowingEngine(IllegalStateException("delta \"503\""))
        val emitted = mutableListOf<String>()
        val handler =
            RefreshRpcHandler(
                server,
                engine,
                db,
                scope,
                mountClientConnected = { true },
                emit = { emitted.add(it) },
            )

        handler.handle("conn-1", """{"verb":"refresh.run"}""")
        handler.awaitInFlight()

        val ev = emitted.single()
        assertTrue(ev.contains("\"event\":\"refresh.done\""), ev)
        assertTrue(ev.contains("\"ok\":false"), "a throwing engine must report ok:false: $ev")
        assertTrue(ev.contains("\"error\":\"engine_guard\""), ev)
        assertTrue(ev.contains("""delta \"503\""""), "the exception message must propagate with quotes escaped: $ev")
    }

    @Test
    fun refresh_run_emits_provider_error_on_provider_failure(): Unit = runBlocking {
        // A non-guard failure (anything but the engine's IllegalStateException shape)
        // keeps the provider_error token: the failure happened at or under the provider.
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val engine = ThrowingEngine(java.io.IOException("connection reset \"mid-listing\""))
        val emitted = mutableListOf<String>()
        val handler =
            RefreshRpcHandler(
                server,
                engine,
                db,
                scope,
                mountClientConnected = { true },
                emit = { emitted.add(it) },
            )

        handler.handle("conn-1", """{"verb":"refresh.run"}""")
        handler.awaitInFlight()

        val ev = emitted.single()
        assertTrue(ev.contains("\"event\":\"refresh.done\""), ev)
        assertTrue(ev.contains("\"ok\":false"), "a throwing engine must report ok:false: $ev")
        assertTrue(ev.contains("\"error\":\"provider_error\""), ev)
        assertTrue(ev.contains("""connection reset \"mid-listing\""""), "the exception message must propagate with quotes escaped: $ev")
    }

    @Test
    fun refresh_run_emits_shutdown_on_daemon_close(): Unit = runBlocking {
        // Cancelling the daemon scope while a refresh is in flight must produce a
        // shutdown terminal event (CancellationException path), not a provider_error
        // and not a silent drop.
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val gate = CompletableDeferred<Unit>()
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true), gate = gate)
        val emitted = mutableListOf<String>()
        val handler =
            RefreshRpcHandler(
                server,
                engine,
                db,
                scope,
                mountClientConnected = { true },
                emit = { emitted.add(it) },
            )

        handler.handle("conn-1", """{"verb":"refresh.run"}""")

        try {
            // Wait until the refresh has actually suspended inside the engine (gated open), on the engine's own
            // entry signal — a worker on another dispatcher never runs because this event loop yields.
            withTimeout(10_000) { engine.entered.await() }
            assertTrue(engine.enumerateCalled, "refresh must be in flight before the close")

            // Simulate daemon close: cancel the daemon scope (same shape EnumeratePollerTest
            // uses) while the refresh is suspended. The gate is never completed; the
            // in-flight refresh resumes with CancellationException. The terminal event is
            // awaited on the in-flight job's completion, not on a yield count.
            scope.cancel()
            withTimeout(10_000) { handler.awaitInFlight() }
        } finally {
            // A failed assertion must not leave the gated worker alive.
            scope.cancel()
        }

        val ev = emitted.single()
        assertTrue(ev.contains("\"event\":\"refresh.done\""), ev)
        assertTrue(ev.contains("\"ok\":false"), ev)
        assertTrue(ev.contains("\"error\":\"shutdown\""), "scope cancellation must emit shutdown, not provider_error: $ev")
    }
}

/**
 * Engine double whose refresh entry points throw (vs. RecordingEngine, which
 * returns or gates). Used to exercise the provider_error reply path. Subclasses
 * the open SyncEngine with throwaway in-temp deps; no engine internals run.
 */
private class ThrowingEngine(
    private val failure: Throwable,
) : SyncEngine(
        provider = ThrowingNoopProvider,
        db = freshDb(),
        syncRoot = TestScratch.directory("ud-throwing-root"),
    ) {
    override suspend fun enumerateRemoteIntoState(reset: Boolean): EnumerateResult = throw failure

    override suspend fun enumerateOrJoin(reset: Boolean): EnumerateResult = throw failure

    override suspend fun syncOnce(
        dryRun: Boolean,
        forceDelete: Boolean,
        reason: org.krost.unidrive.sync.SyncReason,
        skipTransfers: Boolean,
        skipRemoteGather: Boolean,
    ): Unit = throw failure

    companion object {
        private fun freshDb(): StateDatabase {
            val dir = TestScratch.directory("ud-throwing-db")
            return StateDatabase(dir.resolve("state.db")).also { it.initialize() }
        }
    }

    private object ThrowingNoopProvider : CloudProvider {
        override val id = "noop"
        override val displayName = "Noop"
        override var isAuthenticated = true

        override fun capabilities() = emptySet<org.krost.unidrive.Capability>()

        override suspend fun authenticate() {}

        override suspend fun listChildren(path: String) = emptyList<CloudItem>()

        override suspend fun getMetadata(path: String): CloudItem = error("noop")

        override suspend fun download(remotePath: String, destination: Path): Long = error("noop")

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("noop")

        override suspend fun delete(remotePath: String, ifMatchETag: String?) = error("noop")

        override suspend fun createFolder(path: String): CloudItem = error("noop")

        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem = error("noop")

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((Int) -> Unit)?,
            scanContext: org.krost.unidrive.ScanContext?,
        ): DeltaPage = DeltaPage(emptyList(), "x", false)

        override suspend fun quota() = QuotaInfo(0, 0, 0)
    }
}
