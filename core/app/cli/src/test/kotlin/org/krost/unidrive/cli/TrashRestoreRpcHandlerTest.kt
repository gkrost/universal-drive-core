package org.krost.unidrive.cli

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.ProviderException
import org.krost.unidrive.ScanContext
import org.krost.unidrive.TrashItem
import org.krost.unidrive.TrashRestoreOutcome
import org.krost.unidrive.engine.EnumerationEntryPoint
import org.krost.unidrive.hydration.HydrationEvent
import org.krost.unidrive.sync.EnumerateResult
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#664: the `trash.restore` verb. A restore answers `restored` with the path and hands the path to the
 * daemon's follow-up; every refusal names why nothing moved and runs no follow-up. A mount's follow-up enumerates first and
 * then publishes `view.invalidated` for the restored path and its folder.
 */
class TrashRestoreRpcHandlerTest {
    private class Provider(
        val items: List<TrashItem>,
        val answer: TrashRestoreOutcome = TrashRestoreOutcome.Restored("/Docs/Projects"),
        val restorable: Boolean = true,
        val failure: Exception? = null,
    ) : CloudProvider {
        override val id = "fake"
        override val displayName = "Fake"
        override var isAuthenticated = true
        val restored = mutableListOf<String>()

        override fun capabilities(): Set<Capability> =
            setOf(Capability.RemoteTrash) + (if (restorable) setOf(Capability.RemoteTrashRestore) else emptySet())

        override suspend fun listTrash(): org.krost.unidrive.CapabilityResult<List<TrashItem>> = org.krost.unidrive.CapabilityResult.Success(failure?.let { throw it } ?: items)

        override suspend fun restoreTrash(item: TrashItem): TrashRestoreOutcome = answer.also { restored += item.id }

        override suspend fun authenticate() {}
        override suspend fun quota(): org.krost.unidrive.QuotaInfo = error("not used")
        override suspend fun listChildren(path: String): List<CloudItem> = error("not used")
        override suspend fun getMetadata(path: String): CloudItem = error("not used")
        override suspend fun download(remotePath: String, destination: Path): Long = error("not used")
        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("not used")
        override suspend fun delete(remotePath: String, ifMatchETag: String?) = error("not used")
        override suspend fun createFolder(path: String): CloudItem = error("not used")
        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem = error("not used")
        override suspend fun delta(cursor: String?, onPageProgress: ((Int) -> Unit)?, scanContext: ScanContext?): DeltaPage = error("not used")
    }

    private val live = TrashItem(id = "p1", isFolder = true, name = "Projects", originalParentId = "docs", originalParentLive = true)
    private val orphaned = TrashItem(id = "p2", isFolder = true, name = "Old", originalParentId = "gone", originalParentLive = false)

    private val followed = mutableListOf<String?>()

    private fun handler(provider: CloudProvider) = TrashRestoreRpcHandler(provider, afterRestore = { followed += it }, io = Dispatchers.Unconfined)

    @Test
    fun `a restore answers restored with the path and runs the follow-up with it`() =
        runTest {
            val provider = Provider(listOf(live))
            assertEquals("""{"ok":true,"result":"restored","path":"/Docs/Projects"}""", handler(provider).handle("""{"verb":"trash.restore","id":"p1"}"""))
            assertEquals(listOf("p1"), provider.restored)
            assertEquals(listOf<String?>("/Docs/Projects"), followed)
        }

    @Test
    fun `a restore whose path the provider cannot name answers a null path`() =
        runTest {
            val reply = handler(Provider(listOf(live), answer = TrashRestoreOutcome.Restored(null))).handle("""{"verb":"trash.restore","id":"p1"}""")
            assertEquals("""{"ok":true,"result":"restored","path":null}""", reply)
        }

    @Test
    fun `a request without a string id is missing_id`() =
        runTest {
            val h = handler(Provider(listOf(live)))
            for (request in listOf("""{"verb":"trash.restore"}""", """{"verb":"trash.restore","id":7}""", """{"verb":"trash.restore","id":""}""", "not json")) {
                assertEquals("""{"ok":false,"error":"missing_id"}""", h.handle(request), request)
            }
            assertTrue(followed.isEmpty())
        }

    @Test
    fun `an id the trash does not hold is not_in_trash`() =
        runTest {
            val provider = Provider(listOf(live))
            assertEquals("""{"ok":false,"error":"not_in_trash"}""", handler(provider).handle("""{"verb":"trash.restore","id":"nope"}"""))
            assertTrue(provider.restored.isEmpty() && followed.isEmpty())
        }

    @Test
    fun `an item whose parent is not live is parent_gone before the provider is asked`() =
        runTest {
            val provider = Provider(listOf(orphaned))
            assertEquals("""{"ok":false,"error":"parent_gone"}""", handler(provider).handle("""{"verb":"trash.restore","id":"p2"}"""))
            assertTrue(provider.restored.isEmpty() && followed.isEmpty())
        }

    @Test
    fun `a name taken in the original folder is name_taken`() =
        runTest {
            val reply = handler(Provider(listOf(live), answer = TrashRestoreOutcome.NameTaken)).handle("""{"verb":"trash.restore","id":"p1"}""")
            assertEquals("""{"ok":false,"error":"name_taken"}""", reply)
            assertTrue(followed.isEmpty())
        }

    @Test
    fun `a provider without the restore capability is unsupported`() =
        runTest {
            val provider = Provider(listOf(live), restorable = false)
            assertEquals("""{"ok":false,"error":"unsupported"}""", handler(provider).handle("""{"verb":"trash.restore","id":"p1"}"""))
            assertTrue(provider.restored.isEmpty())
        }

    @Test
    fun `a provider failure is provider_error and the daemon keeps serving`() =
        runTest {
            val reply = handler(Provider(listOf(live), failure = ProviderException("boom"))).handle("""{"verb":"trash.restore","id":"p1"}""")
            assertEquals("""{"ok":false,"error":"provider_error","message":"boom"}""", reply)
        }

    @Test
    fun `a mount's follow-up enumerates before it invalidates the restored path and its folder`() =
        runTest {
            val steps = mutableListOf<String>()
            trashRestoreFollowUp({ steps += "publish $it" }, { steps += "enumerate"; true })("/Docs/Projects")
            assertEquals(listOf("enumerate", "publish ${HydrationEvent.ViewInvalidated(listOf("/Docs/Projects", "/Docs"))}"), steps)
        }

    @Test
    fun `a restored path the provider cannot name invalidates the whole view`() {
        assertEquals(HydrationEvent.ViewInvalidated(emptyList(), full = true), restoredInvalidation(null))
        assertEquals(HydrationEvent.ViewInvalidated(listOf("/a.txt", "/")), restoredInvalidation("/a.txt"))
    }

    /** The mount's view of the drive: [state] learns the remote's rows only from an enumeration, as at the start of its pass. */
    private class Drive : EnumerationEntryPoint {
        val remote = mutableSetOf<String>()
        val state = mutableSetOf<String>()
        var passes = 0
        var gate: CompletableDeferred<Unit>? = null

        override suspend fun enumerateRemoteIntoState(reset: Boolean): EnumerateResult {
            passes++
            val read = remote.toSet() // the pass reads the drive when it starts
            gate?.also { gate = null }?.await()
            state += read
            return EnumerateResult(ok = true)
        }
    }

    @Test
    fun `invalidation_waits_for_an_enumeration_that_started_after_the_restore`() =
        runTest {
            val drive = Drive()
            val handler = EnumerateRpcHandler(drive, this, emit = {})
            val seen = mutableListOf<Set<String>>() // what a client re-listing on the event sees
            val followUp = trashRestoreFollowUp({ seen += drive.state.toSet() }, { handler.runGuarded(reset = false)?.let { it.ok && !it.skipped } == true })
            val held = CompletableDeferred<Unit>()
            drive.gate = held
            launch { handler.runGuarded(reset = false) } // a pass already running: it read the drive before the restore
            runCurrent()
            drive.remote += "/Docs/Projects" // the restore lands
            launch { followUp("/Docs/Projects") }
            runCurrent()
            assertTrue(seen.isEmpty(), "the running pass holds the slot: nothing is published")
            held.complete(Unit) // the held pass ends having missed the row
            runCurrent()
            assertTrue(seen.isEmpty() && "/Docs/Projects" !in drive.state, "a pass that began before the restore does not release the invalidation")
            advanceUntilIdle()
            assertEquals(listOf(setOf("/Docs/Projects")), seen, "the client re-listing on the event sees the restored row")
        }

    @Test
    fun `paused_daemon_keeps_the_refresh_pending_until_resume`() =
        runTest {
            val drive = Drive()
            var paused = true
            val handler = EnumerateRpcHandler(drive, this, emit = {}, paused = { paused })
            val seen = mutableListOf<Set<String>>()
            val followUp = trashRestoreFollowUp({ seen += drive.state.toSet() }, { handler.runGuarded(reset = false)?.let { it.ok && !it.skipped } == true })
            drive.remote += "/Docs/Projects"
            val job = launch { followUp("/Docs/Projects") }
            advanceTimeBy(10 * 60_000L)
            assertTrue(seen.isEmpty() && drive.passes == 0, "no enumeration starts and nothing is published while paused")
            paused = false
            advanceUntilIdle()
            assertTrue(job.isCompleted)
            assertEquals(listOf(setOf("/Docs/Projects")), seen)
            assertEquals(1, drive.passes)
        }

    @Test
    fun `restores_during_a_pause_share_one_refresh_and_one_invalidation`() =
        runTest {
            val events = mutableListOf<HydrationEvent>()
            var paused = true
            var passes = 0
            val followUp = trashRestoreFollowUp({ events += it }, { if (paused) false else { passes++; true } })
            launch { followUp("/Docs/a.txt") }
            launch { followUp("/Docs/b.txt") }
            launch { followUp(null) }
            advanceTimeBy(60_000L)
            paused = false
            advanceUntilIdle()
            assertEquals(1, passes)
            assertEquals(listOf<HydrationEvent>(HydrationEvent.ViewInvalidated(emptyList(), full = true)), events)
        }

    @Test
    fun `a_restore_during_a_running_pass_is_published_after_the_pass_that_follows_it`() =
        runTest {
            val events = mutableListOf<HydrationEvent>()
            val gate = CompletableDeferred<Unit>()
            var passes = 0
            val followUp = trashRestoreFollowUp({ events += it }, { passes++; if (passes == 1) gate.await(); true })
            launch { followUp("/Docs/a.txt") }
            runCurrent()
            launch { followUp("/Docs/b.txt") } // lands while the first pass runs: that pass may have missed it
            runCurrent()
            gate.complete(Unit)
            advanceUntilIdle()
            assertEquals(2, passes)
            assertEquals(
                listOf<HydrationEvent>(
                    HydrationEvent.ViewInvalidated(listOf("/Docs/a.txt")), // /Docs is named by b as well, which the first pass may have missed
                    HydrationEvent.ViewInvalidated(listOf("/Docs", "/Docs/b.txt")),
                ),
                events,
            )
        }

    @Test
    fun `a_failed_or_throwing_enumeration_publishes_nothing_until_one_succeeds`() =
        runTest {
            val events = mutableListOf<HydrationEvent>()
            var passes = 0
            val followUp =
                trashRestoreFollowUp({ events += it }, {
                    passes++
                    when (passes) {
                        1 -> false
                        2 -> throw IllegalStateException("boom")
                        else -> true
                    }
                })
            launch { followUp("/Docs/a.txt") }
            runCurrent()
            assertTrue(events.isEmpty())
            advanceUntilIdle()
            assertEquals(3, passes)
            assertEquals(listOf<HydrationEvent>(HydrationEvent.ViewInvalidated(listOf("/Docs/a.txt", "/Docs"))), events)
        }

    @Test
    fun `a mirror's follow-up publishes nothing`() =
        runTest {
            val steps = mutableListOf<String>()
            trashRestoreFollowUp({ steps += "publish" }, null)("/Docs/Projects")
            assertTrue(steps.isEmpty(), "a mirror learns the restore at its next reconcile")
        }
}
