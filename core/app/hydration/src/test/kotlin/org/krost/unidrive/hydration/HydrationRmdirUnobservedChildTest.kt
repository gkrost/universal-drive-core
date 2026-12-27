package org.krost.unidrive.hydration

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.testing.TestScratch
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/**
 * gkrost/universal-drive-core#1385 proposal 2: a live child the folder delete's own listing names, with no row anywhere (the
 * empty item an abandoned upload session left, which no later delta delivers), refused the delete `remote_unobserved` every
 * time: nothing gave the child a row, so the refusal had no end. The refusal stands once, since the client has not seen the
 * child, but the child gets its row as an enumeration would write it: the client's next listing shows it, and the delete
 * after that listing completes.
 */
class HydrationRmdirUnobservedChildTest {
    private class Env {
        val provider = MemProvider()
        val db = StateDatabase(dbPath = TestScratch.directory("ud-1385-db").resolve("state.db"), inMemory = true)
        val engine: MountHost
        val mount: MountEngine

        init {
            db.initialize()
            engine =
                testHost(
                    provider = provider,
                    db = db,
                    syncRoot = TestScratch.directory("ud-1385-sync"),
                    cacheRoot = TestScratch.directory("ud-1385-cache"),
                )
            mount = MountEngine.over(engine)
        }
    }

    @Test
    fun `a folder delete that lists a live child without a row gives the child its row and completes`() = runTest {
        val env = Env()
        env.provider.seedFolder("/R")
        env.mount.enumerateRemoteIntoState(reset = false)
        val hydration = HydrationImpl(env.engine, env.db, recoveryUploadScope = this)
        assertEquals(true, assertIs<ListResult.Ok>(hydration.list("/R")).complete, "precondition: the folder was listed whole")
        // An item no delta delivers: the empty placeholder of an abandoned upload session.
        env.provider.seed("/R/u2.bin", ByteArray(0))

        val refused = assertIs<RmdirResult.NotEmpty>(hydration.rmdir("/R", recursive = true))
        assertEquals(UnobservedChildException.UNOBSERVED, refused.reason)
        assertEquals("/R/u2.bin", refused.child)
        val indexed = assertNotNull(env.db.getEntry("/R/u2.bin"), "the refusal gave the child its row")
        assertEquals("id-/R/u2.bin", indexed.remoteId)

        // The client lists the folder again and sees the child; the delete it then sends completes. A row stamped in the
        // listing's own tick would refuse once more (#1666).
        clockMovesOn()
        assertEquals(
            listOf("u2.bin"),
            assertIs<ListResult.Ok>(hydration.list("/R")).entries.map { it.path.substringAfterLast('/') },
        )
        assertEquals(RmdirResult.Ok, hydration.rmdir("/R", recursive = true))
    }

    // The client has not listed the folder since the child got its row: the delete still refuses (gkrost/unidrive-cli#717's
    // window), so a child nobody saw is never deleted by the delete that found it.
    @Test
    fun `a child indexed by a refused folder delete is not deleted before the client lists the folder again`() = runTest {
        val env = Env()
        env.provider.seedFolder("/R")
        env.mount.enumerateRemoteIntoState(reset = false)
        val hydration = HydrationImpl(env.engine, env.db, recoveryUploadScope = this)
        assertEquals(true, assertIs<ListResult.Ok>(hydration.list("/R")).complete, "precondition: the folder was listed whole")
        env.provider.seed("/R/u2.bin", ByteArray(0))

        assertIs<RmdirResult.NotEmpty>(hydration.rmdir("/R", recursive = true))
        val again = assertIs<RmdirResult.NotEmpty>(hydration.rmdir("/R", recursive = true))

        assertEquals("/R/u2.bin", again.child)
        assertNotNull(env.provider.items["/R/u2.bin"], "the child nobody saw is still in the cloud")
    }

    // The scan places two live items whose names are one name in NFC as twins under decorated names; the folder delete's
    // listing must not let either take the plain row. Both listing orders: the twin that comes first is the one refused.
    @Test
    fun `a folder delete indexes neither of two NFC twins when the composed one is listed first`() = runTest {
        assertNeitherTwinIndexed(listOf(COMPOSED, DECOMPOSED))
    }

    @Test
    fun `a folder delete indexes neither of two NFC twins when the decomposed one is listed first`() = runTest {
        assertNeitherTwinIndexed(listOf(DECOMPOSED, COMPOSED))
    }

    private suspend fun kotlinx.coroutines.test.TestScope.assertNeitherTwinIndexed(order: List<String>) {
        val env = Env()
        env.provider.seedFolder("/R")
        env.mount.enumerateRemoteIntoState(reset = false)
        val hydration = HydrationImpl(env.engine, env.db, recoveryUploadScope = this)
        assertEquals(true, assertIs<ListResult.Ok>(hydration.list("/R")).complete, "precondition: the folder was listed whole")
        for (name in order) env.provider.seed("/R/$name", ByteArray(0))

        val refused = assertIs<RmdirResult.NotEmpty>(hydration.rmdir("/R", recursive = true))

        assertEquals(UnobservedChildException.UNOBSERVED, refused.reason)
        assertNull(env.db.getEntry("/R/$COMPOSED"), "no twin holds the plain row")
        for (name in order) assertNull(env.db.recovery.getEntryByRemoteIdAnyStatus("id-/R/$name"), "no row for the twin $name")
        assertEquals(2, order.count { env.provider.items.containsKey("/R/$it") }, "both twins are still in the cloud")
    }

    // The provider spells the folder decomposed in its items' paths (it answers the listing of the folder's NFC path, as a
    // provider that lists by id does); the scan keys them in NFC. The child is indexed all the same, and the delete after
    // the client's next listing completes.
    @Test
    fun `a folder delete gives a rowless child its row below a folder the provider spells decomposed`() = runTest {
        val env = Env()
        env.provider.seedFolder("/$COMPOSED")
        env.mount.enumerateRemoteIntoState(reset = false)
        val hydration = HydrationImpl(env.engine, env.db, recoveryUploadScope = this)
        assertEquals(true, assertIs<ListResult.Ok>(hydration.list("/$COMPOSED")).complete, "precondition: the folder was listed whole")
        env.provider.seed("/$DECOMPOSED/u2.bin", ByteArray(0))
        env.provider.listOverride = listOf(env.provider.items.getValue("/$DECOMPOSED/u2.bin"))

        val refused = assertIs<RmdirResult.NotEmpty>(hydration.rmdir("/$COMPOSED", recursive = true))
        assertEquals(UnobservedChildException.UNOBSERVED, refused.reason)
        assertEquals("id-/$DECOMPOSED/u2.bin", assertNotNull(env.db.getEntry("/$COMPOSED/u2.bin"), "the refusal gave the child its row").remoteId)

        clockMovesOn()
        assertIs<ListResult.Ok>(hydration.list("/$COMPOSED"))
        assertEquals(RmdirResult.Ok, hydration.rmdir("/$COMPOSED", recursive = true))
    }

    // Where the profile folds case, a name that differs from a tracked sibling's only in case is that sibling's twin to the
    // scan, which places it under a decorated name; the folder delete does not write it at its plain name.
    @Test
    fun `a folder delete does not index a child whose name a tracked sibling holds in another case`() = runTest {
        val env = Env()
        env.provider.seedFolder("/R")
        env.provider.seed("/R/A.txt", ByteArray(1))
        env.mount.enumerateRemoteIntoState(reset = false)
        val hydration = HydrationImpl(env.engine, env.db, recoveryUploadScope = this)
        assertEquals(true, assertIs<ListResult.Ok>(hydration.list("/R")).complete, "precondition: the folder was listed whole")
        env.provider.seed("/R/a.txt", ByteArray(0))

        val refused = assertIs<RmdirResult.NotEmpty>(hydration.rmdir("/R", recursive = true))

        assertEquals("/R/a.txt", refused.child)
        assertNull(env.db.recovery.getEntryByRemoteIdAnyStatus("id-/R/a.txt"), "the case twin got no row at its plain name")
    }

    private companion object {
        const val COMPOSED = "caf\u00e9"
        const val DECOMPOSED = "cafe\u0301"
    }
}
