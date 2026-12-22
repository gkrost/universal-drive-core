package org.krost.unidrive.testing

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.DeleteRequest
import org.krost.unidrive.AuthRequiredException
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.NotSignedInException
import org.krost.unidrive.ProviderException
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.ViewKind
import org.krost.unidrive.http.ResumableStaging
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * The provider SPI's stated contracts, run against every adapter that implements [CloudProvider]. Each provider
 * module subclasses this and wires its own fake backend (or, for localfs, the real provider over a directory), so a
 * contract that drifts for one provider fails that provider's own build, not just the engine's.
 *
 * The suite pins the safety-relevant decisions each adapter declares through the knobs below: whether the
 * id-addressed writes decide by remote id or keep the documented path fallback, whether the stored credentials are a
 * removable file at all. A knob is a decision, not an excuse: the contract runs on both sides of it and pins whichever
 * side the module declares. Whether a stale `ifMatchETag` refuses is no knob of the test module's: the provider itself
 * declares it ([CloudProvider.conditionalWrite], #268), and the guard contracts hold it to that declaration.
 *
 * Two kinds of evidence exist, and a module picks per backend:
 *  - a stateful backend (real state behind the fake): the contract observes the outcome through the provider itself;
 *  - a scripted backend (pre-scripted HTTP answers): the contract observes the recorded request instead, through
 *    [recordedDeleteTargets] / [recordedMoveSources], and asserts the write was addressed by id, never by the path.
 */
abstract class CloudProviderConformanceTest {
    /** A fresh provider over a fresh fake: its own backend state, its own recorded requests, nothing shared. */
    protected abstract fun newProvider(): CloudProvider

    /** The provider for the write contracts, when the module wires writes over a different fake than the rest. */
    protected open fun newWriteProvider(): CloudProvider = newProvider()

    /**
     * The provider for the `ifMatchETag` guard contracts, when the module emulates conditional writes on a fake of
     * its own: a stateful fake without a conditional write cannot answer a stale token with the refusal the contract
     * pins, and a scripted one that answers 412 on a mismatching `If-Match` can.
     */
    protected open fun newGuardProvider(): CloudProvider = newWriteProvider()

    /**
     * Seeds one file at [path] with [content], and scripts whatever the backend must answer for the write contracts
     * that follow (metadata lookups, deletes, moves). Returns the item as the provider sees it.
     */
    protected abstract suspend fun seedFile(
        provider: CloudProvider,
        path: String,
        content: String,
    ): CloudItem

    /** A local file with [content], for the upload contracts. */
    protected abstract fun localFile(content: String): Path

    // ── the module's declared decisions ──────────────────────────────────────

    /** True when the fake holds real state, so the contracts observe outcomes through the provider. */
    protected open val statefulBackend: Boolean = true

    /** True when [CloudProvider.deleteById] decides by remote id; false pins the documented path fallback (ids are the paths). */
    protected open val idAddressedDelete: Boolean = true

    /** True when [CloudProvider.moveById] decides by remote id; false pins the documented path fallback (ids are the paths). */
    protected open val idAddressedMove: Boolean = true

    /** True when the stored credentials are a removable file; false: the profile config is the credential, nothing to remove. */
    protected open val storedCredentialsRemovable: Boolean = false

    /** A token that is not the item's current one, in the shape the provider takes write tokens in. */
    protected open fun staleWriteToken(): String = "conformance-stale-token"

    // ── evidence hooks for a scripted backend ────────────────────────────────

    /** The targets the id-addressed deletes addressed, as the backend recorded them; null when it records nothing. */
    protected open fun recordedDeleteTargets(): List<String>? = null

    /** The sources the id-addressed moves addressed, as the backend recorded them; null when it records nothing. */
    protected open fun recordedMoveSources(): List<String>? = null

    /** Removes the stored credentials (and only the stored ones), so nothing is left to reload. */
    protected open fun clearStoredCredentials() {}

    /**
     * A provider over a content host that answers by [script] (its first body breaks), for the resume contracts (#47 item 2,
     * #9); null when the module wires none. A provider that declares [CloudProvider.resumesDownloads] must wire one.
     */
    protected open fun newResumeBackend(reply: RangeReply): ResumeBackend? = null

    /** A stale-token refusal: the typed conflict, or the provider's own HTTP 412 Precondition Failed. */
    private fun isStaleTokenRefusal(e: Throwable): Boolean =
        e is RemoteConflictException || (e as? ProviderException)?.httpStatus == 412

    // ── the contracts ─────────────────────────────────────────────────────────

    @Test
    fun `capabilities declares at least one capability`() {
        val provider = newProvider()
        try {
            val caps = provider.capabilities()
            assertTrue(caps.isNotEmpty(), "capabilities() is how the SPI tells features from silences; an empty set declares nothing")
        } finally {
            provider.close()
        }
    }

    @Test
    fun `optional methods answer Unsupported for capabilities the provider does not declare`() =
        runBlocking<Unit> {
            val provider = newProvider()
            try {
                val caps = provider.capabilities()
                if (Capability.Share !in caps) assertUnsupported(provider.share("/conformance.txt"), Capability.Share)
                if (Capability.ListShares !in caps) assertUnsupported(provider.listShares("/conformance.txt"), Capability.ListShares)
                if (Capability.RevokeShare !in caps) assertUnsupported(provider.revokeShare("/conformance.txt", "share-1"), Capability.RevokeShare)
                if (Capability.VerifyItem !in caps) assertUnsupported(provider.verifyItemExists("conformance-id"), Capability.VerifyItem)
                if (Capability.DeltaShared !in caps) assertUnsupported(provider.deltaWithShared(null), Capability.DeltaShared)
                if (Capability.FastBootstrap !in caps) assertUnsupported(provider.deltaFromLatest(), Capability.FastBootstrap)
                for (kind in ViewKind.entries) {
                    if (Capability.View(kind) !in caps) assertUnsupported(provider.listView(kind, 10), Capability.View(kind))
                }
            } finally {
                provider.close()
            }
        }

    // #1519: the destructive verbs answer CapabilityResult like every other optional verb; nothing throws for an undeclared one.
    @Test
    fun `a provider without trash capability answers Unsupported for each destructive verb`() =
        runBlocking<Unit> {
            val provider = newProvider()
            try {
                val caps = provider.capabilities()
                if (Capability.PermanentDelete !in caps) {
                    assertUnsupported(provider.deletePermanently("/conformance-gone.txt"), Capability.PermanentDelete)
                    if (!provider.allowsDuplicateNames) {
                        assertUnsupported(provider.deletePermanentlyById("conformance-id", "/conformance-gone.txt"), Capability.PermanentDelete)
                    }
                }
                if (Capability.RemoteTrash !in caps) {
                    assertUnsupported(provider.listTrash(), Capability.RemoteTrash)
                    assertUnsupported(provider.emptyTrash(), Capability.RemoteTrash)
                    assertUnsupported(provider.purgeTrash(listOf(org.krost.unidrive.TrashItem("conformance-trash", false, "gone.txt"))), Capability.RemoteTrash)
                }
                if (Capability.ImplicitFolders !in caps) assertUnsupported(provider.implicitFolder("/conformance-folder"), Capability.ImplicitFolders)
                // #850: the provider's own versions; an undeclared capability answers without a request.
                if (Capability.RemoteVersions !in caps) {
                    assertUnsupported(provider.listVersions("/conformance.txt"), Capability.RemoteVersions)
                    assertUnsupported(provider.restoreVersion("/conformance.txt", "v1"), Capability.RemoteVersions)
                }
                if (Capability.RemoteVersionsPrune !in caps) {
                    assertUnsupported(provider.pruneVersions("/conformance.txt", emptyList()), Capability.RemoteVersionsPrune)
                }
            } finally {
                provider.close()
            }
        }


    @Test
    fun `reloadCredentials picks up the stored credentials`() =
        runBlocking<Unit> {
            val provider = newProvider()
            try {
                provider.reloadCredentials()
                assertTrue(provider.isAuthenticated, "reload left the provider unauthenticated although credentials are stored")
            } finally {
                provider.close()
            }
        }

    // gkrost/unidrive-cli#267: authenticate() is non-interactive. With nothing stored it refuses at once, typed, and
    // prints nothing; before, OneDrive and Dropbox opened a browser and waited 5 minutes, Internxt read the console.
    @Test
    fun `authenticate with nothing stored refuses typed and prints nothing`() {
        runBlocking<Unit> {
            if (!storedCredentialsRemovable) return@runBlocking
            val provider = newProvider()
            val (out, err) = java.io.ByteArrayOutputStream() to java.io.ByteArrayOutputStream()
            val (originalOut, originalErr) = System.out to System.err
            System.setOut(java.io.PrintStream(out, true))
            System.setErr(java.io.PrintStream(err, true))
            try {
                clearStoredCredentials()
                val refusal = assertFails { kotlinx.coroutines.withTimeout(10_000) { provider.authenticate() } }
                assertTrue(
                    refusal is NotSignedInException || refusal is AuthRequiredException,
                    "authenticate() with nothing stored must refuse as not signed in; got $refusal",
                )
            } finally {
                System.setOut(originalOut)
                System.setErr(originalErr)
                provider.close()
            }
            assertEquals("", out.toString() + err.toString(), "authenticate() printed although it must never sign in")
        }
    }

    @Test
    fun `signIn with credentials stored asks the console nothing`() =
        runBlocking<Unit> {
            val provider = newProvider()
            val console = RecordingSignInConsole()
            try {
                provider.signIn(console)
                assertTrue(provider.isAuthenticated, "signIn left the provider unauthenticated although credentials are stored")
            } finally {
                provider.close()
            }
            assertEquals(emptyList(), console.events)
        }

    // gkrost/unidrive-cli#267: a provider that keeps a sign-in of its own must override signIn. The default is authenticate(),
    // which with nothing stored only refuses again, so `unidrive auth` would never sign in. A real sign-in reaches the console
    // first (OneDrive and Dropbox open the browser, Internxt asks for the email), and this console stops it there.
    @Test
    fun `signIn with nothing stored signs in through the console`() {
        runBlocking<Unit> {
            if (!storedCredentialsRemovable) return@runBlocking
            val provider = newProvider()
            val console = RecordingSignInConsole(onOpenBrowser = { throw SignInReached() })
            try {
                clearStoredCredentials()
                runCatching { kotlinx.coroutines.withTimeout(10_000) { provider.signIn(console) } }
            } finally {
                provider.close()
            }
            assertTrue(console.events.isNotEmpty(), "signIn with nothing stored never reached the console; does ${provider.id} override signIn?")
        }
    }

    private class SignInReached : RuntimeException("the sign-in reached the browser")

    @Test
    fun `reloadCredentials with nothing stored leaves the provider unauthenticated`() {
        runBlocking<Unit> {
            // Not every provider stores credentials in a removable file: S3's keys and localfs's root are the profile
            // config itself. For those the module declares `storedCredentialsRemovable = false` and this contract is
            // vacuous — the reload decision it pins is already covered by the pick-up contract above.
            if (!storedCredentialsRemovable) return@runBlocking
            val provider = newProvider()
            try {
                clearStoredCredentials()
                provider.reloadCredentials()
                assertFalse(
                    provider.isAuthenticated,
                    "reload ended authenticated although nothing is stored — it must read what is stored only, never prompt",
                )
            } finally {
                provider.close()
            }
        }
    }

    @Test
    fun `deleteById removes the item the id names, not the item at the handed path`() =
        runBlocking<Unit> {
            val provider = newWriteProvider()
            try {
                val a = seedFile(provider, "/conformance-a.txt", "aaa")
                val b = seedFile(provider, "/conformance-b.txt", "bbb")

                provider.deleteById(b.id, a.path)

                if (statefulBackend) {
                    if (idAddressedDelete) {
                        provider.getMetadata(a.path) // the item at the handed path survives
                        assertFails("the item the id names is gone") { provider.getMetadata(b.path) }
                    } else {
                        // ids are the paths here: the documented fallback decides by the path, and this pins it.
                        assertFails("the fallback deleted the item at the handed path") { provider.getMetadata(a.path) }
                        provider.getMetadata(b.path) // the other item survives
                    }
                } else {
                    val targets = assertNotNull(recordedDeleteTargets(), "a scripted backend must record the delete targets")
                    assertTrue(targets.contains(b.id), "the delete went to the item the id names (targets: $targets)")
                    assertFalse(targets.contains(a.path), "the delete must not resolve the handed path (targets: $targets)")
                }
            } finally {
                provider.close()
            }
        }

    // gkrost/unidrive-cli#972: deleteMany is one slot per item, in order, whatever the provider's batch looks like. If this test
    // is removed or loosened, a batch that drops, reorders or merges its answers regresses without a failing test.
    @Test
    fun `deleteMany answers one slot per item and deletes the items the ids name`() =
        runBlocking<Unit> {
            val provider = newWriteProvider()
            try {
                assertEquals(emptyList(), provider.deleteMany(emptyList()), "an empty batch has no answers")
                val a = seedFile(provider, "/conformance-a.txt", "aaa")
                val b = seedFile(provider, "/conformance-b.txt", "bbb")

                val answers = provider.deleteMany(listOf(DeleteRequest(a.id, a.path, a.isFolder), DeleteRequest(b.id, b.path, b.isFolder)))

                assertEquals(listOf<Throwable?>(null, null), answers, "one answer per item, null for a deleted one")
                if (statefulBackend) {
                    assertFails("the first item is gone") { provider.getMetadata(a.path) }
                    assertFails("the second item is gone") { provider.getMetadata(b.path) }
                } else {
                    val targets = assertNotNull(recordedDeleteTargets(), "a scripted backend must record the delete targets")
                    assertTrue(targets.contains(a.id) && targets.contains(b.id), "both ids were deleted (targets: $targets)")
                }
            } finally {
                provider.close()
            }
        }

    @Test
    fun `moveById moves the item the id names, not the item at the handed path`() =
        runBlocking<Unit> {
            val provider = newWriteProvider()
            try {
                val a = seedFile(provider, "/conformance-a.txt", "aaa")
                val b = seedFile(provider, "/conformance-b.txt", "bbb")
                val movedPath = "/conformance-moved.txt"

                provider.moveById(b.id, a.path, movedPath)

                if (statefulBackend) {
                    if (idAddressedMove) {
                        provider.getMetadata(a.path) // the item at the handed path survives
                        assertFails("the item the id names left its old path") { provider.getMetadata(b.path) }
                        assertEquals(b.id, provider.getMetadata(movedPath).id, "the item the id names is the one at the new path")
                    } else {
                        // ids are the paths here (they change as the item moves): the documented fallback decides by
                        // the path, and this pins it — the handed path is emptied, the id's item stays, the target is.
                        provider.getMetadata(movedPath)
                        assertFails("the fallback emptied the handed path") { provider.getMetadata(a.path) }
                        provider.getMetadata(b.path) // the other item survives
                    }
                } else {
                    val sources = assertNotNull(recordedMoveSources(), "a scripted backend must record the move sources")
                    assertTrue(sources.contains(b.id), "the move went to the item the id names (sources: $sources)")
                    assertFalse(sources.contains(a.path), "the move must not resolve the handed path (sources: $sources)")
                }
            } finally {
                provider.close()
            }
        }

    @Test
    fun `a declared conditional upload refuses a stale ifMatchETag`() =
        runBlocking<Unit> {
            val provider = newGuardProvider()
            try {
                if (!provider.conditionalWrite.upload.checksToken) return@runBlocking
                val item = seedFile(provider, "/conformance-a.txt", "original")
                // Refusing is a conflict (or a keep-both copy beside the item, OneDrive's answer to a 412), never an incidental
                // failure: a fake that fails the write for another reason must not let a provider that drops the token pass.
                val outcome = runCatching { provider.upload(localFile("replaced"), item.path, existingRemoteId = item.id, ifMatchETag = staleWriteToken()) }
                val refused = outcome.exceptionOrNull()?.let(::isStaleTokenRefusal) ?: outcome.getOrThrow().keptBoth
                assertTrue(refused, "a provider that declares ${provider.conditionalWrite.upload} must refuse a stale token, not overwrite: $outcome")
            } finally {
                provider.close()
            }
        }

    @Test
    fun `an upload that declares no guard writes whatever the ifMatchETag says`() =
        runBlocking<Unit> {
            val provider = newGuardProvider()
            try {
                // A provider that checks the token but declares NONE undersells itself; this pins the declaration to the
                // behaviour from the other side, so the declared value is what the provider does.
                if (provider.conditionalWrite.upload.checksToken) return@runBlocking
                val item = seedFile(provider, "/conformance-a.txt", "original")
                provider.upload(localFile("replaced"), item.path, existingRemoteId = item.id, ifMatchETag = staleWriteToken())
            } finally {
                provider.close()
            }
        }

    @Test
    fun `a declared conditional delete refuses a stale ifMatchETag`() =
        runBlocking<Unit> {
            val provider = newGuardProvider()
            try {
                if (!provider.conditionalWrite.delete.checksToken) return@runBlocking
                val item = seedFile(provider, "/conformance-a.txt", "content")
                val failure = runCatching { provider.delete(item.path, staleWriteToken()) }.exceptionOrNull()
                assertTrue(
                    failure != null && isStaleTokenRefusal(failure),
                    "a provider that declares ${provider.conditionalWrite.delete} must refuse a stale token as a conflict, not delete: $failure",
                )
            } finally {
                provider.close()
            }
        }

    @Test
    fun `a delete that declares no guard deletes whatever the ifMatchETag says`() =
        runBlocking<Unit> {
            val provider = newGuardProvider()
            try {
                if (provider.conditionalWrite.delete.checksToken) return@runBlocking
                val item = seedFile(provider, "/conformance-a.txt", "content")
                provider.delete(item.path, staleWriteToken())
            } finally {
                provider.close()
            }
        }

    @Test
    fun `a full-listing delta reports deletions by omission`() =
        runBlocking<Unit> {
            val provider = newWriteProvider()
            try {
                // Only a provider whose every delta lists the WHOLE remote tree is on the hook here; the rest report
                // deletions as tombstones, and their delta tests are their own.
                if (!provider.deltaIsFullListing) return@runBlocking
                val a = seedFile(provider, "/conformance-a.txt", "aaa")
                val b = seedFile(provider, "/conformance-b.txt", "bbb")

                val first = provider.delta(null)
                assertTrue(first.items.any { it.path == a.path }, "the full listing shows the first item")
                assertTrue(first.items.any { it.path == b.path }, "the full listing shows the second item")

                provider.delete(b.path, null)

                val second = provider.delta(first.cursor)
                assertTrue(second.items.none { it.path == b.path }, "a full-listing delta must report the deletion by omission")
                assertTrue(second.items.any { it.path == a.path }, "the surviving item is still listed")
            } finally {
                provider.close()
            }
        }

    // ── download resume (#47 item 2, #9) ──────────────────────────────────────

    /** Downloads the backend's item to a fresh destination, calling once more when the first call fails (the engine's retry). */
    private suspend fun resumeDownload(backend: ResumeBackend): Path {
        val destination = TestScratch.directory("conformance-resume").resolve("resumed.bin")
        val partial = destination.resolveSibling(destination.fileName.toString() + ResumableStaging.PARTIAL_SUFFIX)
        backend.script.stagedBytes = { if (Files.exists(partial)) Files.size(partial) else null }
        val first = runCatching { backend.provider.downloadById(backend.remoteId, backend.remotePath, destination) }
        if (first.isFailure) backend.provider.downloadById(backend.remoteId, backend.remotePath, destination)
        assertContentEquals(backend.expected, Files.readAllBytes(destination), "the download yields the object, byte for byte")
        return destination
    }

    private fun rangeFrom(header: String): Long = header.removePrefix("bytes=").removeSuffix("-").toLong()

    @Test
    fun `a provider that declares resumable downloads wires a resume backend`() {
        val provider = newProvider()
        try {
            if (!provider.resumesDownloads) return
            assertNotNull(newResumeBackend(RangeReply.HONOUR)?.also { it.provider.close() }, "the declaration needs the backend its contracts run on")
        } finally {
            provider.close()
        }
    }

    @Test
    fun `a provider that declares no resume asks for no range after a broken body`() =
        runBlocking<Unit> {
            val backend = newResumeBackend(RangeReply.HONOUR) ?: return@runBlocking
            try {
                if (backend.provider.resumesDownloads) return@runBlocking
                resumeDownload(backend)
                val ranged = backend.script.ranges.filterNotNull()
                assertTrue(ranged.isEmpty(), "a provider that resumes must declare resumesDownloads: it asked for $ranged")
            } finally {
                backend.provider.close()
            }
        }

    @Test
    fun `a declared resume continues at the staged offset`() =
        runBlocking<Unit> {
            val backend = newResumeBackend(RangeReply.HONOUR) ?: return@runBlocking
            try {
                if (!backend.provider.resumesDownloads) return@runBlocking
                resumeDownload(backend)
                val ranges = backend.script.ranges
                assertNull(ranges.first(), "the first request asks for the whole object: $ranges")
                val at = ranges.indexOfFirst { it != null }
                assertTrue(at > 0, "the retry after the broken body asks for a range: $ranges")
                val staged = assertNotNull(backend.script.stagedAtRequest[at], "a partial was staged before the ranged request")
                assertTrue(staged > 0L, "the broken body left bytes staged")
                assertEquals(staged, rangeFrom(ranges[at]!!), "the range starts at the bytes already staged: $ranges")
                assertEquals(at + 1, ranges.size, "the ranged answer completed the download: $ranges")
            } finally {
                backend.provider.close()
            }
        }

    @Test
    fun `a declared resume falls back to the whole body when the server ignores Range`() =
        runBlocking<Unit> {
            val backend = newResumeBackend(RangeReply.WHOLE_BODY) ?: return@runBlocking
            try {
                if (!backend.provider.resumesDownloads) return@runBlocking
                val destination = resumeDownload(backend)
                assertTrue(backend.script.ranges.any { it != null }, "the retry asked for a range: ${backend.script.ranges}")
                assertEquals(backend.expected.size.toLong(), Files.size(destination), "the 200 body replaced the prefix, not appended to it")
            } finally {
                backend.provider.close()
            }
        }

    @Test
    fun `a declared resume refuses a 206 whose Content-Range starts elsewhere`() =
        runBlocking<Unit> {
            val backend = newResumeBackend(RangeReply.WRONG_START) ?: return@runBlocking
            try {
                if (!backend.provider.resumesDownloads) return@runBlocking
                resumeDownload(backend)
                val ranges = backend.script.ranges
                val at = ranges.indexOfFirst { it != null }
                assertTrue(at > 0 && ranges.drop(at + 1).any { it == null }, "the mismatched range is asked for again without Range: $ranges")
            } finally {
                backend.provider.close()
            }
        }

    @Test
    fun `a declared resume refuses a 206 whose Content-Range ends short`() =
        runBlocking<Unit> {
            val backend = newResumeBackend(RangeReply.SHORT_END) ?: return@runBlocking
            try {
                if (!backend.provider.resumesDownloads) return@runBlocking
                resumeDownload(backend)
                val ranges = backend.script.ranges
                val at = ranges.indexOfFirst { it != null }
                assertTrue(at > 0 && ranges.drop(at + 1).any { it == null }, "the short range is asked for again without Range: $ranges")
            } finally {
                backend.provider.close()
            }
        }

    private fun assertUnsupported(
        result: CapabilityResult<*>,
        capability: Capability,
    ) {
        val unsupported = assertIs<CapabilityResult.Unsupported>(result, "an undeclared capability must answer Unsupported, not succeed")
        assertEquals(capability, unsupported.capability, "the Unsupported answer must name the capability it refuses")
    }
}
