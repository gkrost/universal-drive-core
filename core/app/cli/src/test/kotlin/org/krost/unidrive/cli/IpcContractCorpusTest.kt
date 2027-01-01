package org.krost.unidrive.cli

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.TrashItem
import org.krost.unidrive.TrashRestoreOutcome
import org.krost.unidrive.ViewKind
import org.krost.unidrive.ViewList
import org.krost.unidrive.ViewRef
import org.krost.unidrive.engine.ViewSpec
import org.krost.unidrive.hydration.CreateResult
import org.krost.unidrive.hydration.DehydrateResult
import org.krost.unidrive.hydration.DeleteSweepAuthorizations
import org.krost.unidrive.hydration.HydrateResult
import org.krost.unidrive.hydration.Hydration
import org.krost.unidrive.hydration.HydrationError
import org.krost.unidrive.hydration.HydrationEvent
import org.krost.unidrive.hydration.HydrationImpl
import org.krost.unidrive.hydration.ParentGoneFolder
import org.krost.unidrive.hydration.ParentGoneUploads
import org.krost.unidrive.hydration.HydrationIpcHandler
import org.krost.unidrive.hydration.LastSyncedResult
import org.krost.unidrive.hydration.LocateResult
import org.krost.unidrive.hydration.Located
import org.krost.unidrive.hydration.LocatedItem
import org.krost.unidrive.hydration.ListResult
import org.krost.unidrive.hydration.RefuseNameResult
import org.krost.unidrive.hydration.MatchesLocalResult
import org.krost.unidrive.hydration.MkdirResult
import org.krost.unidrive.hydration.OpenResult
import org.krost.unidrive.hydration.RenameResult
import org.krost.unidrive.hydration.RmdirResult
import org.krost.unidrive.hydration.StatResult
import org.krost.unidrive.hydration.UnlinkResult
import org.krost.unidrive.hydration.DropAttemptResult
import org.krost.unidrive.hydration.WriteAttemptReport
import org.krost.unidrive.hydration.ViewPageResult
import org.krost.unidrive.hydration.serialiseHydrationEvent
import org.krost.unidrive.ipc.DaemonStatusReply
import org.krost.unidrive.ipc.IpcWire
import org.krost.unidrive.ipc.LostEvent
import org.krost.unidrive.ipc.RefreshDoneEvent
import org.krost.unidrive.sync.EnumerateResult
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthClient
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.IpcProgressReporter
import org.krost.unidrive.sync.SafeguardTripped
import org.krost.unidrive.sync.ScopeGuardTripped
import org.krost.unidrive.sync.SyncRootChangedTripped
import org.krost.unidrive.sync.PresencePolicy
import org.krost.unidrive.telemetry.TransferDirection
import org.krost.unidrive.telemetry.TransferHistory
import org.krost.unidrive.telemetry.TransferResult
import java.net.UnixDomainSocketAddress
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/**
 * Golden NDJSON contract corpus for the daemon's IPC wire (issue: one
 * versioned, executable contract spine shared by the JVM daemon and the
 * Rust/C# co-clients instead of compatibility-by-inspection).
 *
 * Corpus layout: `src/test/resources/ipc-contract/<verb>.ndjson`, one file
 * per IPC verb the daemon registers. Each file holds canonical
 * request/response pairs as alternating NDJSON lines (odd line = request,
 * even line = response). Co-client repos vendor these files and replay them
 * against their own encoder/decoder.
 *
 * The daemon authenticates every connection first (docs/dev/specs/ipc-authentication.md); the
 * handshake itself and its refusal shapes are pinned by the session transcripts under
 * `ipc-contract/auth/` (one connection per file, request/reply pairs in order).
 * Lines the daemon writes on a connection without a request (no verb) live
 * in `ipc-contract/connection/<error token>.ndjson`, one line each: today
 * only `too_many_clients`, the line a connection over the cap reads before
 * the daemon closes it.
 *
 * Comparison is parse-and-compare (key-order-insensitive), never strcmp.
 * A small set of VOLATILE_FIELDS carry machine- or run-dependent values
 * (uuids, uptimes, local cache paths); for those the corpus value is
 * representative and the assertion pins presence + JSON type only.
 */
class IpcContractCorpusTest {
    // The non-hydration verbs DaemonRuntime registers inline (see the
    // server.registerHandler calls in DaemonRuntime.start). daemon.status is
    // listed first so its refresh_in_flight:false and idle-enumeration
    // expectations are checked before this test launches a refresh job or an
    // enumeration; daemon.pause is followed by daemon.resume before any verb a paused daemon would refuse;
    // daemon.shutdown is listed last because it stops the daemon the other verbs are replayed against.
    private val daemonVerbs =
        listOf(
            "daemon.status", "daemon.pause", "daemon.resume",
            // gkrost/unidrive-cli#860: before any enumeration, so the effect of the narrowing is the empty state's.
            "scope.get", "scope.set",
            // gkrost/universal-drive-core#1450: an empty state, so a pin matches nothing; before the vault lock.
            "hydration.pin", "hydration.unpin",
            // #968: the refusal shapes; the empty state has no row to set a time on. sessions/set-times.ndjson has the rest.
            "hydration.set_times",
            "metrics.query", "sync.subscribe", "refresh.run", "sync.enumerate",
            "history.list", "history.subscribe", "history.retry", "history.report", "ignore.explain", "share.create", "trash.restore", "trash.list", "trash.empty", "trash.purge",
            // #850: the corpus provider keeps no versions, so both answer unsupported. sessions/versions.ndjson has the rest.
            "versions.list", "versions.restore",
            // #1319: the corpus daemon reports no account quota, so quota.refresh answers what daemon.status gives it: no `quota`.
            "quota.refresh",
            // #1324: the log level per group (reset to the configured level at the end) and the diagnostics: a recording runs
            // until the daemon.shutdown below stops it; the test JVM runs without native memory tracking.
            "daemon.log_level", "daemon.diag",
            // auth.logout deletes the corpus daemon's (absent) credential files and is idempotent; it must
            // run before daemon.shutdown, which stops the daemon the other verbs are replayed against.
            "auth.logout",
            // The sign-in verbs (§4.11) against the corpus profile: refusals and a sign-in with fake credentials.
            "auth.begin", "auth.complete", "auth.login", "auth.check",
            // The vault verbs (issue#796): the corpus daemon runs unlocked, so vault.unlock answers
            // the param shapes and already_unlocked, and vault.lock locks it and stays locked —
            // nothing between vault.lock and daemon.shutdown reads the paused state. The
            // lock → status → unlock cycle is sessions/vault-lock.ndjson against its own daemon.
            // gkrost/unidrive-cli#861: the Internxt sign-in in the vault, between the unlock and the lock (a locked daemon answers
            // vault_locked): the param shapes, a wrong passphrase, a set, then a clear that removes it and one that finds nothing.
            "vault.unlock", "vault.internxt_password.set", "vault.internxt_password.clear", "vault.lock",
            // gkrost/unidrive-cli#798: policy off and no anchor, so only the param shapes and one issued nonce (the counter
            // seam's first) — the enroll corpus spends it for the wrong verb. sessions/presence-destructive.ndjson has the rest.
            "presence.challenge", "presence.enroll",
            "daemon.shutdown",
        )

    @Test
    fun corpus_covers_every_daemon_ipc_verb() {
        val dirUrl = checkNotNull(javaClass.getResource("/ipc-contract")) {
            "ipc-contract corpus directory missing from test resources"
        }
        val files = Files.list(Paths.get(dirUrl.toURI())).use { stream ->
            stream.map { it.fileName.toString() }.filter { it.endsWith(".ndjson") }.toList()
        }
        val expected = (HydrationIpcHandler.VERBS + daemonVerbs).map { "$it.ndjson" }.toSet()
        assertEquals(expected, files.toSet(), "one corpus fixture per registered IPC verb, no extras")

        // IPC authentication: every corpus verb has a verb class (the default deny cannot silently
        // swallow a real verb), and the class table names no verb outside the corpus, i.e. none the
        // daemon does not register.
        assertEquals(
            files.map { it.removeSuffix(".ndjson") }.toSet(),
            IpcAuth.VERB_CLASSES.keys,
            "verb classes (IpcAuth.VERB_CLASSES) must cover exactly the corpus verbs",
        )

        // Corpus self-consistency: every request line in <verb>.ndjson must
        // actually carry that verb.
        for (verb in HydrationIpcHandler.VERBS + daemonVerbs) {
            for ((request, _) in loadPairs(verb)) {
                val req = Json.parseToJsonElement(request)
                assertEquals(
                    JsonPrimitive(verb),
                    (req as JsonObject)["verb"],
                    "request line in $verb.ndjson names a different verb",
                )
            }
        }
    }

    @Test
    fun hydration_verb_replies_match_corpus() = runBlocking {
        // A fixed run part, so the write-handle ids the daemon issues are the ones the corpus spells; the sweep store
        // likewise pins its ids (deletes.sweep_begin answers sw-1, sw-2, ...) over its own scratch record file.
        val handler =
            HydrationIpcHandler(
                ScriptedHydration(),
                handleIdRun = "0123456789ab",
                sweeps = DeleteSweepAuthorizations(TestScratch.directory("ipc-contract-sweeps").resolve("deletes.sweep"), newSweepId = counterSweepIds()),
            )
        for (verb in HydrationIpcHandler.VERBS) {
            for ((request, expectedReply) in loadPairs(verb)) {
                val reply = handler.handle(connectionId = "conn-contract", jsonRequest = request)
                assertJsonMatches(
                    expected = Json.parseToJsonElement(expectedReply),
                    actual = Json.parseToJsonElement(reply),
                    at = "$verb reply",
                )
            }
        }
    }

    // gkrost/unidrive-cli#266: the verbs whose replies the typed model (:app:ipc-model) writes. Their lines must be the corpus
    // lines byte for byte, not only parse-equal: field order, omission and escaping are what a co-client's reader sees.
    private val typedHydrationVerbs =
        listOf(
            "hydration.mkdir", "hydration.stat", "hydration.locate", "hydration.list", "view.page", "hydration.rmdir", "hydration.last_synced",
            "hydration.matches_local", "hydration.hydrate", "hydration.cancel", "hydration.handle_status", "hydration.refuse_name",
            "hydration.subscribe", "uploads.parent_gone.resolve", "uploads.attempts", "uploads.attempts.drop",
        )

    private fun assertRepliesByteIdentical(verbs: List<String>) = runBlocking {
        val handler = HydrationIpcHandler(ScriptedHydration(), handleIdRun = "0123456789ab")
        for (verb in verbs) {
            for ((request, expectedReply) in loadPairs(verb)) {
                assertEquals(expectedReply, handler.handle(connectionId = "conn-contract", jsonRequest = request), "$verb reply to $request")
            }
        }
    }

    @Test
    fun typed_hydration_verb_replies_are_their_corpus_lines_byte_for_byte() = assertRepliesByteIdentical(typedHydrationVerbs)

    /**
     * gkrost/unidrive-cli#266: daemon.status's reply is the typed `DaemonStatusReply` (:app:ipc-model). Every
     * daemon.status reply the corpus pins — here and in the sessions, every variant the optional fragments cover
     * (trash, backups, views, delete_sweep, paused, locked) — must read into the typed reply and write back byte
     * for byte: field order, omission and escaping are what a co-client's reader sees. The live daemon's reply
     * itself carries run-dependent instants, so its bytes cannot be pinned; the handler emits the same class this
     * test pins. IpcAuth's minimal pre-auth answer (`auth_required`, no `contract_level`) is a different, still
     * hand-built shape and is pinned by the auth fixtures.
     */
    @Test
    fun daemon_status_replies_round_trip_byte_for_byte_through_the_typed_model() {
        val corpusDir = Paths.get(checkNotNull(javaClass.getResource("/ipc-contract")).toURI())
        val files = Files.walk(corpusDir).use { stream -> stream.filter { it.toString().endsWith(".ndjson") }.sorted().toList() }
        val replies = mutableListOf<Pair<String, String>>()
        for (file in files) {
            val lines = Files.readAllLines(file).filter { it.isNotBlank() }
            for (i in 0 until lines.lastIndex) {
                val verb = ((Json.parseToJsonElement(lines[i]) as? JsonObject)?.get("verb") as? JsonPrimitive)?.content
                if (verb == "daemon.status") replies += "${file.fileName}:${i + 2}" to lines[i + 1]
            }
        }
        assertEquals(37, replies.size, "every daemon.status request in the corpus pins its reply")
        val preAuth = replies.filter { "contract_level" !in it.second }
        assertEquals(2, preAuth.size, "the IpcAuth pre-auth minimal replies, a hand-built shape of their own: ${preAuth.map { it.first }}")
        // gkrost/unidrive-cli#1329: the locked start's shape (lockedDaemonStatusJson, no provider members) is hand-built too,
        // pinned by sessions/vault-locked-start.ndjson; it is no DaemonStatusReply.
        val lockedStart = replies.filter { "contract_level" in it.second && "\"provider\"" !in it.second }
        assertEquals(2, lockedStart.size, "the locked start's replies: ${lockedStart.map { it.first }}")
        for ((where, line) in replies - lockedStart.toSet()) {
            if ("contract_level" !in line) continue
            assertEquals(line, IpcWire.json.decodeFromString(DaemonStatusReply.serializer(), line).encode(), "round trip of $where")
        }
    }

    @Test
    fun daemon_verb_replies_match_corpus_over_live_socket() = runBlocking {
        val tempDir = TestScratch.directory("ipc-contract-test")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { StubProvider() },
            // archive#655: the corpus pins the no-account-quota shape (localfs-like) — a quota-bearing
            // provider's snapshot values are machine-dependent, so daemon.status here carries
            // no `quota` field; the quota-present shape is pinned in DaemonRuntimeTest.
            providerHasQuota = false,
            // issue#796: the corpus daemon has a vault (the verbs are registered, the capability
            // advertised), starting unlocked — the scripted attempt knows one passphrase.
        )
        // history.list's corpus is replayed against four rows with fixed ids and instants.
        // A clock near the rows keeps the retention (90 days) from taking the old rows away from under the corpus.
        runtime.openHistory = { profile, file ->
            TransferHistory.open(profile, file, clock = { 1_700_000_100_000L }).also { seedHistoryCorpus(file) }
        }
        // issue#796: the corpus daemon has a vault (the verbs are registered, the capability
        // advertised), starting unlocked — the scripted attempt knows one passphrase.
        // gkrost/unidrive-cli#861: its profile is an Internxt one, so the vault keeps its sign-in.
        runtime.vault = scriptedVault(internxtProfile = "contract_profile")
        // gkrost/unidrive-cli#860: scope.set persists the new set; the corpus daemon has no config.toml to write.
        runtime.scopeConfig = {}
        // gkrost/unidrive-cli#798: the nonces the corpus spells (policy off, the default).
        runtime.presence = PresenceSettings(nonces = counterNonces())
        // The sign-in verbs (§4.11) sign an Internxt-typed profile in; the library sign-in is a fake that knows one
        // password, one bad two-factor code and one other user (no network, no real account).
        runtime.signInTarget = ProfileTarget("contract_profile", "internxt", tempDir)
        val realLogin = LifecycleHooks.internxtLogin
        LifecycleHooks.internxtLogin = { _, email, password, totp ->
            when {
                password != "fake-password" -> throw org.krost.unidrive.internxt.BadCredentialsException("rejected")
                totp == "000000" -> throw org.krost.unidrive.internxt.TfaInvalidException("rejected")
                // Another user than the one the profile's state belongs to (AccountOwner): refused before storing.
                email == "other@example.test" -> throw org.krost.unidrive.AccountChangedException()
                else ->
                    org.krost.unidrive.internxt.model.InternxtCredentials(
                        jwt = "fake-jwt", mnemonic = "fake-mnemonic", rootFolderId = "r", email = email, bridgeUser = email, bridgeUserId = "u", bucket = "b",
                    )
            }
        }
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)

            for (verb in daemonVerbs) {
                for ((request, expectedReply) in loadPairs(verb)) {
                    // Fresh connection per exchange: subscribe-style verbs turn
                    // the connection into an event stream after the reply, so a
                    // shared connection would leak pushed events into the next
                    // verb's reply read. Each one authenticates first (the daemon
                    // writes its tokens next to the lock).
                    val channel = IpcAuthClient.connect(IpcEndpoint(socketPath, tempDir, "contract_profile"), IpcAuth.Scope.FULL)
                    try {
                        channel.configureBlocking(false)
                        channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                        val reply = readFirstLine(channel, timeoutMs = 5_000)
                        assertJsonMatches(
                            expected = Json.parseToJsonElement(expectedReply),
                            actual = Json.parseToJsonElement(reply),
                            at = "$verb reply",
                        )
                    } finally {
                        channel.close()
                    }
                }
            }
        } finally {
            runtime.close()
            daemonJob.join()
            LifecycleHooks.internxtLogin = realLogin
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `sessions/vault-lock.ndjson`: request/reply pairs replayed in order on ONE connection against a live
     * mount daemon with a vault (issue#796): the `vault.lock` that drops the data and pauses the dependents,
     * the status that shows `locked` and the `vault_locked` pause, the refused wrong passphrase, the unlock
     * that resumes them, the status without either. `events/vault-locked.ndjson` and `events/resumed.ndjson`
     * are the lines the same lock and unlock push to a subscriber.
     */
    @Test
    fun vault_lock_session_matches_corpus_over_live_socket() = runBlocking {
        val pairs = loadSession("vault-lock")
        val expectedLockedEvent = loadEventLine("vault-locked")
        val expectedResumedEvent = loadEventLine("resumed")
        val tempDir = TestScratch.directory("ipc-contract-vault-lock")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { StubProvider() },
            providerHasQuota = false,
        )
        runtime.vault = scriptedVault()
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val endpoint = IpcEndpoint(socketPath, tempDir, "contract_profile")
            val subscriber = IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL)
            val session = IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL)
            try {
                subscriber.configureBlocking(false)
                session.configureBlocking(false)
                subscriber.write(ByteBuffer.wrap(("""{"verb":"sync.subscribe"}""" + "\n").toByteArray()))
                readFirstLine(subscriber, timeoutMs = 5_000)
                // sync.subscribe registers after its reply; a request on the same connection comes after that.
                subscriber.write(ByteBuffer.wrap(("""{"verb":"daemon.status"}""" + "\n").toByteArray()))
                readFirstLine(subscriber, timeoutMs = 5_000)

                for ((request, expectedReply) in pairs) {
                    session.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                    val reply = readFirstLine(session, timeoutMs = 5_000)
                    assertJsonMatches(
                        expected = Json.parseToJsonElement(expectedReply),
                        actual = Json.parseToJsonElement(reply),
                        at = "vault-lock: reply to $request",
                    )
                    val verb = ((Json.parseToJsonElement(request) as JsonObject)["verb"] as JsonPrimitive).content
                    if (verb == "vault.lock" && expectedReply.contains("\"ok\":true")) {
                        assertJsonMatches(
                            expected = Json.parseToJsonElement(expectedLockedEvent),
                            actual = Json.parseToJsonElement(readFirstLine(subscriber, timeoutMs = 5_000)),
                            at = "vault-locked event",
                        )
                    }
                    if (verb == "vault.unlock" && expectedReply.contains("\"ok\":true")) {
                        assertJsonMatches(
                            expected = Json.parseToJsonElement(expectedResumedEvent),
                            actual = Json.parseToJsonElement(readFirstLine(subscriber, timeoutMs = 5_000)),
                            at = "resumed event",
                        )
                    }
                }
            } finally {
                subscriber.close()
                session.close()
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `sessions/vault-locked-start.ndjson` (gkrost/unidrive-cli#1329): request/reply pairs on ONE full-scope connection against a
     * mount daemon that started locked. The locked daemon.status shape; `vault_locked` for a hydration, a sync, an auth and the
     * refresh verb (every documented verb outside the locked phase answers it); `unknown_verb` for a name that is no documented
     * verb; a wrong passphrase refused, after which the daemon is still locked and its status counts only the locked verbs.
     */
    @Test
    fun vault_locked_start_session_matches_corpus_over_live_socket() = runBlocking {
        val pairs = loadSession("vault-locked-start")
        val tempDir = TestScratch.directory("ipc-contract-vault-locked-start")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { StubProvider() },
            providerHasQuota = false,
        )
        runtime.vault = DaemonVault(
            gate = VaultGate.lockedStart("no answering source"),
            unlockAttempt = { pass ->
                if (pass.contentEquals(CORPUS_VAULT_PASSPHRASE.toCharArray())) VaultUnlockOutcome.Ok(emptyMap()) else VaultUnlockOutcome.BadPassphrase
            },
            dropData = {},
        )
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val channel = IpcAuthClient.connect(IpcEndpoint(socketPath, tempDir, "contract_profile"), IpcAuth.Scope.FULL)
            try {
                channel.configureBlocking(false)
                for ((request, expectedReply) in pairs) {
                    channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                    assertJsonMatches(
                        expected = Json.parseToJsonElement(expectedReply),
                        actual = Json.parseToJsonElement(readFirstLine(channel, timeoutMs = 5_000)),
                        at = "vault-locked-start: reply to $request",
                    )
                }
            } finally {
                channel.close()
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `sessions/presence-destructive.ndjson` (gkrost/unidrive-cli#798): request/reply pairs replayed in order on ONE
     * connection against a live mount daemon with `require_presence = "destructive"` and a vault. The refused first
     * enrollments (no passphrase, a wrong one), the enrollment, the status that lists `user-presence:v1`, the guarded
     * `auth.logout` without a proof, with a changed param, with a valid proof, replayed, for another verb and expired,
     * then a rotation refused without a proof under the current anchor and done with one, after which only the new key's
     * proofs pass. The public keys and signatures are fixed (PKCS#1 v1.5 is deterministic, the nonces are the counter
     * seam's); the replay lets the nonce expire (the clock moves past its TTL) before a request whose pinned reply is
     * `presence_expired`.
     */
    @Test
    fun presence_destructive_session_matches_corpus_over_live_socket() = replayPresenceSession("presence-destructive", "ipc-contract-presence") { StubProvider() }

    /**
     * `sessions/presence-trash-empty.ndjson`: the guarded `trash.empty` over the socket under `require_presence =
     * "destructive"` (presence-destructive-verbs-design.md section 5): refused without a proof, the enrollment, refused with a
     * proof for another target, served with a proof bound to its `expected_count`, and the replay of that proof refused.
     */
    @Test
    fun presence_trash_empty_session_matches_corpus_over_live_socket() =
        replayPresenceSession("presence-trash-empty", "ipc-contract-presence-trash-empty") {
            StubProvider(trashItems = listOf(TrashItem("t1", false, "a.txt"), TrashItem("t2", true, "Old")))
        }

    /**
     * `sessions/presence-trash-purge.ndjson`: the guarded `trash.purge` over the socket under `require_presence =
     * "destructive"`: refused without a proof, the enrollment, refused with a proof for another target and with one over
     * other ids, served with a proof bound to its `ids` array (the target and params hash the CLI's by-id purge signs), and
     * the replay of that proof refused.
     */
    @Test
    fun presence_trash_purge_session_matches_corpus_over_live_socket() =
        replayPresenceSession("presence-trash-purge", "ipc-contract-presence-trash-purge") {
            StubProvider(trashItems = listOf(TrashItem("t1", false, "a.txt"), TrashItem("t2", true, "Old")))
        }

    // A presence session on ONE connection against a live mount daemon under require_presence = "destructive" with the
    // corpus vault and the counter nonces; the clock moves past the nonce TTL before a request whose pinned reply is
    // presence_expired.
    private fun replayPresenceSession(
        session: String,
        scratch: String,
        provider: () -> StubProvider,
    ) = runBlocking {
        val pairs = loadSession(session)
        val tempDir = TestScratch.directory(scratch)
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { provider() },
            providerHasQuota = false,
        )
        runtime.vault = scriptedVault()
        runtime.scopeConfig = {}
        var nowMs = 1_700_000_000_000L
        runtime.presence = PresenceSettings(PresencePolicy.DESTRUCTIVE, counterNonces(), { nowMs * 1_000_000 })
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val channel = IpcAuthClient.connect(IpcEndpoint(socketPath, tempDir, "contract_profile"), IpcAuth.Scope.FULL)
            try {
                channel.configureBlocking(false)
                for ((request, expectedReply) in pairs) {
                    if (expectedReply.contains("\"presence_expired\"")) nowMs += org.krost.unidrive.sync.PresenceProofs.NONCE_TTL_MS + 1
                    channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                    assertJsonMatches(
                        expected = Json.parseToJsonElement(expectedReply),
                        actual = Json.parseToJsonElement(readFirstLine(channel, timeoutMs = 5_000)),
                        at = "$session: reply to ${request.take(120)}",
                    )
                }
            } finally {
                channel.close()
            }
            assertTrue(Files.exists(tempDir.resolve(org.krost.unidrive.sync.PresenceProofs.ANCHOR_FILE)), "the anchor is beside the IPC tokens")
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /** gkrost/unidrive-cli#798: nonce i is 32 bytes with the big-endian int i at the start, as the corpus spells them. */
    private fun counterNonces(): () -> ByteArray {
        var counter = 0
        return { ByteArray(32).also { ByteBuffer.wrap(it).putInt(++counter) } }
    }

    /** gkrost/unidrive-cli#798: the sweep ids the corpus spells (sw-1, sw-2, ...), in the order the store issues them. */
    private fun counterSweepIds(): () -> String {
        var counter = 0
        return { "sw-${++counter}" }
    }

    /**
     * `sessions/presence-delete-sweep.ndjson` (gkrost/unidrive-cli#798): the held-delete sweep token on a live mount
     * daemon with `require_presence = "destructive"` and a vault, replayed in order on ONE connection. An ordinary
     * delete runs unguarded; a delete marked `sweep_total` without a `sweep_id` is refused `sweep_required`; the
     * guarded `deletes.sweep_begin` is refused without a proof, enrolls (the passphrase co-factor), then runs with one;
     * the sealed list makes a marked delete with the begin's `sweep_id` run (the redundant mark ignored), a spent item
     * answer `spent:true` without deleting again, and a delete with other flags or an unlisted path refuse; a delete the
     * engine refused (`/sweep/b.txt` is a folder, `path_is_folder`) leaves its item owed, so the retry with the same
     * `sweep_id` runs it again instead of answering `spent:true` (gkrost/unidrive-cli#1330); after a
     * `deletes.sweep_cancel` the sweep's deletes are `sweep_unknown`. The begin's `sweep_id` is the run's: the
     * transcript's `SWEEP-ID` stands in for it from the begin's reply on.
     */
    @Test
    fun presence_delete_sweep_session_matches_corpus_over_live_socket() = runBlocking {
        val pairs = loadSession("presence-delete-sweep")
        val tempDir = TestScratch.directory("ipc-contract-delete-sweep-token")
        val socketPath = tempDir.resolve("daemon.sock")
        seedSweepRows(tempDir.resolve("state.db"), folderAtB = true)
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { StubProvider(deletesLand = true) },
            providerHasQuota = false,
        )
        runtime.vault = scriptedVault()
        runtime.scopeConfig = {}
        runtime.presence = PresenceSettings(PresencePolicy.DESTRUCTIVE, counterNonces())
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val session = IpcAuthClient.connect(IpcEndpoint(socketPath, tempDir, "contract_profile"), IpcAuth.Scope.FULL)
            try {
                session.configureBlocking(false)
                var sweepId: String? = null
                for ((request, expectedReply) in pairs) {
                    val id = sweepId
                    val req = if (id != null) request.replace("SWEEP-ID", id) else request
                    session.write(ByteBuffer.wrap((req + "\n").toByteArray()))
                    val reply = readFirstLine(session, timeoutMs = 5_000)
                    // The begin's reply names the run's sweep_id: the transcript's SWEEP-ID stands in for it from here on.
                    if (sweepId == null && "sweep_id" in expectedReply) {
                        sweepId = ((Json.parseToJsonElement(reply) as JsonObject)["sweep_id"] as JsonPrimitive).content
                    }
                    val expected = expectedReply.replace("SWEEP-ID", sweepId ?: "SWEEP-ID")
                    assertJsonMatches(
                        expected = Json.parseToJsonElement(expected),
                        actual = Json.parseToJsonElement(reply),
                        at = "presence-delete-sweep: reply to ${req.take(120)}",
                    )
                }
            } finally {
                session.close()
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `sessions/pause-cycle.ndjson`: request/reply pairs replayed in order on ONE connection against a live
     * mount daemon (archive#778): a pause, the status that shows it, a refused reason, the resume, the status without
     * it. `events/paused.ndjson` and `events/resumed.ndjson` are the lines the same pause and resume push to a
     * subscriber, one line each.
     */
    @Test
    fun pause_session_and_events_match_corpus_over_live_socket() = replayPauseSession("pause-cycle", pausedEvent = "paused")

    /**
     * `sessions/pause-timed.ndjson`: a pause with `until_ms`, its two refusals, the status that shows the end instant and
     * the resume. The instant in the transcript is far in the future (the daemon is live), so it is pinned exactly.
     */
    @Test
    fun timed_pause_session_and_events_match_corpus_over_live_socket() = replayPauseSession("pause-timed", pausedEvent = "paused-timed")

    /**
     * The line pushed when a timed pause runs out cannot be waited for on a live socket; `events/resumed-timeout.ndjson`
     * is pinned against the serialiser both streams share, next to the other pause lines.
     */
    @Test
    fun pause_event_lines_match_the_serialiser() {
        fun same(
            fixture: String,
            event: HydrationEvent,
        ) = assertJsonMatches(
            expected = Json.parseToJsonElement(loadEventLine(fixture)),
            actual = Json.parseToJsonElement(serialiseHydrationEvent(event)),
            at = "events/$fixture",
        )
        same("paused", HydrationEvent.Paused("metered", 1_700_000_000_000L, true))
        same("paused-timed", HydrationEvent.Paused("user", 1_700_000_000_000L, false, untilMs = 4_102_444_800_000L))
        same("resumed", HydrationEvent.Resumed())
        same("resumed-timeout", HydrationEvent.Resumed(HydrationEvent.Resumed.TIMEOUT))
    }

    private fun replayPauseSession(
        sessionName: String,
        pausedEvent: String,
    ) = runBlocking {
        val pairs = loadSession(sessionName)
        val expectedPaused = loadEventLine(pausedEvent)
        val expectedResumed = loadEventLine("resumed")
        val tempDir = TestScratch.directory("ipc-contract-pause-test")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { StubProvider() },
            providerHasQuota = false,
        )
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val endpoint = IpcEndpoint(socketPath, tempDir, "contract_profile")
            val subscriber = IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL)
            val session = IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL)
            try {
                subscriber.configureBlocking(false)
                session.configureBlocking(false)
                subscriber.write(ByteBuffer.wrap(("""{"verb":"sync.subscribe"}""" + "\n").toByteArray()))
                readFirstLine(subscriber, timeoutMs = 5_000)
                // sync.subscribe registers after its reply; a request on the same connection comes after that.
                subscriber.write(ByteBuffer.wrap(("""{"verb":"daemon.status"}""" + "\n").toByteArray()))
                readFirstLine(subscriber, timeoutMs = 5_000)

                for ((request, expectedReply) in pairs) {
                    session.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                    assertJsonMatches(
                        expected = Json.parseToJsonElement(expectedReply),
                        actual = Json.parseToJsonElement(readFirstLine(session, timeoutMs = 5_000)),
                        at = "$sessionName: reply to $request",
                    )
                    val verb = ((Json.parseToJsonElement(request) as JsonObject)["verb"] as JsonPrimitive).content
                    val accepted = expectedReply.contains("\"ok\":true")
                    if (verb == "daemon.pause" && accepted) {
                        assertJsonMatches(
                            expected = Json.parseToJsonElement(expectedPaused),
                            actual = Json.parseToJsonElement(readFirstLine(subscriber, timeoutMs = 5_000)),
                            at = "paused event",
                        )
                    }
                    if (verb == "daemon.resume" && accepted) {
                        assertJsonMatches(
                            expected = Json.parseToJsonElement(expectedResumed),
                            actual = Json.parseToJsonElement(readFirstLine(subscriber, timeoutMs = 5_000)),
                            at = "resumed event",
                        )
                    }
                }
            } finally {
                subscriber.close()
                session.close()
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `sessions/trash-status.ndjson` and `sessions/trash-status-renamed.ndjson`: the `trash` object of `daemon.status`
     * (docs/dev/specs/unidrive-daemon-design.md section 4.3), present only once a listing has placed an item in the
     * provider's trash. Each transcript is a `sync.enumerate` and the `daemon.status` that follows it, replayed against a
     * live mount daemon whose provider lists one trashed item. In the second one a live top-level folder already has the
     * default name, so the root takes `Papierkorb (2)` while `configured_name` stays what the profile asks for.
     * The status is asked until the enumeration has landed; run-dependent instants stand in as in the history event.
     * `sessions/backups-status*.ndjson` are the same for the `backups` object, on a daemon that shows the backups and whose
     * provider declares them and lists one backup device with one file (and a live `Backups` folder in the second).
     */
    @Test
    fun daemon_status_with_a_trash_matches_corpus_over_live_socket() {
        val trashed = CloudItem("t1", "a.txt", "/Old/a.txt", 1, false, null, null, null, null, trashed = true)
        replayTrashStatus("trash-status", listOf(trashed))
        replayTrashStatus(
            "trash-status-renamed",
            listOf(CloudItem("live-pk", "Papierkorb", "/Papierkorb", 0, true, null, null, null, null), trashed),
        )
        val device = listOf(BACKUP_DEVICE, BACKUP_FILE)
        replayTrashStatus("backups-status", device, section = "backups")
        replayTrashStatus("backups-status-renamed", listOf(CloudItem("live-b", "Backups", "/Backups", 0, true, null, null, null, null)) + device, "backups")
    }

    // [section]: the object of daemon.status the enumeration must have placed (`trash`, or `backups`, which the daemon then
    // shows and the stub provider declares).
    private fun replayTrashStatus(
        session: String,
        listing: List<CloudItem>,
        section: String = "trash",
    ) = runBlocking {
        val pairs = loadSession(session)
        assertEquals(2, pairs.size, "$session: one enumerate and one status")
        val tempDir = TestScratch.directory("ipc-contract-trash-status")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { StubProvider(listing, backups = section == "backups") },
            providerHasQuota = false,
            showBackups = section == "backups",
        )
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val endpoint = IpcEndpoint(socketPath, tempDir, "contract_profile")

            suspend fun ask(request: String): String {
                val channel = IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL)
                try {
                    channel.configureBlocking(false)
                    channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                    return readFirstLine(channel, timeoutMs = 5_000)
                } finally {
                    channel.close()
                }
            }

            val (enumerate, enumerated) = pairs[0]
            assertJsonMatches(Json.parseToJsonElement(enumerated), Json.parseToJsonElement(ask(enumerate)), "$session: reply to $enumerate")

            val (statusRequest, expectedStatus) = pairs[1]
            val expected = Json.parseToJsonElement(expectedStatus) as JsonObject
            // The enumeration runs after its reply: ask until it has landed (idle, a success instant, the folder placed), and
            // until `uploads` is a reading taken after it: that reading is cached (UPLOAD_SNAPSHOT_TTL_MS), so one taken before
            // the enumeration saved its rows reports cloud_only 0 (the red main CI of 2026-11-23).
            fun JsonObject.section(key: String): JsonObject = getValue(key) as JsonObject
            fun JsonObject.millis(key: String): Long? = (this[key] as? JsonPrimitive)?.takeUnless { it is JsonNull }?.content?.toLongOrNull()
            fun landed(reply: JsonObject): Boolean {
                if (section !in reply) return false
                val enumeration = reply.section("enumeration")
                val succeededAt = enumeration.millis("last_success_at_ms") ?: return false
                val uploadsAsOf = (reply["uploads"] as? JsonObject)?.millis("as_of_ms") ?: return false
                return (enumeration["state"] as? JsonPrimitive)?.content == "idle" &&
                    uploadsAsOf > succeededAt &&
                    reply.section("provider_health")["last_contact_ms"].let { it != null && it !is JsonNull }
            }
            val deadline = System.currentTimeMillis() + 10_000
            var reply: JsonObject
            do {
                reply = Json.parseToJsonElement(ask(statusRequest)) as JsonObject
                if (landed(reply)) break
                delay(50)
            } while (System.currentTimeMillis() < deadline)
            assertTrue(landed(reply), "$session: the enumeration did not land within 10 s; last status: $reply")

            // The instants of the run: each must be a number, and the transcript's value stands in for it.
            val instants = mapOf("enumeration" to listOf("started_at_ms", "last_success_at_ms"), "provider_health" to listOf("last_contact_ms"))
            val comparable =
                JsonObject(
                    reply + instants.mapValues { (section, keys) ->
                        for (key in keys) {
                            val value = reply.section(section).getValue(key)
                            assertTrue(value is JsonPrimitive && !value.isString && value !is JsonNull, "$section.$key is a number, got $value")
                        }
                        JsonObject(reply.section(section) + keys.associateWith { expected.section(section).getValue(it) })
                    },
                )
            assertJsonMatches(expected, comparable, "$session: reply to $statusRequest")
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `sessions/delete-sweep.ndjson` (gkrost/unidrive-cli#851): the `delete_sweep` object of `daemon.status`, present
     * only while a released hold's sweep is under way. The transcript is a marked unlink, the status that shows the
     * sweep (total 3, remaining 2: the delete that landed is off the count), two more marked unlinks and the status
     * whose `delete_sweep` is gone (remaining 0), replayed against a live mount daemon whose provider lets the deletes
     * land. `sweep_id` and `started_at_ms` are the run's: each must be there with its JSON type, and the transcript's
     * value stands in for it, like the trash session's run instants.
     */
    @Test
    fun delete_sweep_session_matches_corpus_over_live_socket() = runBlocking {
        val pairs = loadSession("delete-sweep")
        assertEquals(5, pairs.size, "delete-sweep: three marked unlinks and two statuses")
        val tempDir = TestScratch.directory("ipc-contract-delete-sweep")
        val socketPath = tempDir.resolve("daemon.sock")
        seedSweepRows(tempDir.resolve("state.db"))
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { StubProvider(deletesLand = true) },
            providerHasQuota = false,
        )
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val endpoint = IpcEndpoint(socketPath, tempDir, "contract_profile")

            suspend fun ask(request: String): String {
                val channel = IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL)
                try {
                    channel.configureBlocking(false)
                    channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                    return readFirstLine(channel, timeoutMs = 5_000)
                } finally {
                    channel.close()
                }
            }

            for ((request, expectedReply) in pairs) {
                val reply = Json.parseToJsonElement(ask(request)) as JsonObject
                val expected = Json.parseToJsonElement(expectedReply) as JsonObject
                val sweep = reply["delete_sweep"] as? JsonObject
                val comparable =
                    if (sweep != null) {
                        val expectedSweep = expected.getValue("delete_sweep") as JsonObject
                        val stoodIn =
                            listOf("sweep_id", "started_at_ms").associateWith { key ->
                                val value = sweep.getValue(key)
                                assertTrue(
                                    value is JsonPrimitive && (key == "sweep_id" || !value.isString),
                                    "delete_sweep.$key is a primitive (a number for started_at_ms), got $value",
                                )
                                expectedSweep.getValue(key)
                            }
                        JsonObject(reply + ("delete_sweep" to JsonObject(sweep + stoodIn)))
                    } else {
                        reply
                    }
                assertJsonMatches(expected, comparable, "delete-sweep: reply to $request")
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * The three rows the delete-sweep session is written against; remote rows whose delete the stub lets land.
     * [folderAtB] makes `/sweep/b.txt` a folder, so the presence session's approved unlink of it is refused (gkrost/unidrive-cli#1330).
     */
    private fun seedSweepRows(dbPath: Path, folderAtB: Boolean = false) {
        fun row(path: String, id: String, isFolder: Boolean = false) =
            SyncEntry(
                path = path, remoteId = id, remoteHash = "etag-$id", remoteSize = 5,
                remoteModified = Instant.ofEpochMilli(FIXED_REMOTE_MS), localMtime = null, localSize = null,
                isFolder = isFolder, isPinned = false, isHydrated = false, lastSynced = Instant.ofEpochMilli(FIXED_MTIME_MS),
            )
        val db = StateDatabase(dbPath)
        db.initialize()
        try {
            db.upsertEntry(row("/sweep/a.txt", "rid-sweep-a"))
            db.upsertEntry(row("/sweep/b.txt", "rid-sweep-b", isFolder = folderAtB))
            db.upsertEntry(row("/sweep/c.txt", "rid-sweep-c"))
        } finally {
            db.close()
        }
    }

    /**
     * `sessions/trash-restore.ndjson` (gkrost/unidrive-cli#664): the `trash.restore` verb on a live mount daemon whose provider
     * restores from its trash: `daemon.status` lists the `trash.restore` capability, a restore answers the path, a second one
     * of the same id finds it no longer in the trash, an item whose folder is trashed is refused parent_gone and a taken name
     * name_taken, and a restore the provider's own code fails answers provider_error with its text in `message`
     * (gkrost/unidrive-cli#1332). The refusal shapes of a provider without the capability are `trash.restore.ndjson`.
     */
    @Test
    fun trash_restore_session_matches_corpus_over_live_socket() = runBlocking {
        val trash =
            listOf(
                TrashItem("t1", false, "a.txt", originalParentId = "old", originalParentLive = true),
                TrashItem("t2", false, "b.txt", originalParentId = "gone", originalParentLive = false),
                TrashItem("t3", false, "taken", originalParentId = "old", originalParentLive = true),
                TrashItem("t4", false, "broken", originalParentId = "old", originalParentLive = true),
            )
        replayOneConnectionSession("trash-restore", "ipc-contract-trash-restore") { StubProvider(trashItems = trash) }
    }

    /**
     * `sessions/versions.ndjson` (#850): `versions.list` and `versions.restore` on a live mount daemon whose provider keeps
     * versions: `daemon.status` lists both capabilities, a list answers the versions with null for what the provider does not
     * report, a restore answers restored with the path, and the refusals name why nothing changed. A provider without versions
     * is `versions.list.ndjson` and `versions.restore.ndjson`.
     */
    @Test
    fun versions_session_matches_corpus_over_live_socket() = runBlocking {
        replayOneConnectionSession("versions", "ipc-contract-versions") { StubProvider().also { it.versioned = true } }
    }

    /**
     * `sessions/trash-list.ndjson` (gkrost/unidrive-cli#664): the `trash.list` verb on a live mount daemon whose provider lists its
     * own trash: `daemon.status` lists the `trash.list` capability, a prefix lists the items trashed from that folder or below
     * (by path segment) one page at a time, a restore takes an item out of the next listing, and a malformed request is refused
     * before the trash is read. The refusal shapes of a provider without a trash are `trash.list.ndjson`.
     */
    @Test
    fun trash_list_session_matches_corpus_over_live_socket() = runBlocking {
        val trash =
            listOf(
                TrashItem("t1", false, "a.txt", 5L, 1_700_000_000_000L, "old", true, "/Old/a.txt"),
                TrashItem("t2", false, "b.txt", 7L, 1_700_000_000_000L, "sub", true, "/Old/sub/b.txt"),
                TrashItem("t3", false, "taken", null, 1_700_000_000_000L, "old", true, "/Old/taken"),
                TrashItem("t4", false, "c.txt", 1L, 1_700_000_000_000L, "other", true, "/Other/c.txt"),
            )
        replayOneConnectionSession("trash-list", "ipc-contract-trash-list") { StubProvider(trashItems = trash) }
    }

    /**
     * `sessions/trash-empty.ndjson` (presence-destructive-verbs-design.md section 3.2): the `trash.empty` verb on a live mount
     * daemon (require_presence off, so no proof is asked) whose provider has a trash of its own: `daemon.status` lists the
     * `trash.empty` capability, a malformed `expected_count` or `expected_bytes` is refused, a count or byte sum the trash does
     * not hold is `trash_changed` with what it holds and deletes nothing, the matching values empty it, and a second empty finds it empty. The
     * refusal shapes of a provider without a trash are `trash.empty.ndjson`.
     */
    @Test
    fun trash_empty_session_matches_corpus_over_live_socket() = runBlocking {
        val trash =
            listOf(
                TrashItem("t1", false, "a.txt", 5L),
                TrashItem("t2", true, "Old"),
            )
        replayOneConnectionSession("trash-empty", "ipc-contract-trash-empty") { StubProvider(trashItems = trash) }
    }

    /**
     * `sessions/trash-purge.ndjson`: the `trash.purge` verb on a live mount daemon whose provider purges selected items of
     * its trash: `daemon.status` lists the `trash.purge` capability, malformed `ids` are refused, a request naming an id the
     * trash does not hold is `not_in_trash` with that id and purges nothing (the next purge of the known id still finds it),
     * a purge answers the count and `skipped` 0, a second purge of the same id finds it gone, and a purge of two items one
     * of which the provider finds restored when it looks again answers count 1 and skipped 1. The refusal shapes of a
     * provider without a trash are `trash.purge.ndjson`.
     */
    @Test
    fun trash_purge_session_matches_corpus_over_live_socket() = runBlocking {
        val trash =
            listOf(
                TrashItem("t1", false, "a.txt"),
                TrashItem("t2", true, "Old"),
                TrashItem("t3", false, "restored"),
            )
        replayOneConnectionSession("trash-purge", "ipc-contract-trash-purge") { StubProvider(trashItems = trash) }
    }

    /**
     * `sessions/request-refusals.ndjson` (gkrost/unidrive-cli#1332): the request-level refusals on a live mount daemon, on one
     * authenticated connection that stays open after each: `unknown_verb` for a name the daemon does not register,
     * `missing_verb` for a request without one.
     */
    @Test
    fun request_refusal_session_matches_corpus_over_live_socket() = runBlocking {
        replayOneConnectionSession("request-refusals", "ipc-contract-request-refusals") { StubProvider() }
    }

    /**
     * `sessions/delete-sweep-refusals.ndjson` and `sessions/delete-sweep-store-failed.ndjson` (gkrost/unidrive-cli#1332): the
     * held-delete sweep's refusals the verb fixtures cannot reach. A delete that names a sweep whose list has not fully
     * arrived is `sweep_not_sealed`; a page that completes the count with a list whose hash is not the begin's is
     * `sweep_mismatch` and drops the sweep (its id is then `sweep_unknown`); a begin whose record cannot be written is
     * `sweep_store_failed` (the record's place is taken by a folder). `sessions/delete-sweep-not-landed.ndjson`
     * (gkrost/unidrive-cli#1356): a swept delete the provider failed keeps its item spent, and its retry is refused
     * `sweep_item_not_landed` instead of answering `spent:true`.
     */
    @Test
    fun delete_sweep_refusal_sessions_match_corpus() = runBlocking {
        val dir = TestScratch.directory("ipc-contract-sweep-refusals")
        val blocked = dir.resolve("blocked.sweep").also { Files.createDirectories(it.resolve("in-the-way")) }
        val sessions =
            listOf(
                "delete-sweep-refusals" to dir.resolve("deletes.sweep"),
                "delete-sweep-store-failed" to blocked,
                "delete-sweep-not-landed" to dir.resolve("not-landed.sweep"),
            )
        for ((session, store) in sessions) {
            val handler = HydrationIpcHandler(ScriptedHydration(), handleIdRun = "0123456789ab", sweeps = DeleteSweepAuthorizations(store, newSweepId = counterSweepIds()))
            for ((request, expectedReply) in loadSession(session)) {
                assertEquals(expectedReply, handler.handle(connectionId = "conn-contract", jsonRequest = request), "$session: reply to $request")
            }
        }
    }

    /**
     * `sessions/quota-refresh.ndjson` (#1319): `quota.refresh` on a live mount daemon whose provider reports an account quota,
     * on a fixed clock: the first read fetches (`from_cache` false), a second one inside the 30 s floor answers the snapshot
     * (`from_cache` true), and `daemon.status` then serves that snapshot as `quota` and lists the `quota.refresh:v1`
     * capability. `sessions/quota-refresh-error.ndjson`: a provider whose quota fetch fails answers the cached values (none
     * yet: null, never zero) flagged stale with the error named, `from_cache` true. The shape for a provider without an
     * account quota is `quota.refresh.ndjson`.
     */
    @Test
    fun quota_refresh_session_matches_corpus_over_live_socket() = runBlocking {
        replayOneConnectionSession("quota-refresh", "ipc-contract-quota-refresh", quota = true) {
            StubProvider(quotaAnswer = { QuotaInfo(total = 1_000_000L, used = 432_000L, remaining = 568_000L) })
        }
    }

    @Test
    fun quota_refresh_error_session_matches_corpus_over_live_socket() = runBlocking {
        replayOneConnectionSession("quota-refresh-error", "ipc-contract-quota-refresh-error", quota = true) {
            StubProvider(quotaAnswer = { throw org.krost.unidrive.ProviderException("the stub's quota endpoint failed") })
        }
    }

    /**
     * `sessions/set-times.ndjson` (#968): `hydration.set_times` on a live mount daemon whose provider changes a time in place:
     * `daemon.status` lists the `hydration.set_times` capability at contract level 39, a file's time reaches the provider and
     * the row holds it (the same time again answers at once), a folder is refused, a file the provider
     * cannot change in place answers `unsupported` and one the cloud holds in another version `conflict`. The refusal shapes
     * on an empty state are `hydration.set_times.ndjson`.
     */
    @Test
    fun set_times_session_matches_corpus_over_live_socket() = runBlocking {
        fun row(path: String, folder: Boolean = false) =
            SyncEntry(
                path = path, remoteId = "rid-${path.substringAfterLast('/')}", remoteHash = if (folder) null else "h-a", remoteSize = if (folder) 0 else 5,
                remoteModified = Instant.ofEpochMilli(FIXED_REMOTE_MS), localMtime = null, localSize = null, isFolder = folder, isPinned = false,
                isHydrated = false, lastSynced = Instant.ofEpochMilli(FIXED_MTIME_MS), remoteVersion = if (folder) null else "etag-a",
            )
        replayOneConnectionSession("set-times", "ipc-contract-set-times", rows = listOf(row("/docs", folder = true), row("/docs/a.txt"), row("/big.bin"), row("/moved.txt"))) {
            StubProvider().apply { setsTimes = true }
        }
    }

    private suspend fun replayOneConnectionSession(
        session: String,
        scratch: String,
        // #1319: a provider that reports an account quota, on a fixed quota clock, so `fetched_at_ms` is the corpus's.
        quota: Boolean = false,
        // #968: the rows state.db holds before the daemon starts.
        rows: List<SyncEntry> = emptyList(),
        provider: () -> StubProvider,
    ) = coroutineScope {
        val pairs = loadSession(session)
        val tempDir = TestScratch.directory(scratch)
        val socketPath = tempDir.resolve("daemon.sock")
        if (rows.isNotEmpty()) StateDatabase(tempDir.resolve("state.db")).also { it.initialize() }.let { db -> try { rows.forEach { db.upsertEntry(it) } } finally { db.close() } }
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { provider() },
            providerHasQuota = quota,
            quotaClock = { CORPUS_QUOTA_CLOCK_MS },
        )
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val channel = IpcAuthClient.connect(IpcEndpoint(socketPath, tempDir, "contract_profile"), IpcAuth.Scope.FULL)
            try {
                channel.configureBlocking(false)
                for ((request, expectedReply) in pairs) {
                    channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                    assertJsonMatches(
                        expected = Json.parseToJsonElement(expectedReply),
                        actual = Json.parseToJsonElement(readFirstLine(channel, timeoutMs = 5_000)),
                        at = "$session session: reply to $request",
                    )
                }
            } finally {
                channel.close()
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `sessions/share.ndjson`: the `share.create` verb (§4.13) on a live mount daemon whose provider declares
     * `Capability.Share`: `daemon.status` lists the `share.create` capability, then the verb answers the link for the
     * path asked. The refusal shapes (a share-less provider) are `share.create.ndjson`, replayed against the default
     * stub in `daemon_verb_replies_match_corpus_over_live_socket`.
     */
    @Test
    fun share_session_matches_corpus_over_live_socket() = runBlocking {
        val pairs = loadSession("share")
        val tempDir = TestScratch.directory("ipc-contract-share")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { StubProvider(shareLink = "https://example.test/s/stub-share") },
            providerHasQuota = false,
        )
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val endpoint = IpcEndpoint(socketPath, tempDir, "contract_profile")
            val channel = IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL)
            try {
                channel.configureBlocking(false)
                for ((request, expectedReply) in pairs) {
                    channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                    assertJsonMatches(
                        expected = Json.parseToJsonElement(expectedReply),
                        actual = Json.parseToJsonElement(readFirstLine(channel, timeoutMs = 5_000)),
                        at = "share session: reply to $request",
                    )
                }
            } finally {
                channel.close()
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `sessions/views-recents.ndjson`: the Recents view on a live mount daemon. state.db holds six rows (three folders, three
     * files, two of them called todo.txt) and the provider lists four references to them (one without a row). The transcript
     * is the top level with the view's root, the view's entries (the namesake told apart, the reference without a row
     * skipped), `daemon.status` with its `views` object and the `views` capability, reads through an entry (the cache file is
     * the real item's), and every verb that would write answering `read_only`; the real item is listed where it was afterwards.
     * The root's own mtime is the daemon's start, so the transcript's stands in for it. No client subscribes here: a
     * subscriber on the hydration stream makes the daemon enumerate once, and the stub's empty listing would reap the rows.
     */
    @Test
    fun views_session_matches_corpus_over_live_socket() {
        replayViewSession("views-recents", StubProvider(viewRefs = recentsRefs()))
    }

    /**
     * `events/view.invalidated-recents.ndjson` is also what a subscriber of the hydration stream is pushed on a live daemon when
     * the first list of the view lands. The subscribe makes the daemon enumerate once (its listing is the stub's), so the
     * stream may carry the engine's own `view.invalidated` for the rows too: the line is read for among them.
     */
    @Test
    fun view_invalidated_is_pushed_to_a_subscriber_when_the_list_of_a_view_lands() = runBlocking {
        val expected = Json.parseToJsonElement(loadEventLine("view.invalidated-recents"))
        val tempDir = TestScratch.directory("ipc-contract-view-event")
        val socketPath = tempDir.resolve("daemon.sock")
        val file = CloudItem("22222222-todo", "todo.txt", "/todo.txt", 5, false, null, null, null, null)
        // gkrost/unidrive-cli#631: the daemon fills the view once at start, so the list lands without the client's
        // listing. The gate holds the fill's fetch until the subscriber is connected, and the push stays deterministic.
        val startFillGate = CompletableDeferred<Unit>()
        val provider =
            StubProvider(
                listing = listOf(file),
                viewRefs = mapOf(ViewKind.RECENTS to listOf(ViewRef("22222222-todo", false))),
                listViewGate = startFillGate,
            )
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { provider },
            providerHasQuota = false,
            views = listOf(ViewSpec(ViewKind.RECENTS, limit = 10)),
        )
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val endpoint = IpcEndpoint(socketPath, tempDir, "contract_profile")
            val newline = 10.toChar()
            val subscriber = IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL)
            val client = IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL)
            try {
                subscriber.configureBlocking(false)
                client.configureBlocking(false)
                subscriber.write(ByteBuffer.wrap(("""{"verb":"hydration.subscribe"}""" + newline).toByteArray()))
                readFirstLine(subscriber, timeoutMs = 5_000)
                startFillGate.complete(Unit)
                client.write(ByteBuffer.wrap(("""{"verb":"hydration.list","prefix":"/Recents"}""" + newline).toByteArray()))
                readFirstLine(client, timeoutMs = 5_000)

                val pending = StringBuilder()
                val deadline = System.currentTimeMillis() + 10_000
                var seen = false
                while (!seen && System.currentTimeMillis() < deadline) {
                    // gkrost/unidrive-cli#437: the pushed line carries its seq; events/hydrated-seq pins where.
                    val pushed = Json.parseToJsonElement(readLine(subscriber, pending, timeoutMs = 5_000)) as JsonObject
                    seen = JsonObject(pushed - "seq") == expected
                }
                assertTrue(seen, "the subscriber was pushed $expected")
            } finally {
                subscriber.close()
                client.close()
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `sessions/views-shared.ndjson`: the Shared view (what the account shares) on a live mount daemon, over the same rows. The
     * provider lists three references, one without a row. The kind is told apart from Recents by its words only: `shared` in
     * `view`, in the keys `unidrive:view:shared[:<id>]` and in `daemon.status`, and the root `/Shared`. Reads and refusals
     * are those of any view.
     */
    @Test
    fun shared_view_session_matches_corpus_over_live_socket() {
        replayViewSession(
            "views-shared",
            StubProvider(viewRefs = sharedRefs()),
            spec = ViewSpec(ViewKind.SHARED_BY_ME, limit = 5_000),
        )
    }

    /**
     * `sessions/views-favorites.ndjson`: a view whose provider references a folder: the folder is a read-only alias of the real
     * folder (`/Favorites/Work` lists the real content under the alias prefix to depth three, keys `unidrive:view:favorites:<id>`,
     * `view_target` the real path), a prefix that is only the start of a name matches nothing, reads resolve to the real item
     * and every write verb on the entry, the alias root and below it answers `read_only`. The reference without a row is skipped.
     */
    @Test
    fun favorites_alias_session_matches_corpus_over_live_socket() {
        replayViewSession(
            "views-favorites",
            StubProvider(viewRefs = favoritesRefs()),
            spec = ViewSpec(ViewKind.FAVORITES, limit = 5_000),
        )
    }

    /**
     * `sessions/views-unavailable.ndjson`: a provider that declares the view but answers that it has none (a server without the
     * route): the root is there and empty, and the state says so.
     */
    @Test
    fun views_session_for_a_provider_without_the_view_matches_corpus_over_live_socket() {
        replayViewSession("views-unavailable", StubProvider(declared = setOf(ViewKind.RECENTS)))
    }

    /**
     * `sessions/views-undeclared.ndjson`: the profile asks for the view, the provider does not declare it: no root at the top
     * level, no `views` in `daemon.status` and no `views` capability, as for a profile that shows none.
     */
    @Test
    fun views_session_for_a_provider_that_does_not_declare_the_view_matches_corpus_over_live_socket() {
        replayViewSession("views-undeclared", StubProvider())
    }

    /**
     * `sessions/views-truncated.ndjson`: the provider has four references and the view asks for two: the provider cuts the
     * list and says so, the view shows the first two and `daemon.status` says `truncated`.
     */
    @Test
    fun views_session_with_a_cut_list_matches_corpus_over_live_socket() {
        replayViewSession("views-truncated", StubProvider(viewRefs = recentsRefs()), spec = ViewSpec(ViewKind.RECENTS, limit = 2))
    }

    /**
     * `sessions/views-recents-paging.ndjson`: `view.page` on a live mount daemon whose folder lists two of the four
     * references and may page to 1000. The first page is the folder's two (the list goes on); the second is cut from a longer
     * list (the reference without a row skipped) and ends it; a page past the cap is empty and ends it; a kind the profile does
     * not show is `unknown_view`; the folder still lists its two afterwards. The entries of a page are the real rows.
     */
    @Test
    fun views_paging_session_matches_corpus_over_live_socket() {
        replayViewSession(
            "views-recents-paging",
            StubProvider(viewRefs = recentsRefs()),
            spec = ViewSpec(ViewKind.RECENTS, limit = 2, pageCap = 1_000),
        )
    }

    /**
     * `sessions/views-stale.ndjson`: the list is fetched at the first listing, the refresh behind the second one fails: the
     * list before it is still served and `daemon.status` says `stale` (the time to live is shortened so that the second
     * listing refreshes).
     */
    @Test
    fun views_session_with_a_failing_refresh_matches_corpus_over_live_socket() {
        val provider = StubProvider(viewRefs = recentsRefs())
        replayViewSession(
            "views-stale",
            provider,
            viewTtlMs = 1,
            beforeExchange = { index -> if (index == 1) provider.viewFailure = java.io.IOException("connection reset") },
            waitForViewState = "stale",
        )
    }

    // gkrost/unidrive-cli#437: `events/completed-upload-entry.ndjson`, a landed upload's completed event with its row and `skipped`.
    @Test
    fun completed_upload_entry_event_matches_the_serialiser() {
        val row = ListResult.Entry("/docs/report.docx", 5, 1000, true, false, 2000, "r1", "e1", "c1")
        val event = HydrationEvent.Completed("/docs/report.docx", "h1", HydrationEvent.Completed.Direction.UPLOAD, ok = true, entry = row, skipped = true)
        assertJsonMatches(Json.parseToJsonElement(loadEventLine("completed-upload-entry")), Json.parseToJsonElement(serialiseHydrationEvent(event)), "events/completed-upload-entry")
    }

    /**
     * gkrost/unidrive-cli#445: `events/queued-handle.ndjson`, `events/queued.ndjson` and `events/uploading-started.ndjson`: `queued` names
     * the handle of the waiting upload and leaves the member out where there is none; the upload's first `uploading` is at 0 bytes.
     * `events/upload-order.ndjson` is the order a client of one handle sees: queued, uploading at 0, hydrating, more progress, completed.
     */
    @Test
    fun queued_and_started_upload_event_lines_match_the_serialiser() {
        val path = "/docs/report.docx"
        assertEquals(loadEventLine("queued-handle"), serialiseHydrationEvent(HydrationEvent.Queued(path, "h1")))
        assertEquals(loadEventLine("queued"), serialiseHydrationEvent(HydrationEvent.Queued(path)))
        assertEquals(loadEventLine("uploading-started"), serialiseHydrationEvent(HydrationEvent.Uploading(path, "h1", 0, 65536)))
        val order =
            listOf(
                HydrationEvent.Queued(path, "h1"),
                HydrationEvent.Uploading(path, "h1", 0, 65536),
                HydrationEvent.Hydrating(path),
                HydrationEvent.Uploading(path, "h1", 65536, 65536),
                HydrationEvent.Completed(path, "h1", HydrationEvent.Completed.Direction.UPLOAD, ok = true),
            ).map { serialiseHydrationEvent(it) }
        val fixture = checkNotNull(javaClass.getResourceAsStream("/ipc-contract/events/upload-order.ndjson")).bufferedReader().readLines().filter { it.isNotBlank() }
        assertEquals(fixture, order, "events/upload-order: queued, then uploading at 0 bytes, then progress, then completed")
    }

    // gkrost/unidrive-cli#437: `events/hydrated-seq.ndjson`, the line a subscriber is pushed: the event with its `seq` after the name.
    @Test
    fun pushed_event_line_carries_its_seq() = runBlocking {
        val handler = HydrationIpcHandler(ScriptedHydration(), handleIdRun = "0123456789ab")
        val pushed = CompletableDeferred<String>()
        val scope = kotlinx.coroutines.CoroutineScope(coroutineContext + kotlinx.coroutines.Job())
        try {
            handler.start(scope) { _, line -> pushed.complete(line); true }
            handler.handle("conn-contract", """{"verb":"hydration.subscribe"}""")
            handler.dispatchEvent(HydrationEvent.Hydrated("/docs/report.docx", 5))
            val line = kotlinx.coroutines.withTimeout(5_000) { pushed.await() }
            assertEquals(loadEventLine("hydrated-seq"), line, "events/hydrated-seq: byte for byte, `seq` after the name")
        } finally {
            scope.coroutineContext[kotlinx.coroutines.Job]?.cancel()
        }
    }

    /**
     * `sessions/open-read-async.ndjson` (gkrost/unidrive-cli#445 item 7): `hydration.open_read` with `"async":true` answers
     * `queued` at once and the handle's `completed` carries what the synchronous reply carries, or its failure token. The
     * transcript is replayed in order: a line with `verb` is a request (`hydration.subscribe` on the subscriber's connection,
     * the others on the client's) and the line after it its reply; a line with `event` is the next line pushed to the subscriber.
     */
    @Test
    fun async_open_read_session_matches_corpus() = runBlocking {
        val handler = HydrationIpcHandler(ScriptedHydration(), handleIdRun = "0123456789ab")
        val pushed = kotlinx.coroutines.channels.Channel<String>(kotlinx.coroutines.channels.Channel.UNLIMITED)
        val scope = kotlinx.coroutines.CoroutineScope(coroutineContext + kotlinx.coroutines.Job())
        try {
            handler.start(scope) { connectionId, line ->
                if (connectionId == "conn-subscriber") pushed.trySend(line)
                true
            }
            val lines = checkNotNull(javaClass.getResourceAsStream("/ipc-contract/sessions/open-read-async.ndjson")).bufferedReader()
                .readLines().filter { it.isNotBlank() }
            var i = 0
            while (i < lines.size) {
                val at = "sessions/open-read-async line ${i + 1}"
                val line = Json.parseToJsonElement(lines[i]) as JsonObject
                if ("event" in line) {
                    assertJsonMatches(line, Json.parseToJsonElement(kotlinx.coroutines.withTimeout(5_000) { pushed.receive() }), at)
                    i += 1
                } else {
                    val connectionId = if ((line.getValue("verb") as JsonPrimitive).content == "hydration.subscribe") "conn-subscriber" else "conn-contract"
                    assertJsonMatches(Json.parseToJsonElement(lines[i + 1]), Json.parseToJsonElement(handler.handle(connectionId, lines[i])), at)
                    i += 2
                }
            }
            assertTrue(pushed.tryReceive().isFailure, "no line beyond the transcript")
        } finally {
            scope.coroutineContext[kotlinx.coroutines.Job]?.cancel()
        }
    }

    /** gkrost/unidrive-cli#860: `events/scope-changed.ndjson`, the line a subscriber is pushed when `scope.set` applied a change. */
    @Test
    fun scope_changed_event_matches_the_serialiser() {
        assertJsonMatches(
            expected = Json.parseToJsonElement(loadEventLine("scope-changed")),
            actual = Json.parseToJsonElement(serialiseHydrationEvent(HydrationEvent.ScopeChanged(listOf("/A"), "84c4d41062c7af73"))),
            at = "events/scope-changed",
        )
    }

    /** `events/view.invalidated-recents.ndjson` is the line the daemon's serialiser makes of the event the view's cache sends. */
    @Test
    fun view_invalidated_event_matches_the_serialiser() {
        assertJsonMatches(
            expected = Json.parseToJsonElement(loadEventLine("view.invalidated-recents")),
            actual = Json.parseToJsonElement(serialiseHydrationEvent(HydrationEvent.ViewInvalidated(paths = listOf("/Recents")))),
            at = "events/view.invalidated-recents",
        )
    }

    /** #1723: `events/view.invalidated-rows.ndjson`, the event of a small change: a renamed file, a changed one, and their folder to list again. */
    @Test
    fun view_invalidated_with_rows_matches_the_serialiser() {
        val event =
            HydrationEvent.ViewInvalidated(
                paths = listOf("/docs", "/docs/new.txt", "/docs/old.txt", "/docs/report.docx"),
                moved = listOf(HydrationEvent.ViewInvalidated.Moved("/docs/old.txt", "/docs/new.txt")),
                rows =
                    listOf(
                        ListResult.Entry("/docs/new.txt", 7, 3000, false, false, 3000, "r2", "e2"),
                        ListResult.Entry("/docs/report.docx", 5, 2000, true, false, 2000, "r1", "e1", "c1"),
                    ),
                gone = listOf("/docs/old.txt"),
            )
        assertEquals(loadEventLine("view.invalidated-rows"), serialiseHydrationEvent(event), "events/view.invalidated-rows")
    }

    /**
     * `events/failed-parent-gone.ndjson` and `events/completed-parent-gone.ndjson`: the lines a subscriber of the hydration
     * stream is pushed for an upload whose folder the provider's walk proved gone in the cloud (archive#580). The shape is the
     * one every failed upload has; only the `error` text is the typed `parent_gone: <folder>` token, so a client that does
     * not know the token reads a failed upload that is not retried, as before the token existed.
     */
    @Test
    fun parent_gone_event_lines_match_the_serialiser() {
        val gone = HydrationError.ParentGone("/Trashed folder")
        assertJsonMatches(
            expected = Json.parseToJsonElement(loadEventLine("failed-parent-gone")),
            actual = Json.parseToJsonElement(serialiseHydrationEvent(HydrationEvent.Failed("/Trashed folder/report.docx", gone, retryScheduled = false))),
            at = "events/failed-parent-gone",
        )
        assertJsonMatches(
            expected = Json.parseToJsonElement(loadEventLine("completed-parent-gone")),
            actual =
                Json.parseToJsonElement(
                    serialiseHydrationEvent(
                        HydrationEvent.Completed(
                            path = "/Trashed folder/report.docx",
                            handleId = "h1",
                            direction = HydrationEvent.Completed.Direction.UPLOAD,
                            ok = false,
                            error = gone,
                        ),
                    ),
                ),
            at = "events/completed-parent-gone",
        )
    }

    /**
     * gkrost/unidrive-cli#23: `events/failed-cancelled.ndjson` and `events/completed-download-cancelled.ndjson`, the lines a
     * subscriber is pushed for an `open_read` whose wait for the download was cancelled (`hydration.cancel`, or its connection
     * closed). The shapes are those of every failed download; the `error` is the `cancelled` token an upload cancel carries.
     */
    @Test
    fun cancelled_download_event_lines_match_the_serialiser() {
        assertJsonMatches(
            expected = Json.parseToJsonElement(loadEventLine("failed-cancelled")),
            actual = Json.parseToJsonElement(serialiseHydrationEvent(HydrationEvent.Failed("/docs/report.txt", HydrationError.Cancelled))),
            at = "events/failed-cancelled",
        )
        assertJsonMatches(
            expected = Json.parseToJsonElement(loadEventLine("completed-download-cancelled")),
            actual =
                Json.parseToJsonElement(
                    serialiseHydrationEvent(
                        HydrationEvent.Completed(
                            path = "/docs/report.txt",
                            handleId = "h-1",
                            direction = HydrationEvent.Completed.Direction.DOWNLOAD,
                            ok = false,
                            error = HydrationError.Cancelled,
                        ),
                    ),
                ),
            at = "events/completed-download-cancelled",
        )
    }

    /**
     * gkrost/unidrive-cli#1029: `events/warning-safeguard-majority.ndjson`, the line a `sync.subscribe` subscriber is pushed when a
     * pass defers its deletes because more than half of the tracked entries would go: the `warning` event with the new kind
     * token `max_delete_majority`. A client (the Windows one too) keys on that token; renaming it breaks them.
     */
    @Test
    fun safeguard_majority_warning_matches_corpus_over_live_socket() = runBlocking {
        val dir = TestScratch.directory("ipc-contract-safeguard")
        val socketPath = dir.resolve("s.sock")
        val server = IpcServer(socketPath)
        val subscribed = CompletableDeferred<Unit>()
        server.registerHandler("sync.subscribe") { connId, _ ->
            server.scheduleAfterReply(connId) {
                server.registerSyncSubscriber(connId)
                subscribed.complete(Unit)
            }
            """{"ok":true}"""
        }
        val serveJob = kotlinx.coroutines.SupervisorJob()
        server.start(kotlinx.coroutines.CoroutineScope(kotlinx.coroutines.Dispatchers.IO + serveJob))
        try {
            SocketChannel.open(UnixDomainSocketAddress.of(socketPath)).use { channel ->
                channel.configureBlocking(false)
                channel.write(ByteBuffer.wrap(("""{"verb":"sync.subscribe"}""" + "\n").toByteArray()))
                val pending = StringBuilder()
                assertEquals("""{"ok":true}""", readLine(channel, pending, timeoutMs = 5_000))
                kotlinx.coroutines.withTimeout(5_000) { subscribed.await() }
                val trip = SafeguardTripped(SafeguardTripped.Kind.DELETE_MAJORITY, 2, 3, 50, null, "/home/u/OneDrive")
                IpcProgressReporter(server, "personal").onSafeguard(trip, deferred = true)
                assertJsonMatches(
                    expected = Json.parseToJsonElement(loadEventLine("warning-safeguard-majority")),
                    actual = Json.parseToJsonElement(readLine(channel, pending, timeoutMs = 5_000)),
                    at = "events/warning-safeguard-majority",
                )
            }
        } finally {
            server.close()
            serveJob.cancel()
            runCatching { dir.toFile().deleteRecursively() }
        }
    }

    /**
     * gkrost/unidrive-cli#267: `events/warning-sync-root-changed.ndjson` and `events/warning-scope-guard.ndjson`, the `warning`
     * lines a `sync.subscribe` subscriber is pushed when the sync_root-changed guard aborts a pass and when a dry run hits the
     * scope-persistence guard. A client keys on the `token` and the `guard` members; renaming them breaks it.
     */
    @Test
    fun root_and_scope_guard_warnings_match_corpus_over_live_socket() = runBlocking {
        val dir = TestScratch.directory("ipc-contract-root-scope-guard")
        val socketPath = dir.resolve("s.sock")
        val server = IpcServer(socketPath)
        val subscribed = CompletableDeferred<Unit>()
        server.registerHandler("sync.subscribe") { connId, _ ->
            server.scheduleAfterReply(connId) {
                server.registerSyncSubscriber(connId)
                subscribed.complete(Unit)
            }
            """{"ok":true}"""
        }
        val serveJob = kotlinx.coroutines.SupervisorJob()
        server.start(kotlinx.coroutines.CoroutineScope(kotlinx.coroutines.Dispatchers.IO + serveJob))
        try {
            SocketChannel.open(UnixDomainSocketAddress.of(socketPath)).use { channel ->
                channel.configureBlocking(false)
                channel.write(ByteBuffer.wrap(("""{"verb":"sync.subscribe"}""" + "\n").toByteArray()))
                val pending = StringBuilder()
                assertEquals("""{"ok":true}""", readLine(channel, pending, timeoutMs = 5_000))
                kotlinx.coroutines.withTimeout(5_000) { subscribed.await() }
                val reporter = IpcProgressReporter(server, "personal")
                reporter.onSafeguard(SyncRootChangedTripped("/home/u/Old", "/home/u/OneDrive"))
                reporter.onSafeguard(ScopeGuardTripped(listOf("/Documents", "/Photos")))
                for (name in listOf("warning-sync-root-changed", "warning-scope-guard")) {
                    assertJsonMatches(
                        expected = Json.parseToJsonElement(loadEventLine(name)),
                        actual = Json.parseToJsonElement(readLine(channel, pending, timeoutMs = 5_000)),
                        at = "events/$name",
                    )
                }
            }
        } finally {
            server.close()
            serveJob.cancel()
            runCatching { dir.toFile().deleteRecursively() }
        }
    }

    /**
     * gkrost/unidrive-cli#1333: `events/refresh.done.ndjson`, `events/enumerate.done.ndjson` and `events/sync-lost.ndjson`, three
     * lines of the `sync.subscribe` stream: the end of a `refresh.run` job, the end of a `sync.enumerate` job (as the handler emits
     * it, its random job id set to the fixture's) and the `lost` line a subscriber gets where lines were dropped. Byte for byte.
     */
    @Test
    fun sync_stream_done_and_lost_lines_match_corpus() = runBlocking {
        val zero = "00000000-0000-0000-0000-000000000000"
        assertEquals(loadEventLine("refresh.done"), RefreshDoneEvent(jobId = zero, ok = true).encode(), "events/refresh.done")
        assertEquals(loadEventLine("sync-lost"), LostEvent(sinceLast = 3).encode(), "events/sync-lost")

        val engine =
            object : org.krost.unidrive.engine.EnumerationEntryPoint {
                override suspend fun enumerateRemoteIntoState(reset: Boolean) = EnumerateResult(ok = true, upserted = 3, reaped = 1, complete = true)
            }
        val scope = kotlinx.coroutines.CoroutineScope(kotlin.coroutines.coroutineContext + kotlinx.coroutines.SupervisorJob())
        val emitted = mutableListOf<String>()
        val handler = EnumerateRpcHandler(engine, scope, emit = { emitted.add(it) })
        val jobId = (Json.parseToJsonElement(handler.handle("c", """{"verb":"sync.enumerate"}""")) as JsonObject).getValue("job_id").jsonPrimitive.content
        handler.awaitInFlight()
        scope.cancel()
        assertEquals(loadEventLine("enumerate.done"), emitted.single().replace(jobId, zero), "events/enumerate.done")
    }

    /**
     * gkrost/unidrive-cli#23: `events/downloading.ndjson` (an open_read's download, correlated by its handle) and
     * `events/downloading-hydrate.ndjson` (a hydrate's, without handle_id): the progress lines a subscriber is pushed while a
     * download runs.
     */
    @Test
    fun downloading_event_lines_match_the_serialiser() {
        assertJsonMatches(
            expected = Json.parseToJsonElement(loadEventLine("downloading")),
            actual = Json.parseToJsonElement(serialiseHydrationEvent(HydrationEvent.Downloading("/docs/big.iso", "h-1", 4096, 65536))),
            at = "events/downloading",
        )
        assertJsonMatches(
            expected = Json.parseToJsonElement(loadEventLine("downloading-hydrate")),
            actual = Json.parseToJsonElement(serialiseHydrationEvent(HydrationEvent.Downloading("/docs/big.iso", null, 4096, 65536))),
            at = "events/downloading-hydrate",
        )
    }

    /** #1407: `events/stream_ready.ndjson`, the line of an async `open_read` with `"stream":true` that names the file its download writes. */
    @Test
    fun stream_ready_event_line_matches_the_serialiser() {
        val staging = "/cache/unidrive/hydration/docs/big.iso.hydrating-0f9c2e0e-8a55-4b1a-9d1c-1d2b3c4d5e6f.part.unidrive-tmp"
        assertJsonMatches(
            expected = Json.parseToJsonElement(loadEventLine("stream_ready")),
            actual = Json.parseToJsonElement(serialiseHydrationEvent(HydrationEvent.StreamReady("/docs/big.iso", "h-1", staging, 65536))),
            at = "events/stream_ready",
        )
    }

    private fun recentsRefs() =
        mapOf(
            ViewKind.RECENTS to
                listOf(ViewRef("22222222-todo", false), ViewRef("33333333-todo", false), ViewRef("11111111-q3", false), ViewRef("44444444-gone", false)),
        )

    private fun favoritesRefs() =
        mapOf(ViewKind.FAVORITES to listOf(
                ViewRef("rid-work", true), ViewRef("rid-reports", true), ViewRef("22222222-todo", false),
                ViewRef("11111111-q3", false), ViewRef("55555555-gone", true),
            ))

    private fun sharedRefs() =
        mapOf(ViewKind.SHARED_BY_ME to listOf(ViewRef("22222222-todo", false), ViewRef("11111111-q3", false), ViewRef("44444444-gone", false)))

    // The rows the view sessions are written against, with the instants their listing carries.
    private fun seedViewRows(dbPath: Path) {
        fun row(path: String, id: String, folder: Boolean, hash: String? = null) =
            SyncEntry(
                path = path, remoteId = id, remoteHash = hash, remoteSize = if (folder) 0 else 5,
                remoteModified = Instant.ofEpochMilli(FIXED_REMOTE_MS), localMtime = null, localSize = null,
                isFolder = folder, isPinned = false, isHydrated = false, lastSynced = Instant.ofEpochMilli(FIXED_MTIME_MS),
            )
        val db = StateDatabase(dbPath)
        db.initialize()
        try {
            db.upsertEntry(row("/Notes", "rid-notes", folder = true))
            db.upsertEntry(row("/Notes/todo.txt", "22222222-todo", folder = false, hash = "etag-todo"))
            db.upsertEntry(row("/Work", "rid-work", folder = true))
            db.upsertEntry(row("/Work/Reports", "rid-reports", folder = true))
            db.upsertEntry(row("/Work/Reports/q3.pdf", "11111111-q3", folder = false, hash = "etag-q3"))
            db.upsertEntry(row("/Work/todo.txt", "33333333-todo", folder = false, hash = "etag-todo-2"))
        } finally {
            db.close()
        }
    }

    // The root of a view has the daemon's start as its mtime (stable for the run, so a listing does not make it flicker):
    // it must be a number, and the transcript's stands in for it.
    private fun standInForRootMtime(actual: JsonElement): JsonElement {
        val reply = actual as? JsonObject ?: return actual
        val entries = reply["entries"] as? JsonArray ?: return actual
        val standIn =
            entries.map { entry ->
                val e = entry as JsonObject
                if (e["view"] != null && e["view_target"] == null) {
                    val mtime = e.getValue("mtime_ms")
                    assertTrue(mtime is JsonPrimitive && !mtime.isString && mtime !is JsonNull, "a view root's mtime_ms is a number, got $mtime")
                    JsonObject(e + ("mtime_ms" to JsonPrimitive(FIXED_MTIME_MS)))
                } else {
                    e
                }
            }
        return JsonObject(reply + ("entries" to JsonArray(standIn)))
    }

    /**
     * Replays a view transcript, one exchange per connection, against a live mount daemon showing the view [spec] (Recents
     * unless said otherwise) over the rows of [seedViewRows]. [waitForViewState] asks `daemon.status` until its
     * `views[0].state` is that word.
     */
    private fun replayViewSession(
        session: String,
        provider: StubProvider,
        viewTtlMs: Long = 60_000L,
        beforeExchange: (index: Int) -> Unit = {},
        waitForViewState: String? = null,
        spec: ViewSpec = ViewSpec(ViewKind.RECENTS, limit = 10),
    ) = runBlocking {
        val pairs = loadSession(session)
        val tempDir = TestScratch.directory("ipc-contract-views")
        val socketPath = tempDir.resolve("daemon.sock")
        seedViewRows(tempDir.resolve("state.db"))
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { provider },
            providerHasQuota = false,
            views = listOf(spec),
            viewTtlMs = viewTtlMs,
        )
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val endpoint = IpcEndpoint(socketPath, tempDir, "contract_profile")
            val newline = 10.toChar()
            val backslash = 92.toChar()

            suspend fun ask(request: String): String {
                val channel = IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL)
                try {
                    channel.configureBlocking(false)
                    channel.write(ByteBuffer.wrap((request + newline).toByteArray()))
                    return readFirstLine(channel, timeoutMs = 5_000)
                } finally {
                    channel.close()
                }
            }

            fun viewState(reply: String): String? =
                (((Json.parseToJsonElement(reply) as JsonObject)["views"] as? JsonArray)?.firstOrNull() as? JsonObject)
                    ?.get("state")?.let { (it as JsonPrimitive).content }

            for ((index, pair) in pairs.withIndex()) {
                val (request, expectedReply) = pair
                beforeExchange(index)
                val verb = ((Json.parseToJsonElement(request) as JsonObject)["verb"] as JsonPrimitive).content
                var reply = ask(request)
                if (waitForViewState != null && verb == "daemon.status") {
                    val deadline = System.currentTimeMillis() + 10_000
                    while (viewState(reply) != waitForViewState && System.currentTimeMillis() < deadline) {
                        delay(50)
                        reply = ask(request)
                    }
                }
                val actual = standInForRootMtime(Json.parseToJsonElement(reply))
                assertJsonMatches(Json.parseToJsonElement(expectedReply), actual, "$session: reply to $request")
                // A read through an entry hands out the real item's cache file, not a copy at the view's path.
                if (verb == "hydration.open_read" && "cache_path" in expectedReply) {
                    val cachePath = ((actual as JsonObject).getValue("cache_path") as JsonPrimitive).content
                    assertTrue(cachePath.replace(backslash, '/').endsWith("/Work/Reports/q3.pdf"), "the real item's cache file: $cachePath")
                }
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `cli/auth.complete*.ndjson`: argv line and reply line of the `auth complete` command (a command line, not an IPC verb;
     * AuthLifecycleTest replays them). One carries the additive `account` field, the other has none.
     */
    @Test
    fun cli_auth_complete_fixtures_pin_the_optional_account_field() {
        fun reply(name: String): JsonObject {
            val lines = checkNotNull(javaClass.getResourceAsStream("/ipc-contract/cli/$name")) { "$name missing" }
                .bufferedReader().readLines().filter { it.isNotBlank() }
            assertEquals(2, lines.size, name)
            return Json.parseToJsonElement(lines[1]) as JsonObject
        }
        val with = reply("auth.complete.ndjson")
        val without = reply("auth.complete-no-account.ndjson")
        assertEquals("authenticated", (with["status"] as JsonPrimitive).content)
        assertTrue("account" in with)
        assertEquals("authenticated", (without["status"] as JsonPrimitive).content)
        assertTrue("account" !in without, "a provider without an account name sends no key")
    }

    /**
     * `auth/<name>.ndjson`: one session each, replayed in order on ONE connection against a server
     * holding the fixed test vectors (profile `p1`, token bytes 00..1f for both scopes, server nonce
     * 10..1f). They pin the handshake replies and the auth_required / auth_failed / forbidden shapes.
     */
    @Test
    fun auth_transcripts_replay_against_the_handshake() = runBlocking {
        val dirUrl = checkNotNull(javaClass.getResource("/ipc-contract/auth")) { "ipc-contract/auth missing" }
        val transcripts = Files.list(Paths.get(dirUrl.toURI())).use { s -> s.filter { it.toString().endsWith(".ndjson") }.toList() }
        assertTrue(transcripts.size >= 4, "auth transcripts: $transcripts")
        val token = ByteArray(32) { it.toByte() }
        for (file in transcripts) {
            val pairs = Files.readAllLines(file).filter { it.isNotBlank() }.chunked(2).map { it[0] to it[1] }
            for ((request, _) in pairs) {
                val verb = (Json.parseToJsonElement(request) as JsonObject)["verb"]!!.let { (it as JsonPrimitive).content }
                assertTrue(
                    verb == IpcAuth.HELLO || verb == IpcAuth.HELLO_PROOF || verb in IpcAuth.VERB_CLASSES,
                    "${file.fileName}: '$verb' is neither a handshake verb nor a classified verb",
                )
            }
            val dir = TestScratch.directory("ipc-contract-auth")
            val socketPath = dir.resolve("a.sock")
            val auth = IpcAuth("p1", token, token, "contract", serverNonces = { ByteArray(16) { (0x10 + it).toByte() } })
            val server = IpcServer(socketPath, auth = auth)
            val serveJob = kotlinx.coroutines.SupervisorJob()
            server.start(kotlinx.coroutines.CoroutineScope(kotlinx.coroutines.Dispatchers.IO + serveJob))
            try {
                SocketChannel.open(UnixDomainSocketAddress.of(socketPath)).use { channel ->
                    channel.configureBlocking(false)
                    for ((request, expectedReply) in pairs) {
                        channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                        assertJsonMatches(
                            expected = Json.parseToJsonElement(expectedReply),
                            actual = Json.parseToJsonElement(readFirstLine(channel, timeoutMs = 5_000)),
                            at = "${file.fileName}: reply to $request",
                        )
                    }
                }
            } finally {
                server.close()
                serveJob.cancel()
                runCatching { dir.toFile().deleteRecursively() }
            }
        }
    }

    @Test
    fun connection_refusal_matches_corpus_over_live_socket() = runBlocking {
        val expected = loadConnectionLine("too_many_clients")
        val tempDir = TestScratch.directory("ipc-contract-refusal-test")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { StubProvider() },
            // archive#655: the corpus pins the no-account-quota shape (localfs-like) — a quota-bearing
            // provider's snapshot values are machine-dependent, so daemon.status here carries
            // no `quota` field; the quota-present shape is pinned in DaemonRuntimeTest.
            providerHasQuota = false,
        )
        val daemonJob = launch { runtime.start() }
        val held = mutableListOf<SocketChannel>()
        try {
            awaitDaemonSocket(socketPath)

            // The slots are filled with authenticated connections (gkrost/unidrive-cli#926 S4: one still in its handshake
            // does not take a slot); once the handshake itself is refused, a raw connection reads the refusal line.
            val endpoint = IpcEndpoint(socketPath, tempDir, "contract_profile")
            var refusal: String? = null
            for (attempt in 1..64) {
                val authed = runCatching { IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL) }.getOrNull()
                if (authed != null) {
                    held += authed
                    continue
                }
                val channel = SocketChannel.open(UnixDomainSocketAddress.of(socketPath))
                held += channel
                channel.configureBlocking(false)
                channel.write(ByteBuffer.wrap(("""{"verb":"daemon.status"}""" + "\n").toByteArray()))
                val line = readFirstLine(channel, timeoutMs = 5_000)
                val error = (Json.parseToJsonElement(line) as JsonObject)["error"]
                if ((error as? JsonPrimitive)?.content == "too_many_clients") refusal = line
                break
            }
            assertJsonMatches(
                expected = Json.parseToJsonElement(expected),
                actual = Json.parseToJsonElement(checkNotNull(refusal) { "no connection was refused" }),
                at = "too_many_clients line",
            )
        } finally {
            held.forEach { runCatching { it.close() } }
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `sessions/history-unavailable.ndjson`: a mirror profile records no transfer history, so both history verbs answer
     * `history_unavailable` (never an empty list that reads as "no transfers").
     */
    @Test
    fun history_verbs_on_a_mirror_daemon_match_corpus_over_live_socket() = replayMirrorSession("history-unavailable")

    /**
     * `sessions/mirror-wrong-mode.ndjson` (gkrost/unidrive-cli#1332): a mirror daemon has no hydration layer, so a hydration
     * verb, `sync.enumerate` and `scope.set` answer `wrong_mode`.
     */
    @Test
    fun mount_verbs_on_a_mirror_daemon_match_corpus_over_live_socket() = replayMirrorSession("mirror-wrong-mode")

    private fun replayMirrorSession(session: String) = runBlocking {
        val pairs = loadSession(session)
        // A short prefix, not the session's name: the socket sits in this directory and an AF_UNIX path may not pass
        // 108 characters (#1159, the Windows runner's 38-character temp dir plus a 19-digit random suffix).
        val tempDir = TestScratch.directory("ipc-mirror")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MIRROR,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir.resolve("sync-root"),
            socketPath = socketPath,
            providerFactory = { StubProvider() },
            providerHasQuota = false,
        )
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            for ((request, expectedReply) in pairs) {
                val channel = IpcAuthClient.connect(IpcEndpoint(socketPath, tempDir, "contract_profile"), IpcAuth.Scope.FULL)
                try {
                    channel.configureBlocking(false)
                    channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                    assertJsonMatches(
                        expected = Json.parseToJsonElement(expectedReply),
                        actual = Json.parseToJsonElement(readFirstLine(channel, timeoutMs = 5_000)),
                        at = "$session: reply to $request",
                    )
                } finally {
                    channel.close()
                }
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `sessions/history-retry.ndjson` (the attempt limit and the next try, docs/dev/specs/unidrive-daemon-design.md section 4.8):
     * an upload waiting in a retry backoff (`running`, `attempts` 1 of `max_attempts` 6, `next_try_at_ms` set), one that used all
     * its attempts (`failed`, no next try), one whose retry is under way (`running`, no next try) and a download (no limit).
     */
    @Test
    fun history_rows_of_retrying_uploads_match_corpus_over_live_socket() = historySessionMatchesCorpus("history-retry", ::seedHistoryRetryCorpus)

    /**
     * `sessions/history-space.ndjson` (gkrost/unidrive-cli#1091, docs/dev/specs/unidrive-daemon-design.md section 4.8): an upload refused
     * for the account's storage carries `space_reason` `remote_space`, one refused for the staging volume `local_space`, and a failed
     * upload of another cause has no `space_reason` member.
     */
    @Test
    fun history_rows_of_space_refusals_match_corpus_over_live_socket() = historySessionMatchesCorpus("history-space", ::seedHistorySpaceCorpus)

    private fun historySessionMatchesCorpus(
        session: String,
        seed: (Path) -> Unit,
    ) = runBlocking {
        val pairs = loadSession(session)
        val tempDir = TestScratch.directory("ipc-contract-$session")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { StubProvider() },
            providerHasQuota = false,
        )
        runtime.openHistory = { profile, file ->
            TransferHistory.open(profile, file, clock = { 1_700_000_100_000L }).also { seed(file) }
        }
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            for ((request, expectedReply) in pairs) {
                val channel = IpcAuthClient.connect(IpcEndpoint(socketPath, tempDir, "contract_profile"), IpcAuth.Scope.READ)
                try {
                    channel.configureBlocking(false)
                    channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                    assertJsonMatches(
                        expected = Json.parseToJsonElement(expectedReply),
                        actual = Json.parseToJsonElement(readFirstLine(channel, timeoutMs = 5_000)),
                        at = "$session: reply to $request",
                    )
                } finally {
                    channel.close()
                }
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /**
     * `sessions/uploads-retrying.ndjson`: the `daemon.status` of a mount daemon with two uploads in a retry backoff
     * (`uploads.retrying` 2, `uploads.next_try_at_ms` the earlier of their next attempts). A daemon in that state cannot be
     * waited for on a live socket, so the transcript is pinned against the serialiser of `uploads` and against the idle
     * `daemon.status.ndjson` it differs from in that one object.
     */
    @Test
    fun daemon_status_with_uploads_in_a_retry_backoff_matches_the_serialiser_and_the_idle_corpus() {
        val (request, reply) = loadSession("uploads-retrying").single()
        val (idleRequest, idleReply) = loadPairs("daemon.status").single()
        assertEquals(idleRequest, request)
        val health =
            HydrationImpl.UploadHealth(
                pending = 3, inFlight = 1, failed = 2, oldestPendingAgeMs = 5_400_000L, asOfMs = 1_700_000_000_200L,
                retrying = 2, nextTryAtMs = 1_700_000_060_000L,
            ).toJson()
        val expected = Json.parseToJsonElement(reply) as JsonObject
        assertJsonMatches(expected.getValue("uploads"), health, "uploads-retrying: uploads")
        val idle = Json.parseToJsonElement(idleReply) as JsonObject
        assertJsonMatches(expected, JsonObject(idle + ("uploads" to health)), "uploads-retrying: the rest of the reply")
    }

    /**
     * `sessions/uploads-parent-gone.ndjson` (gkrost/unidrive-cli#1104, contract level 23): the `daemon.status` of a mount daemon whose
     * cloud folders were deleted while 566 files stayed local, as one `uploads.parent_gone` state (count and the top folders) instead of
     * 566 history rows. Pinned against the serialiser and the idle corpus it differs from in `uploads`.
     */
    @Test
    fun daemon_status_with_uploads_whose_cloud_folders_are_gone_matches_the_serialiser_and_the_idle_corpus() {
        val (request, reply) = loadSession("uploads-parent-gone").single()
        val (idleRequest, idleReply) = loadPairs("daemon.status").single()
        assertEquals(idleRequest, request)
        val health =
            HydrationImpl.UploadHealth(
                pending = 572, inFlight = 0, failed = 566, oldestPendingAgeMs = 86_400_000L, asOfMs = 1_700_000_000_200L, deferred = 6,
                parentGone = ParentGoneUploads(566, listOf(ParentGoneFolder("/Photos/2026", 300), ParentGoneFolder("/Docs/Work", 200), ParentGoneFolder("/Docs/Home", 66))),
            ).toJson()
        val expected = Json.parseToJsonElement(reply) as JsonObject
        assertJsonMatches(expected.getValue("uploads"), health, "uploads-parent-gone: uploads")
        val idle = Json.parseToJsonElement(idleReply) as JsonObject
        assertTrue(JsonPrimitive(PARENT_GONE_CAPABILITY) in (idle.getValue("capabilities") as JsonArray), "a mount daemon names uploads.parent_gone")
        assertJsonMatches(expected, JsonObject(idle + ("uploads" to health)), "uploads-parent-gone: the rest of the reply")
    }

    /**
     * `sessions/uploads-running.ndjson` (archive#1200): the `daemon.status` of a mount daemon with two uploads under way, one with a
     * known size and one whose size the provider has not said (`bytes_total` null). `uploads.running` names them (capped,
     * `more` counts the rest) and the `uploads.running` capability is listed. Pinned against the serialiser, and against the
     * idle corpus it differs from in `uploads`.
     */
    @Test
    fun daemon_status_with_running_uploads_matches_the_serialiser_and_the_idle_corpus() {
        val (request, reply) = loadSession("uploads-running").single()
        val (idleRequest, idleReply) = loadPairs("daemon.status").single()
        assertEquals(idleRequest, request)
        val health =
            HydrationImpl.UploadHealth(
                pending = 2, inFlight = 2, failed = 0, oldestPendingAgeMs = 333_965L, asOfMs = 1_700_000_000_200L,
                running =
                    HydrationImpl.RunningUploads(
                        2,
                        listOf(
                            HydrationImpl.RunningItem("/Backups/archive.7z", 1_699_999_990_000L, 734_003_200L, 2_469_606_400L),
                            HydrationImpl.RunningItem("/Docs/report.docx", 1_699_999_995_000L, 0L, null),
                        ),
                    ),
            ).toJson()
        val expected = Json.parseToJsonElement(reply) as JsonObject
        assertJsonMatches(expected.getValue("uploads"), health, "uploads-running: uploads")
        val idle = Json.parseToJsonElement(idleReply) as JsonObject
        assertTrue(JsonPrimitive(RUNNING_UPLOADS_CAPABILITY) in (idle.getValue("capabilities") as JsonArray), "a mount daemon names uploads.running")
        assertJsonMatches(expected, JsonObject(idle + ("uploads" to health)), "uploads-running: the rest of the reply")
    }

    /**
     * gkrost/unidrive-cli#445: a mount daemon names `hydration.cancel_read`, the capability that says `hydration.cancel` reads a
     * `handle_id` and a cancelled download stops. Pinned in the idle `daemon.status` corpus.
     */
    @Test
    fun daemon_status_names_the_cancel_read_capability() {
        val (_, idleReply) = loadPairs("daemon.status").single()
        val idle = Json.parseToJsonElement(idleReply) as JsonObject
        assertEquals("hydration.cancel_read", CANCEL_READ_CAPABILITY)
        assertTrue(JsonPrimitive(CANCEL_READ_CAPABILITY) in (idle.getValue("capabilities") as JsonArray), "a mount daemon names hydration.cancel_read")
    }

    /**
     * `sessions/notifications-connected.ndjson` (archive#111): the `daemon.status` of a daemon whose provider has a connected
     * remote-change channel (OneDrive's socket.io endpoint) that has rotated twice. The corpus stub has no channel (the
     * idle `daemon.status.ndjson` says `unsupported`), so the transcript is pinned against the serialiser of
     * `notifications` and against the idle corpus it differs from in that one object. The endpoint itself never appears.
     */
    @Test
    fun daemon_status_with_a_connected_notification_channel_matches_the_serialiser_and_the_idle_corpus() {
        val (request, reply) = loadSession("notifications-connected").single()
        val (idleRequest, idleReply) = loadPairs("daemon.status").single()
        assertEquals(idleRequest, request)
        val notifications =
            notificationsStatusJson(
                org.krost.unidrive.RemoteChangeChannelStatus(
                    state = org.krost.unidrive.RemoteChangeChannelStatus.State.CONNECTED,
                    lastHintAtMs = 1_700_000_000_300L,
                    hints = 7,
                    expiresAtMs = 1_700_001_800_000L,
                    rotations = 2,
                ),
            )
        val expected = Json.parseToJsonElement(reply) as JsonObject
        assertJsonMatches(expected.getValue("notifications"), notifications, "notifications-connected: notifications")
        val idle = Json.parseToJsonElement(idleReply) as JsonObject
        assertJsonMatches(expected, JsonObject(idle + ("notifications" to notifications)), "notifications-connected: the rest of the reply")
        assertEquals(
            Json.parseToJsonElement("""{"state":"unsupported","last_hint_at_ms":null,"hints":0,"expires_at_ms":null,"rotations":0}"""),
            idle.getValue("notifications"),
            "a provider without a channel reports unsupported",
        )
        assertTrue(
            JsonPrimitive(NOTIFICATIONS_STATUS_CAPABILITY) in (idle.getValue("capabilities") as JsonArray),
            "daemon.status names the notifications.status capability",
        )
    }

    /**
     * `events/history.row.ndjson`: the line a `history.subscribe` subscriber is pushed for a transfer the daemon's own
     * history records. Its operation id and instants are the run's, so the fixture's stand in for them (after a check
     * that each is a number) before the comparison.
     * (`events/history.lost.ndjson` is pinned in HistoryRpcHandlerTest, where a subscriber can be made to fall behind.)
     */
    @Test
    fun history_row_event_matches_corpus_over_live_socket() = runBlocking {
        val expectedRow = Json.parseToJsonElement(loadEventLine("history.row")) as JsonObject
        val tempDir = TestScratch.directory("ipc-contract-history-event")
        val socketPath = tempDir.resolve("daemon.sock")
        var history: TransferHistory? = null
        val runtime = DaemonRuntime(
            profileMode = ProfileMode.MOUNT,
            profileName = "contract_profile",
            lockFile = tempDir.resolve(".lock"),
            dbPath = tempDir.resolve("state.db"),
            syncRoot = tempDir,
            socketPath = socketPath,
            providerFactory = { StubProvider() },
            providerHasQuota = false,
        )
        runtime.openHistory = { profile, file -> TransferHistory.open(profile, file).also { history = it } }
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val subscriber = IpcAuthClient.connect(IpcEndpoint(socketPath, tempDir, "contract_profile"), IpcAuth.Scope.READ)
            try {
                subscriber.configureBlocking(false)
                subscriber.write(ByteBuffer.wrap(("""{"verb":"history.subscribe"}""" + "\n").toByteArray()))
                readFirstLine(subscriber, timeoutMs = 5_000)
                val handle = checkNotNull(history).begin(TransferDirection.UPLOAD, "/docs/new.txt", bytesTotal = 10, maxAttempts = 3)
                handle.started()
                handle.finish(TransferResult.SUCCESS, bytesDone = 10)
                // started() and finish() are two snapshots and a batch may merge them: read until the finished one.
                // readFirstLine drops what follows the first line of a read, so this reads whole lines itself.
                val pending = StringBuilder()
                var event: JsonObject
                do {
                    event = Json.parseToJsonElement(readLine(subscriber, pending, timeoutMs = 5_000)) as JsonObject
                } while ((event.getValue("row") as JsonObject).getValue("result").let { (it as JsonPrimitive).content } != "success")
                val row = event.getValue("row") as JsonObject
                assertTrue((row.getValue("operation_id") as JsonPrimitive).content.isNotEmpty())
                assertTrue((event.getValue("seq") as JsonPrimitive).content.toLong() > 0, "a tail event carries a positive commit sequence")
                val expectedInner = expectedRow.getValue("row") as JsonObject
                // The id and the instants are the run's: each must be a number, and the fixture's values stand in for them.
                val runValues = listOf("queued_at_ms", "started_at_ms", "finished_at_ms", "queue_wait_ms", "transfer_ms")
                for (key in runValues) {
                    val value = row.getValue(key)
                    assertTrue(value is JsonPrimitive && !value.isString && value !is JsonNull, "$key is a number, got $value")
                }
                val comparable =
                    JsonObject(
                        event + mapOf(
                            "seq" to expectedRow.getValue("seq"),
                            "row" to JsonObject(
                                row + ("operation_id" to expectedInner.getValue("operation_id")) +
                                    runValues.associateWith { expectedInner.getValue(it) },
                            ),
                        ),
                    )
                assertJsonMatches(expectedRow, comparable, "history.row event")
            } finally {
                subscriber.close()
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    // One transfer row as the history file holds it: the fixtures' rows are these, with the instants they carry.
    @Suppress("LongParameterList") // one parameter per column of a row
    private class HistorySeed(
        val id: Int,
        val direction: String,
        val path: String,
        val queued: Long,
        val started: Long?,
        val finished: Long?,
        val queueWait: Long?,
        val transfer: Long?,
        val bytesTotal: Long?,
        val bytesDone: Long?,
        val result: String,
        val errorClass: String?,
        val errorMessage: String?,
        val attempts: Int?,
        val maxAttempts: Int? = null,
        val nextTryAtMs: Long? = null,
        val spaceReason: String? = null,
    )

    // The three failed uploads `sessions/history-space.ndjson` is written against: refused for the account's storage, for the
    // staging volume, and for a cause that is not space.
    private fun seedHistorySpaceCorpus(file: Path) =
        seedHistory(
            file,
            listOf(
                HistorySeed(21, "upload", "/docs/cloud-full.bin", 1_700_000_090_000, 1_700_000_090_100, 1_700_000_099_000, 100, 8_900, 2_048, null, "failed", "UploadDeferredForSpaceException", "Max space used", 1, 3, spaceReason = "remote_space"),
                HistorySeed(22, "upload", "/docs/disk-short.bin", 1_700_000_080_000, 1_700_000_080_100, 1_700_000_089_000, 100, 8_900, 2_048, null, "failed", "UploadDeferredForSpaceException", "not enough local space to stage", 1, 3, spaceReason = "local_space"),
                HistorySeed(23, "upload", "/docs/other.bin", 1_700_000_070_000, 1_700_000_070_100, 1_700_000_079_000, 100, 8_900, 2_048, null, "failed", "SocketTimeoutException", "timed out", 3, 3),
            ),
        )

    // The four transfers `history.list.ndjson` is written against.
    private fun seedHistoryCorpus(file: Path) =
        seedHistory(
            file,
            listOf(
                HistorySeed(1, "upload", "/docs/a.txt", 1_700_000_000_000, 1_700_000_000_100, 1_700_000_002_000, 100, 1_900, 100, 100, "success", null, null, 1, 3),
                HistorySeed(2, "download", "/docs/b.txt", 1_700_000_003_000, 1_700_000_003_100, 1_700_000_005_000, 100, 1_900, 2_048, 512, "failed", "network", "connection reset", 3),
                HistorySeed(3, "upload", "/photos/c.jpg", 1_700_000_010_000, 1_700_000_010_100, null, 100, null, 5_000, null, "running", null, null, null, 3),
                HistorySeed(4, "upload", "/docs/d.txt", 1_700_000_019_900, null, 1_700_000_020_000, null, null, 7, null, "skipped", null, null, 0, 3),
            ),
        )

    // The four transfers `sessions/history-retry.ndjson` is written against: an upload waiting in its retry backoff (attempt 2 of 6
    // starts at 1_700_000_400_000), one that used all its attempts, one whose second attempt is under way, and a download.
    private fun seedHistoryRetryCorpus(file: Path) =
        seedHistory(
            file,
            listOf(
                HistorySeed(11, "upload", "/docs/waiting.txt", 1_700_000_100_000, 1_700_000_100_100, null, 100, null, 2_048, null, "running", "SocketTimeoutException", "timed out", 1, 6, 1_700_000_400_000),
                HistorySeed(12, "upload", "/docs/spent.txt", 1_700_000_090_000, 1_700_000_090_100, 1_700_000_099_000, 100, 8_900, 2_048, null, "failed", "SocketTimeoutException", "timed out", 6, 6),
                HistorySeed(13, "upload", "/docs/retrying-now.txt", 1_700_000_080_000, 1_700_000_080_100, null, 100, null, 2_048, null, "running", "SocketTimeoutException", "timed out", 1, 6),
                HistorySeed(14, "download", "/docs/read.txt", 1_700_000_070_000, 1_700_000_070_100, 1_700_000_071_000, 100, 900, 512, 512, "success", null, null, 1),
            ),
        )

    private fun seedHistory(
        file: Path,
        seeds: List<HistorySeed>,
    ) {
        java.sql.DriverManager.getConnection("jdbc:sqlite:$file").use { c ->
            c.createStatement().use { it.execute("PRAGMA busy_timeout = 5000") }
            c.prepareStatement(
                "INSERT INTO transfers(operation_id, profile, direction, path, queued_at, started_at, finished_at, queue_wait_ms, " +
                    "transfer_ms, bytes_total, bytes_done, result, error_class, error_message, attempts, max_attempts, next_try_at_ms, space_reason) " +
                    "VALUES (?, 'contract_profile', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ).use { ps ->
                for (s in seeds) {
                    ps.setString(1, "00000000-0000-0000-0000-%012d".format(s.id))
                    ps.setString(2, s.direction)
                    ps.setString(3, s.path)
                    ps.setLong(4, s.queued)
                    ps.setObject(5, s.started)
                    ps.setObject(6, s.finished)
                    ps.setObject(7, s.queueWait)
                    ps.setObject(8, s.transfer)
                    ps.setObject(9, s.bytesTotal)
                    ps.setObject(10, s.bytesDone)
                    ps.setString(11, s.result)
                    ps.setString(12, s.errorClass)
                    ps.setString(13, s.errorMessage)
                    ps.setObject(14, s.attempts)
                    ps.setObject(15, s.maxAttempts)
                    ps.setObject(16, s.nextTryAtMs)
                    ps.setString(17, s.spaceReason)
                    ps.executeUpdate()
                }
            }
        }
    }

    // ── corpus loading ───────────────────────────────────────────────────────

    private fun loadConnectionLine(token: String): String {
        val stream = checkNotNull(javaClass.getResourceAsStream("/ipc-contract/connection/$token.ndjson")) {
            "missing connection-level corpus fixture '$token'"
        }
        val lines = stream.bufferedReader().readLines().filter { it.isNotBlank() }
        check(lines.size == 1) { "connection/$token.ndjson must hold exactly one line, got ${lines.size}" }
        return lines.single()
    }

    /** The vault seam of the corpus daemons (issue#796): unlocked, one scripted passphrase. */
    private fun scriptedVault(internxtProfile: String? = null): DaemonVault {
        var data: Map<String, Map<String, String>> = emptyMap()
        return DaemonVault(
            gate = VaultGate.unlocked(),
            unlockAttempt = { pass ->
                if (pass.contentEquals(CORPUS_VAULT_PASSPHRASE.toCharArray())) {
                    VaultUnlockOutcome.Ok(emptyMap())
                } else {
                    VaultUnlockOutcome.BadPassphrase
                }
            },
            dropData = {},
            passphraseMatches = { it.contentEquals(CORPUS_VAULT_PASSPHRASE.toCharArray()) },
            internxtProfile = internxtProfile,
            rewrite = { pass, change ->
                if (pass.contentEquals(CORPUS_VAULT_PASSPHRASE.toCharArray())) {
                    data = change(data)
                    VaultUnlockOutcome.Ok(data)
                } else {
                    VaultUnlockOutcome.BadPassphrase
                }
            },
        )
    }

    private fun loadSession(name: String): List<Pair<String, String>> {
        val stream = checkNotNull(javaClass.getResourceAsStream("/ipc-contract/sessions/$name.ndjson")) {
            "missing session transcript '$name'"
        }
        val lines = stream.bufferedReader().readLines().filter { it.isNotBlank() }
        check(lines.size % 2 == 0) { "sessions/$name.ndjson must hold request/response line pairs, got ${lines.size} lines" }
        return lines.chunked(2).map { it[0] to it[1] }
    }

    private fun loadEventLine(name: String): String {
        val stream = checkNotNull(javaClass.getResourceAsStream("/ipc-contract/events/$name.ndjson")) {
            "missing event fixture '$name'"
        }
        val lines = stream.bufferedReader().readLines().filter { it.isNotBlank() }
        check(lines.size == 1) { "events/$name.ndjson must hold exactly one line, got ${lines.size}" }
        return lines.single()
    }

    private fun loadPairs(verb: String): List<Pair<String, String>> {
        val stream = checkNotNull(javaClass.getResourceAsStream("/ipc-contract/$verb.ndjson")) {
            "missing corpus fixture for verb '$verb'"
        }
        val lines = stream.bufferedReader().readLines().filter { it.isNotBlank() }
        check(lines.size % 2 == 0) { "$verb.ndjson must hold request/response line pairs, got ${lines.size} lines" }
        return lines.chunked(2).map { it[0] to it[1] }
    }

    private suspend fun readFirstLine(channel: SocketChannel, timeoutMs: Long): String {
        val collected = StringBuilder()
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline && !collected.contains('\n')) {
            val buf = ByteBuffer.allocate(4096)
            val n = channel.read(buf)
            if (n > 0) {
                buf.flip()
                collected.append(String(buf.array(), 0, buf.limit()))
            } else {
                delay(20)
            }
        }
        val newline = collected.indexOf('\n')
        check(newline >= 0) { "no reply line within ${timeoutMs}ms; collected: $collected" }
        return collected.substring(0, newline)
    }

    /** The next complete line of [channel]; what a read returned beyond it stays in [pending] for the next call. */
    private suspend fun readLine(channel: SocketChannel, pending: StringBuilder, timeoutMs: Long): String {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            val newline = pending.indexOf('\n')
            if (newline >= 0) {
                val line = pending.substring(0, newline)
                pending.delete(0, newline + 1)
                return line
            }
            val buf = ByteBuffer.allocate(4096)
            val n = channel.read(buf)
            if (n > 0) pending.append(String(buf.array(), 0, buf.position())) else delay(20)
        }
        error("no line within ${timeoutMs}ms; collected: $pending")
    }

    /**
     * Deterministic Hydration fake scripted by path convention so the real
     * HydrationIpcHandler emits every reply shape the corpus pins:
     * `/missing...` → the unknown_path / *_not_found family, `/docs/sub` →
     * the it's-a-folder family, `/docs/open.txt` → busy, `/docs/nonempty` →
     * not_empty, `/docs/report.txt` → an existing file, `/outside...` →
     * outside_scope (sync_path guard), `/excluded/...` → accepted with
     * excluded:true (keep-local rule), `/Papierkorb...`, `/Backups...` and `/Recents...` → the read-only trash
     * namespace, the read-only backups namespace and the Recents view (every write answers read_only), an open_write cache path outside
     * `/cache/unidrive/hydration` → invalid_path.
     */
    private class ScriptedHydration : Hydration {
        // The four causes of a failed cloud download (archive#941), one token each; the reasons are the daemon's own wording.
        private fun downloadFailureFor(path: String): HydrationError? = when {
            path.startsWith("/gone") -> HydrationError.NotFound
            path.startsWith("/stale") -> HydrationError.UnresolvableRow("the cloud shows the same id at the path")
            path.startsWith("/refused") -> HydrationError.ContentRefused("RIPEMD-160(SHA-256) mismatch")
            path.startsWith("/unsupported") ->
                HydrationError.UnsupportedObject("it is stored in several parts, which this client cannot read")
            path.startsWith("/truncated") -> HydrationError.RemoteIncomplete(storedBytes = 298_844_160L, declaredBytes = 360_951_317L)
            // gkrost/unidrive-cli#23: the wait for the download was cancelled (hydration.cancel, or the connection closed).
            path.startsWith("/cancelled") -> HydrationError.Cancelled
            else -> null
        }

        override suspend fun openForRead(connectionId: String, handleId: String, path: String): OpenResult = when {
            path == "/at-cap" -> OpenResult.Failed(HydrationError.TooManyHandles)
            path.startsWith("/missing") -> OpenResult.Failed(HydrationError.UnknownPath)
            // A cloud download while the daemon is paused: refused at once (archive#778).
            path.startsWith("/paused") -> OpenResult.Failed(HydrationError.Paused)
            downloadFailureFor(path) != null -> OpenResult.Failed(downloadFailureFor(path)!!)
            // gkrost/unidrive-cli#171: the served bytes are the version the row records, which names them (as hydration.list does).
            // gkrost/unidrive-cli#707: and the etag hydration.list gives the row, which open_write takes back as base_etag.
            path == "/docs/report.txt" -> OpenResult.Ok(cachePathFor(path), contentId = "obj-report|42", etag = "etag-report", size = 42L)
            // gkrost/unidrive-cli#445: every ok read says how long the file served is.
            else -> OpenResult.Ok(cachePathFor(path), size = 7L)
        }

        override suspend fun openForWrite(connectionId: String, handleId: String, path: String, cachePath: Path, baseEtag: String?, mtimeMillis: Long?): OpenResult =
            when {
                // A cache path outside the profile's hydration cache folder is refused before anything else.
                !cachePath.startsWith(cacheDir) -> OpenResult.Failed(HydrationError.InvalidPath)
                readOnly(path) -> OpenResult.Failed(HydrationError.ReadOnly)
                path.startsWith("/missing") -> OpenResult.Failed(HydrationError.UnknownPath)
                // A stale base_etag refuses the write before any upload runs.
                path == "/docs/report.txt" && baseEtag == "stale-etag" -> OpenResult.Failed(HydrationError.Conflict)
                // keep-local: accepted, never uploaded, flagged on the reply.
                path.startsWith("/excluded/") -> OpenResult.Ok(cachePath, excluded = true)
                path.startsWith("/outside") -> OpenResult.Failed(HydrationError.OutOfScope)
                else -> OpenResult.Ok(cachePath)
            }

        override suspend fun closeHandle(connectionId: String, handleId: String) {}

        // uploads.attempts: one accepted write; a refused edit and one nobody handed over, both kept for recovery.
        override fun writeAttempts(): WriteAttemptReport =
            WriteAttemptReport(
                accepted = listOf(WriteAttemptReport.Attempt("wa-aaaa", 4, "/docs/report.txt", "published", null, "etag-report", 1_767_268_800_000, 42, null)),
                acceptedMore = 0,
                recoverable =
                    listOf(
                        WriteAttemptReport.Attempt("wa-bbbb", 2, "/notes/todo.txt", "detached", "conflict", "etag-todo", 1_767_268_801_000, 17, "/cache/unidrive/hydration-writes/default/wa-bbbb"),
                        WriteAttemptReport.Attempt("wa-cccc", 1, "/notes/draft.txt", "open", "unsubmitted", null, 1_767_268_802_000, 0, "/cache/unidrive/hydration-writes/default/wa-cccc"),
                    ),
                recoverableMore = 1,
            )

        // uploads.attempts.drop: by id, and by the revision the listing gave.
        override suspend fun dropWriteAttempt(attemptId: String, rev: Int?): DropAttemptResult =
            when {
                attemptId.startsWith("unknown") -> DropAttemptResult.Unknown
                attemptId == "wa-eeee" -> DropAttemptResult.Busy
                rev != null && rev != 2 -> DropAttemptResult.Stale
                else -> DropAttemptResult.Dropped
            }

        override suspend fun cancelUpload(path: String): Boolean = path == "/docs/open.txt"

        // gkrost/unidrive-cli#23: /docs/report.txt is being downloaded for the open_read of handle h-1.
        override suspend fun cancelDownload(
            path: String,
            handleId: String?,
        ): Boolean = path == "/docs/report.txt" && (handleId == null || handleId == "h-1")

        override suspend fun hydrate(path: String): HydrateResult = when {
            path.startsWith("/missing") -> HydrateResult.Failed(HydrationError.UnknownPath)
            path.startsWith("/paused") -> HydrateResult.Failed(HydrationError.Paused)
            downloadFailureFor(path) != null -> HydrateResult.Failed(downloadFailureFor(path)!!)
            else -> HydrateResult.Ok
        }

        override suspend fun dehydrate(path: String): DehydrateResult = when {
            path.startsWith("/missing") -> DehydrateResult.Failed(HydrationError.UnknownPath)
            path == "/docs/open.txt" -> DehydrateResult.Busy
            else -> DehydrateResult.Ok
        }

        override suspend fun lastSynced(path: String): LastSyncedResult =
            if (path.startsWith("/missing")) LastSyncedResult.Unknown(HydrationError.UNKNOWN_PATH_TOKEN)
            else LastSyncedResult.Ok(FIXED_MTIME_MS)

        // refuse_name (gkrost/unidrive-cli#24): `/cloud...` names a cloud row, `/folder` a folder row, `/nofolder/...` a missing parent;
        // a clear finds a refusal only under `/refused...`.
        override suspend fun refuseName(path: String, sibling: String?): RefuseNameResult =
            when {
                readOnly(path) -> RefuseNameResult.Failed(HydrationError.ReadOnly)
                path.startsWith("/cloud") -> RefuseNameResult.InCloud
                path == "/folder" -> RefuseNameResult.PathIsFolder
                path.startsWith("/nofolder/") -> RefuseNameResult.ParentNotFound
                else -> RefuseNameResult.Ok
            }

        override suspend fun clearNameRefusal(path: String): Boolean = path.startsWith("/refused")

        // matches_local (archive#1219): the proofs the daemon has, one path prefix each; the file name says the local file cannot be read.
        override suspend fun matchesLocal(path: String, localPath: java.nio.file.Path): MatchesLocalResult =
            when {
                path.startsWith("/missing") -> MatchesLocalResult.Unknown(HydrationError.UNKNOWN_PATH_TOKEN)
                localPath.fileName.toString().startsWith("unreadable") -> MatchesLocalResult.Failed(HydrationError.LocalFileUnreadable)
                path.startsWith("/differs") -> MatchesLocalResult.Differs("size")
                path.startsWith("/noproof") -> MatchesLocalResult.Unknown("no_proof")
                path.startsWith("/internxt") -> MatchesLocalResult.Same("internxt-shard-hash")
                else -> MatchesLocalResult.Same("quickxor")
            }

        // view.page: a Recents view whose first page holds one row and whose list goes on; past offset 50 it ends.
        // Every other kind is a view the profile does not show.
        override suspend fun viewPage(kind: String, offset: Int, limit: Int): ViewPageResult {
            if (kind != "recents") return ViewPageResult.UnknownView
            val report =
                ListResult.Entry(
                    "/docs/report.txt", 42, FIXED_MTIME_MS, isHydrated = true, isFolder = false,
                    remoteModifiedEpochMillis = FIXED_REMOTE_MS, remoteId = "rid-report", etag = "etag-report",
                    contentId = "obj-report|42",
                    pendingUpload = false, hasError = false,
                )
            return if (offset < 50) {
                ViewPageResult.Ok(kind, offset, listOf(report), skipped = 1, nextOffset = offset + limit, state = "ok", asOfMs = 1_700_000_000_000L)
            } else {
                ViewPageResult.Ok(kind, offset, emptyList(), skipped = 0, nextOffset = null, state = "stale", asOfMs = 1_700_000_000_000L)
            }
        }

        override suspend fun list(prefix: String): ListResult =
            if (prefix == "/docs") {
                ListResult.Ok(
                    listOf(
                        ListResult.Entry(
                            "/docs/report.txt", 42, FIXED_MTIME_MS, isHydrated = true, isFolder = false,
                            remoteModifiedEpochMillis = FIXED_REMOTE_MS, remoteId = "rid-report", etag = "etag-report",
                            // gkrost/unidrive-cli#171: the name of the bytes, where the provider gives one (Internxt: `<fileId>|<size>`).
                            contentId = "obj-report|42",
                            pendingUpload = false, hasError = false,
                        ),
                        ListResult.Entry(
                            "/docs/sub", 0, FIXED_MTIME_MS, isHydrated = false, isFolder = true,
                            remoteModifiedEpochMillis = FIXED_REMOTE_MS, remoteId = "rid-sub", etag = null,
                            pendingUpload = false, hasError = false,
                        ),
                        // Written through the mount, upload failed: no remote id / etag /
                        // remote modified time, both flags raised.
                        ListResult.Entry(
                            "/docs/draft.txt", 7, FIXED_MTIME_MS, isHydrated = true, isFolder = false,
                            remoteModifiedEpochMillis = null, remoteId = null, etag = null,
                            pendingUpload = true, hasError = true,
                        ),
                        // keep-local: matches exclude_patterns, never uploaded.
                        ListResult.Entry(
                            "/docs/scratch.tmp", 3, FIXED_MTIME_MS, isHydrated = true, isFolder = false,
                            remoteModifiedEpochMillis = null, remoteId = null, etag = null,
                            pendingUpload = false, hasError = false, excluded = true,
                        ),
                        // The drive refuses the name (it compares it as equal to a sibling's): never
                        // uploaded, flagged with the reason.
                        ListResult.Entry(
                            "/docs/blocked.txt", 5, FIXED_MTIME_MS, isHydrated = true, isFolder = false,
                            remoteModifiedEpochMillis = null, remoteId = null, etag = null,
                            pendingUpload = true, hasError = true, blocked = "similar_name",
                        ),
                    ),
                    // gkrost/unidrive-cli#445: the whole folder, as of the last enumeration.
                    complete = true,
                    listedAtMs = FIXED_REMOTE_MS,
                )
            } else if (prefix == "/") {
                // The top level of a mount with a trash and backups: a live file, the trash root and the backups root (their
                // remote_ids are the stable keys).
                ListResult.Ok(
                    listOf(
                        ListResult.Entry(
                            "/Live.txt", 3, FIXED_MTIME_MS, isHydrated = false, isFolder = false,
                            remoteModifiedEpochMillis = FIXED_REMOTE_MS, remoteId = "rid-live", etag = "etag-live",
                            pendingUpload = false, hasError = false,
                        ),
                        ListResult.Entry(
                            "/Papierkorb", 0, FIXED_MTIME_MS, isHydrated = false, isFolder = true,
                            remoteModifiedEpochMillis = FIXED_REMOTE_MS, remoteId = "unidrive:trash", etag = null,
                            pendingUpload = false, hasError = false, readOnly = true, trashRoot = true,
                        ),
                        ListResult.Entry(
                            "/Backups", 0, FIXED_MTIME_MS, isHydrated = false, isFolder = true,
                            remoteModifiedEpochMillis = null, remoteId = "unidrive:backups", etag = null,
                            pendingUpload = false, hasError = false, readOnly = true, backupsRoot = true,
                        ),
                    ),
                )
            } else if (prefix == "/Recents") {
                // A view lists references to real items: its own path and key, the real item's attributes, where it really is.
                fun viewed(name: String, id: String, etag: String, target: String, size: Long = 5, hydrated: Boolean = false) =
                    ListResult.Entry(
                        "/Recents/$name", size, FIXED_MTIME_MS, isHydrated = hydrated, isFolder = false,
                        remoteModifiedEpochMillis = FIXED_REMOTE_MS, remoteId = "unidrive:view:recents:$id", etag = etag,
                        pendingUpload = false, hasError = false, readOnly = true, view = "recents", viewTarget = target,
                    )
                ListResult.Ok(
                    listOf(
                        viewed("todo.txt", "22222222-todo", "etag-todo", "/Notes/todo.txt"),
                        viewed("todo (dup-33333333).txt", "33333333-todo", "etag-todo-2", "/Work/todo.txt"),
                        viewed("q3.pdf", "11111111-q3", "etag-q3", "/Work/Reports/q3.pdf", size = 2048, hydrated = true),
                    ),
                )
            } else if (prefix == "/Backups") {
                // Below the backups root: one device folder, read_only, its remote_id the device's own; only the root is the root.
                ListResult.Ok(
                    listOf(
                        ListResult.Entry(
                            "/Backups/Laptop", 0, FIXED_MTIME_MS, isHydrated = false, isFolder = true,
                            remoteModifiedEpochMillis = FIXED_REMOTE_MS, remoteId = "rid-device", etag = null,
                            pendingUpload = false, hasError = false, readOnly = true,
                        ),
                    ),
                )
            } else if (prefix == "/Papierkorb") {
                // Below the root: read_only, and only the root is the root.
                ListResult.Ok(
                    listOf(
                        ListResult.Entry(
                            "/Papierkorb/Old", 0, FIXED_MTIME_MS, isHydrated = false, isFolder = true,
                            remoteModifiedEpochMillis = FIXED_REMOTE_MS, remoteId = "rid-old", etag = null,
                            pendingUpload = false, hasError = false, readOnly = true,
                        ),
                        ListResult.Entry(
                            "/Papierkorb/note.txt", 9, FIXED_MTIME_MS, isHydrated = false, isFolder = false,
                            remoteModifiedEpochMillis = FIXED_REMOTE_MS, remoteId = "rid-note", etag = "etag-note",
                            pendingUpload = false, hasError = false, readOnly = true,
                        ),
                    ),
                )
            } else if (prefix == "/empty") {
                // A folder no completed scan and no live listing covers (gkrost/unidrive-cli#445).
                ListResult.Ok(emptyList(), complete = false)
            } else {
                ListResult.Ok(emptyList())
            }

        // stat (gkrost/unidrive-cli#415): the one row a path names, exactly the entry `list` answers for it —
        // the corpus line for stat is the corpus's own list entry under `entry`. /missing... has no row.
        override suspend fun stat(path: String): StatResult {
            val parent = path.substringBeforeLast('/', missingDelimiterValue = "").ifEmpty { "/" }
            return (list(parent) as? ListResult.Ok)
                ?.entries
                ?.firstOrNull { it.path == path }
                ?.let { StatResult.Ok(it) }
                ?: StatResult.Unknown(HydrationError.UNKNOWN_PATH_TOKEN)
        }

        // gkrost/unidrive-cli#632: one of each answer, in the shapes the corpus pins.
        override suspend fun locate(remoteIds: List<String>): LocateResult =
            LocateResult.Ok(
                remoteIds.map { id ->
                    when (id) {
                        "rid-trashed" -> Located(id, LocatedItem.Trashed(null))
                        "rid-gone" -> Located(id, LocatedItem.Unknown)
                        "rid-folder" -> Located(id, LocatedItem.Listed("/docs", true))
                        "rid-norow" -> Located(id, LocatedItem.Listed(null, null))
                        else -> Located(id, LocatedItem.Listed("/docs/report.txt", false))
                    }
                },
            )

        override suspend fun mkdir(path: String): MkdirResult =
            when {
                readOnly(path) -> MkdirResult.Failed(HydrationError.ReadOnly)
                path.startsWith("/missing/") -> MkdirResult.ParentNotFound
                path.startsWith("/outside") -> MkdirResult.Failed(HydrationError.OutOfScope)
                path == "/docs" -> MkdirResult.Existed
                else -> MkdirResult.Ok
            }

        // mkdir with "parents":true (gkrost/unidrive-cli#445): /docs is there, /docs/report.txt is a file, anything else is made.
        override suspend fun mkdirParents(path: String): MkdirResult =
            when {
                path == "/docs" -> MkdirResult.Existed
                path == "/docs/report.txt" || path.startsWith("/docs/report.txt/") -> MkdirResult.Failed(HydrationError.PathIsFile)
                else -> mkdir(path)
            }

        override suspend fun unlink(path: String, permanent: Boolean): UnlinkResult =
            when {
                readOnly(path) -> UnlinkResult.Failed(HydrationError.ReadOnly)
                path == "/docs/sub" -> UnlinkResult.PathIsFolder
                path == "/docs/uploading.txt" -> UnlinkResult.Busy
                path == "/docs/provider-fails.txt" -> UnlinkResult.Failed(HydrationError.Generic("the provider answered 500"))
                else -> UnlinkResult.Ok
            }

        override suspend fun rmdir(path: String, recursive: Boolean, permanent: Boolean): RmdirResult = when {
            readOnly(path) -> RmdirResult.Failed(HydrationError.ReadOnly)
            path == "/docs/report.txt" -> RmdirResult.PathIsFile
            // gkrost/unidrive-cli#717: the plain refusal (no reason known) answers as it always did; the unobserved
            // child names its reason and the child in the reply.
            path == "/docs/nonempty" -> RmdirResult.NotEmpty()
            path == "/docs/unobserved" -> RmdirResult.NotEmpty("remote_unobserved", "/docs/unobserved/x4.txt")
            // gkrost/universal-drive-core#1853: a changed child names the fields that differ.
            path == "/docs/changed" -> RmdirResult.NotEmpty("remote_changed", "/docs/changed/sample.tif", listOf("version"))
            path == "/docs/uploading" -> RmdirResult.Busy
            else -> RmdirResult.Ok
        }

        // gkrost/unidrive-cli#948: /spell/draft... is a file whose bytes the cloud has not seen.
        override fun holdsUnsyncedBytesAt(path: String): Boolean = path.startsWith("/spell/draft")

        override suspend fun create(connectionId: String, handleId: String, path: String): CreateResult = when {
            readOnly(path) -> CreateResult.Failed(HydrationError.ReadOnly)
            path.startsWith("/missing/") -> CreateResult.ParentNotFound
            path == "/docs/report.txt" -> CreateResult.PathExists
            // keep-local: the row and cache file exist; the upload never runs.
            path.startsWith("/excluded/") -> CreateResult.Ok(cachePathFor(path), handleId, excluded = true)
            path.startsWith("/outside") -> CreateResult.Failed(HydrationError.OutOfScope)
            else -> CreateResult.Ok(cachePathFor(path), handleId)
        }

        // create / rename with "create_parents":true (gkrost/unidrive-cli#445): the folders above are made where the plain verb
        // says parent_not_found; a file at or above the parent is path_is_file; every other answer is the plain verb's.
        override suspend fun createCreatingParents(connectionId: String, handleId: String, path: String): CreateResult = when {
            path.startsWith("/docs/report.txt/") -> CreateResult.Failed(HydrationError.PathIsFile)
            path.startsWith("/missing/") -> CreateResult.Ok(cachePathFor(path), handleId)
            else -> create(connectionId, handleId, path)
        }

        override suspend fun renameCreatingParents(oldPath: String, newPath: String, replace: Boolean): RenameResult = when {
            oldPath.startsWith("/missing") -> RenameResult.OldPathNotFound
            newPath.startsWith("/docs/report.txt/") -> RenameResult.Failed(HydrationError.PathIsFile)
            newPath.startsWith("/missing/") -> RenameResult.Ok
            else -> rename(oldPath, newPath, replace)
        }

        override suspend fun openWriteBegin(connectionId: String, path: String, handleId: String?): OpenResult = when {
            readOnly(path) -> OpenResult.Failed(HydrationError.ReadOnly)
            path.startsWith("/missing") -> OpenResult.Failed(HydrationError.UnknownPath)
            path == "/docs/sub" -> OpenResult.Failed(HydrationError.PathIsFolder)
            path.startsWith("/excluded/") -> OpenResult.Ok(cachePathFor(path), excluded = true)
            path.startsWith("/outside") -> OpenResult.Failed(HydrationError.OutOfScope)
            else -> OpenResult.Ok(cachePathFor(path))
        }

        override suspend fun rename(oldPath: String, newPath: String, replace: Boolean): RenameResult = when {
            // Either end: nothing moves into, out of or within the trash namespace.
            readOnly(oldPath) || readOnly(newPath) -> RenameResult.Failed(HydrationError.ReadOnly)
            oldPath.startsWith("/missing") -> RenameResult.OldPathNotFound
            newPath.startsWith("/missing/") -> RenameResult.NewParentNotFound
            // /docs/sub is a folder: the engine's replace overwrites a file with a file only (HydrationImpl.rename), so a
            // folder destination refuses with or without replace.
            newPath == "/docs/sub" -> RenameResult.NewPathExists
            // An existing file destination refuses without replace; with replace the scripted fake succeeds
            // (the delete-then-move sequence is opaque here).
            newPath == "/docs/existing.txt" && !replace -> RenameResult.NewPathExists
            oldPath.startsWith("/outside") || newPath.startsWith("/outside") -> RenameResult.Failed(HydrationError.OutOfScope)
            newPath.startsWith("/excluded/") -> RenameResult.Failed(HydrationError.Excluded)
            else -> RenameResult.Ok
        }

        override val events: Flow<HydrationEvent> = emptyFlow()

        override fun onConnectionClosed(connectionId: String) {}

        private fun cachePathFor(path: String): Path = Paths.get("/cache/unidrive/hydration$path")

        // The trash namespace, the backups namespace and the Recents view: the root folder and everything below it.
        private fun readOnly(path: String): Boolean =
            listOf("/Papierkorb", "/Backups", "/Recents").any { root -> path == root || path.startsWith("$root/") }

        private val cacheDir: Path = Paths.get("/cache/unidrive/hydration")
    }

    /**
     * Minimal CloudProvider stub (mirrors DaemonRuntimeTest's): only
     * authenticateAndLog() plus an empty delta run during refresh.run /
     * sync.enumerate are exercised here.
     */
    private class StubProvider(
        // What the listing reports (empty unless a test puts a trashed or a backup item here).
        private val listing: List<CloudItem> = emptyList(),
        // What listView answers per kind; a kind with no entry is one the provider does not have (Unsupported).
        private val viewRefs: Map<ViewKind, List<ViewRef>> = emptyMap(),
        // The kinds the provider declares (Capability.View): those it lists, unless a test declares one it answers Unsupported.
        private val declared: Set<ViewKind> = viewRefs.keys,
        // Whether it declares the backups (Capability.Backups): the listing's backup items are then its own.
        private val backups: Boolean = false,
        // What `share` answers (Capability.Share) for every path; null is a provider without the capability.
        private val shareLink: String? = null,
        // gkrost/unidrive-cli#631: held open while a test connects its subscriber, so the start fill's list lands after
        // the subscription exists and the push is deterministic.
        private val listViewGate: CompletableDeferred<Unit>? = null,
        // gkrost/unidrive-cli#851: when true the stub's deletes land, so the sweep session's marked unlinks answer ok.
        private val deletesLand: Boolean = false,
        // gkrost/unidrive-cli#664: the provider's own trash, restorable (Capability.RemoteTrashRestore); null is a provider
        // without it. An item whose name is `taken` answers a taken name.
        private val trashItems: List<TrashItem>? = null,
        // #1319: what `quota()` answers or throws; with it the stub has a credential check, as the quota fetch asks one.
        private val quotaAnswer: (suspend () -> QuotaInfo)? = null,
    ) : CloudProvider {
        // #850: the stub keeps versions (Capability.RemoteVersions): `cur` is the current one, `old` restores, `gone` fails.
        var versioned: Boolean = false

        override suspend fun listVersions(remotePath: String, remoteId: String?): CapabilityResult<List<org.krost.unidrive.RemoteVersion>> {
            if (!versioned) return super.listVersions(remotePath, remoteId)
            if (remotePath == "/missing.txt") throw org.krost.unidrive.RemoteItemNotFoundException("no such file")
            return CapabilityResult.Success(
                listOf(
                    org.krost.unidrive.RemoteVersion("cur", Instant.ofEpochMilli(1_700_000_200_000L), 12, author = "Ada", current = true),
                    org.krost.unidrive.RemoteVersion("old", Instant.ofEpochMilli(1_700_000_100_000L), 10, archived = Instant.ofEpochMilli(1_700_000_150_000L)),
                ),
            )
        }

        override suspend fun restoreVersion(remotePath: String, versionId: String, remoteId: String?): CapabilityResult<org.krost.unidrive.VersionRestoreOutcome> {
            if (!versioned) return super.restoreVersion(remotePath, versionId, remoteId)
            return CapabilityResult.Success(
                when (versionId) {
                    "cur" -> org.krost.unidrive.VersionRestoreOutcome.AlreadyCurrent
                    "old" -> org.krost.unidrive.VersionRestoreOutcome.Restored(remotePath)
                    "gone" -> throw org.krost.unidrive.ProviderException("the stub's restore failed")
                    else -> org.krost.unidrive.VersionRestoreOutcome.NotAVersion
                },
            )
        }

        // #968: the stub changes a time in place (Capability.SetModifiedTime): `/big.bin` answers unsupported, `/moved.txt` a
        // conflict, every other file a new write token.
        var setsTimes: Boolean = false

        // A drive of unique names (#268: the interface default is now twins possible).
        override val allowsDuplicateNames = false

        override val id: String = "stub"
        override val displayName: String = "Stub"
        override var isAuthenticated: Boolean = true

        // Set by a test to make the next refreshes of a view fail.
        @Volatile
        var viewFailure: Exception? = null

        override fun capabilities(): Set<Capability> =
            declared.map { Capability.View(it) }.toSet() +
                (if (backups) setOf(Capability.Backups) else emptySet()) +
                (if (shareLink != null) setOf(Capability.Share) else emptySet()) +
                (if (trashItems != null) setOf(Capability.RemoteTrash, Capability.RemoteTrashRestore) else emptySet()) +
                (if (setsTimes) setOf(Capability.SetModifiedTime) else emptySet()) +
                (if (versioned) setOf(Capability.RemoteVersions) else emptySet())

        override suspend fun setModifiedTime(remoteId: String, remotePath: String, modified: Instant, ifMatch: String?): CapabilityResult<CloudItem> =
            when {
                !setsTimes -> super.setModifiedTime(remoteId, remotePath, modified, ifMatch)
                remotePath == "/big.bin" -> CapabilityResult.Unsupported(Capability.SetModifiedTime, "the stub cannot change this one in place")
                remotePath == "/moved.txt" -> throw org.krost.unidrive.RemoteConflictException("the stub holds another version")
                else -> CapabilityResult.Success(CloudItem(remoteId, remotePath.substringAfterLast('/'), remotePath, 5, false, modified, null, "h-a", null, version = "$ifMatch-2"))
            }

        private val restoredTrash = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()

        override suspend fun listTrash(): org.krost.unidrive.CapabilityResult<List<TrashItem>> =
            trashItems?.let { items -> org.krost.unidrive.CapabilityResult.Success(items.filter { it.id !in restoredTrash && it.id !in purgedTrash && !trashEmptied }) } ?: super.listTrash()

        // trash.purge: the selected items leave the stub's listing.
        private val purgedTrash = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()

        // An item named `restored` is no longer in the trash when the stub looks again before the delete: skipped, not purged.
        override suspend fun purgeTrash(items: List<TrashItem>): org.krost.unidrive.CapabilityResult<org.krost.unidrive.TrashPurgeOutcome> {
            if (trashItems == null) return super.purgeTrash(items)
            val (skipped, purged) = items.partition { it.name == "restored" }
            purgedTrash += purged.map { it.id }
            return org.krost.unidrive.CapabilityResult.Success(org.krost.unidrive.TrashPurgeOutcome(purged, skipped))
        }

        // trash.empty: everything still in the trash goes; the stub's listing is empty afterwards.
        @Volatile private var trashEmptied = false

        override suspend fun emptyTrash(): org.krost.unidrive.CapabilityResult<org.krost.unidrive.TrashEmptyOutcome> {
            if (trashItems == null) return super.emptyTrash()
            trashEmptied = true
            return org.krost.unidrive.CapabilityResult.Success(org.krost.unidrive.TrashEmptyOutcome.Completed)
        }

        // An item named `broken` fails in the provider's own code (provider_error).
        override suspend fun restoreTrash(item: TrashItem): TrashRestoreOutcome =
            when (item.name) {
                "taken" -> TrashRestoreOutcome.NameTaken
                "broken" -> error("the stub's restore failed")
                else -> TrashRestoreOutcome.Restored("/Old/${item.name}").also { restoredTrash += item.id }
            }

        override suspend fun share(
            path: String,
            expiryHours: Int,
            password: String?,
        ): CapabilityResult<String> = shareLink?.let { CapabilityResult.Success(it) } ?: super.share(path, expiryHours, password)

        // A list longer than the limit is cut, and the answer says so, as a provider does.
        override suspend fun listView(kind: ViewKind, limit: Int): CapabilityResult<List<ViewRef>> {
            listViewGate?.await()
            viewFailure?.let { throw it }
            return viewRefs[kind]?.let { CapabilityResult.Success(ViewList(it.take(limit), truncated = it.size > limit)) }
                ?: CapabilityResult.Unsupported(Capability.View(kind), "the stub has no $kind view")
        }

        override suspend fun authenticate() { /* no-op: already authenticated */ }

        // The stub is always authenticated; the reload decision is that same no-op (the SPI default refuses).
        override suspend fun reloadCredentials() { /* no-op: already authenticated */ }

        override suspend fun listChildren(path: String): List<CloudItem> = emptyList()

        override suspend fun getMetadata(path: String): CloudItem = error("not used")

        // Every object the stub serves has these five bytes.
        override suspend fun download(remotePath: String, destination: Path): Long {
            Files.writeString(destination, "hello")
            return 5L
        }

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("not used")

        override suspend fun delete(remotePath: String, ifMatchETag: String?) {
            if (!deletesLand) error("not used")
        }

        override suspend fun createFolder(path: String): CloudItem = error("not used")

        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem = error("not used")

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((Int) -> Unit)?,
            scanContext: org.krost.unidrive.ScanContext?,
        ): DeltaPage = DeltaPage(items = listing, cursor = "x", hasMore = false)

        override suspend fun quota(): QuotaInfo = quotaAnswer?.invoke() ?: QuotaInfo(total = 0L, used = 0L, remaining = 0L)

        override suspend fun checkCredentials(): org.krost.unidrive.CredentialProof =
            if (quotaAnswer != null) org.krost.unidrive.CredentialProof("Stub") else super.checkCredentials()
    }

    companion object {
        // One backup device with one file, as a provider that declares the backups lists them.
        private val BACKUP_DEVICE = CloudItem("dev-1", "Laptop", "/Laptop", 0, true, null, null, null, null, backup = true)
        private val BACKUP_FILE = CloudItem("b-1", "a.txt", "/Laptop/a.txt", 1, false, null, null, null, null, parentId = "dev-1", backup = true)
        private const val FIXED_MTIME_MS = 1234567890123L
        private const val FIXED_REMOTE_MS = 1234567890000L
    }
}

// ── parse-and-compare (outside the test class, which it would make too large) ──

private fun assertJsonMatches(expected: JsonElement, actual: JsonElement, at: String) {
    when (expected) {
        is JsonNull -> assertEquals(expected, actual, "$at: expected null")
        is JsonObject -> {
            assertTrue(actual is JsonObject, "$at: expected an object, got $actual")
            assertEquals(expected.keys, actual.keys, "$at: key set mismatch")
            for ((key, value) in expected) {
                val actualValue = actual.getValue(key)
                if (key == "ipc") {
                    assertIpcCountersShape(value, "$at.$key (corpus)")
                    assertIpcCountersShape(actualValue, "$at.$key")
                } else if (key in VOLATILE_FIELDS) {
                    assertVolatileShape(value, actualValue, "$at.$key")
                } else {
                    assertJsonMatches(value, actualValue, "$at.$key")
                }
            }
        }
        is JsonArray -> {
            assertTrue(actual is JsonArray, "$at: expected an array, got $actual")
            assertEquals(expected.size, actual.size, "$at: array size mismatch")
            expected.forEachIndexed { i, element ->
                assertJsonMatches(element, actual[i], "$at[$i]")
            }
        }
        is JsonPrimitive -> {
            assertTrue(actual is JsonPrimitive, "$at: expected a primitive, got $actual")
            assertEquals(expected.isString, actual.isString, "$at: string-vs-literal mismatch")
            assertEquals(expected.content, actual.content, "$at: value mismatch")
        }
    }
}

// daemon.status `ipc` (gkrost/unidrive-cli#460): per-verb request counts since the daemon started, so the numbers depend on
// what the replay asked before (a test that waits for a state asks daemon.status until it holds). Pinned: the object holds
// exactly `requests`, every key there is a verb the daemon knows (IpcAuth.VERB_CLASSES), and every value a non-negative
// integer; and a daemon.status reply counts itself.
private fun assertIpcCountersShape(element: JsonElement, at: String) {
    assertTrue(element is JsonObject && element.keys == setOf("requests"), "$at: must be {\"requests\":{...}}, got $element")
    val requests = element.getValue("requests")
    assertTrue(requests is JsonObject, "$at.requests: expected an object, got $requests")
    for ((verb, count) in requests) {
        assertTrue(verb in IpcAuth.VERB_CLASSES.keys, "$at.requests: '$verb' is not a verb the daemon registers")
        val n = (count as? JsonPrimitive)?.takeUnless { it.isString }?.content?.toLongOrNull()
        assertTrue(n != null && n >= 0, "$at.requests.$verb: expected a non-negative integer, got $count")
    }
    assertTrue(
        ((requests["daemon.status"] as? JsonPrimitive)?.content?.toLongOrNull() ?: 0L) >= 1L,
        "$at.requests: a daemon.status reply counts itself: $requests",
    )
}

// Volatile fields carry run- or machine-dependent values (uuids, uptimes,
// local cache paths): the corpus value is representative, so pin only
// presence + JSON type, never the exact bytes.
private fun assertVolatileShape(expected: JsonElement, actual: JsonElement, at: String) {
    assertTrue(expected is JsonPrimitive && actual is JsonPrimitive, "$at: volatile field must be a primitive")
    assertEquals(expected.isString, actual.isString, "$at: volatile field type mismatch")
}

// cache.bytes: the cache size is measured off the request path, so right after the start it is
// either not measured yet (null) or already measured (0 for the empty corpus daemon); the corpus
// pins that it is a number-or-null literal, not which of the two a fresh daemon shows.
// profile_dir (auth, unidrive-cli#387) is the profile folder of the machine that runs the daemon.
private val VOLATILE_FIELDS = setOf("timestamp", "cache_path", "uptime_ms", "clients_connected", "job_id", "engine_version", "engine_build_time_ms", "bytes", "since_ms", "as_of_ms", "profile_dir", "revert_at_ms", "jfr_path", "stops_at_ms")

// The passphrase the scripted vault attempts of the corpus daemons accept (issue#796); the wrong one
// answers vault_bad_passphrase.
private const val CORPUS_VAULT_PASSPHRASE = "fixture-vault-pass-1"

// #1319: the quota clock of the corpus daemons, so a fetched snapshot's `fetched_at_ms` is the one the corpus spells.
private const val CORPUS_QUOTA_CLOCK_MS = 1_800_000_000_000L
