package org.krost.unidrive.cli

import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicBoolean
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthClient
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.PresencePolicy
import org.krost.unidrive.sync.ProfileMode
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/**
 * A daemon that starts locked (issue#796, D6): it binds the socket before the provider, serves the
 * locked `daemon.status` shape, refuses the vault verbs on a read-scope connection, unlocks through
 * `vault.unlock` (the provider tail runs, the locked shape yields to the full one), and locks again
 * through `vault.lock` (the dependents pause, `locked` comes back). No passphrase reaches a log
 * line.
 */
class VaultLockIpcTest {
    private val passphrase = "the-right-passphrase"
    private val wrongPassphrase = "the-wrong-passphrase"

    @Test
    fun `a locked daemon honors shutdown before its first unlock`() = runBlocking {
        val tempDir = TestScratch.directory("vault-stop-review")
        val socket = tempDir.resolve("daemon.sock")
        val runtime = runtimeAt(tempDir, socket)
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socket)
            val reply = ask(IpcEndpoint(socket, tempDir, "locked_profile"), IpcAuth.Scope.FULL, """{"verb":"daemon.shutdown"}""")
            assertEquals("true", (reply.getValue("ok") as JsonPrimitive).content)
            val stopped = kotlinx.coroutines.withTimeoutOrNull(1500) { daemonJob.join(); true } ?: false
            assertTrue(stopped, "a locked daemon acknowledged shutdown but is still waiting for its first unlock")
        } finally {
            runtime.close()
            daemonJob.cancel()
            daemonJob.join()
        }
    }

    private fun runtimeAt(
        tempDir: Path,
        socketPath: Path,
        dropData: () -> Unit = {},
        provider: () -> CloudProvider = { StubProvider() },
    ): DaemonRuntime {
        val runtime =
            DaemonRuntime(
                profileMode = ProfileMode.MOUNT,
                profileName = "locked_profile",
                lockFile = tempDir.resolve(".lock"),
                dbPath = tempDir.resolve("state.db"),
                syncRoot = tempDir,
                socketPath = socketPath,
                providerFactory = provider,
                providerHasQuota = false,
            )
        runtime.vault =
            DaemonVault(
                gate = VaultGate.lockedStart("the unlock helper declined (declined)"),
                unlockAttempt = { pass ->
                    if (String(pass) == passphrase) VaultUnlockOutcome.Ok(emptyMap()) else VaultUnlockOutcome.BadPassphrase
                },
                dropData = dropData,
            )
        return runtime
    }

    /** [signIn], when given, holds the provider's authentication (the unlocked tail) until it completes. */
    private class StubProvider(
        private val signIn: CompletableDeferred<Unit>? = null,
    ) : CloudProvider {
        override val id: String = "stub"
        override val displayName: String = "Stub"
        override var isAuthenticated: Boolean = true

        override fun capabilities(): Set<Capability> = emptySet()

        override suspend fun authenticate() {
            signIn?.await()
        }

        override suspend fun listChildren(path: String): List<CloudItem> = emptyList()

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

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((Int) -> Unit)?,
            scanContext: org.krost.unidrive.ScanContext?,
        ): DeltaPage = DeltaPage(items = emptyList(), cursor = "x", hasMore = false)

        override suspend fun quota(): QuotaInfo = QuotaInfo(total = 0L, used = 0L, remaining = 0L)
    }

    private suspend fun awaitDaemonSocket(socketPath: Path) {
        val deadline = System.currentTimeMillis() + 15_000
        while (!Files.exists(socketPath)) {
            check(System.currentTimeMillis() < deadline) { "the daemon socket did not appear" }
            delay(25)
        }
    }

    private suspend fun readFirstLine(channel: SocketChannel, timeoutMs: Long = 5_000): String {
        channel.configureBlocking(false)
        val deadline = System.currentTimeMillis() + timeoutMs
        val buffer = ByteBuffer.allocate(1 shl 16)
        val text = StringBuilder()
        while (System.currentTimeMillis() < deadline) {
            val n = channel.read(buffer)
            if (n > 0) {
                text.append(Charsets.UTF_8.decode(ByteBuffer.wrap(buffer.array(), 0, buffer.position())))
                buffer.clear()
                val soFar = text.toString()
                if (soFar.contains("\n")) return soFar.substringBefore("\n")
            } else {
                delay(10)
            }
        }
        error("no reply line within ${timeoutMs}ms; got: $text")
    }

    private suspend fun ask(
        endpoint: IpcEndpoint,
        scope: IpcAuth.Scope,
        request: String,
    ): JsonObject {
        val channel = IpcAuthClient.connect(endpoint, scope)
        try {
            channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
            return Json.parseToJsonElement(readFirstLine(channel)) as JsonObject
        } finally {
            channel.close()
        }
    }

    private suspend fun statusUntil(
        endpoint: IpcEndpoint,
        deadlineMs: Long = 10_000,
        predicate: (JsonObject) -> Boolean,
    ): JsonObject {
        val deadline = System.currentTimeMillis() + deadlineMs
        while (true) {
            val status = ask(endpoint, IpcAuth.Scope.READ, """{"verb":"daemon.status"}""")
            if (predicate(status)) return status
            check(System.currentTimeMillis() < deadline) { "the status never satisfied the predicate: $status" }
            delay(50)
        }
    }

    @Test
    fun `a locked daemon serves the locked status, unlocks over the verb and locks again`() = runBlocking {
        val tempDir = TestScratch.directory("vault-lock-ipc")
        val socketPath = tempDir.resolve("daemon.sock")
        val dropped = AtomicBoolean(false)
        val runtime = runtimeAt(tempDir, socketPath, dropData = { dropped.set(true) })
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val endpoint = IpcEndpoint(socketPath, tempDir, "locked_profile")

            // The locked shape: bound before the provider exists, `locked: true`, nothing of it.
            val lockedStatus = statusUntil(endpoint) { it["locked"] == JsonPrimitive(true) }
            assertEquals("mount", (lockedStatus.getValue("mode") as JsonPrimitive).content)
            assertEquals("true", (lockedStatus.getValue("locked") as JsonPrimitive).content)
            assertNull(lockedStatus["provider"], "no provider is built while the vault is locked")
            assertTrue(
                (lockedStatus.getValue("capabilities") as kotlinx.serialization.json.JsonArray)
                    .contains(JsonPrimitive("vault-unlock:v1")),
                "the locked daemon advertises the vault verbs",
            )

            // Read scope is refused on both verbs before the handler runs.
            val unlockRefusal = ask(endpoint, IpcAuth.Scope.READ, """{"verb":"vault.unlock","passphrase":"$passphrase"}""")
            assertEquals("forbidden", (unlockRefusal.getValue("error") as JsonPrimitive).content)
            val lockRefusal = ask(endpoint, IpcAuth.Scope.READ, """{"verb":"vault.lock"}""")
            assertEquals("forbidden", (lockRefusal.getValue("error") as JsonPrimitive).content)

            // A wrong passphrase is the refusal; the daemon stays locked.
            val wrong = ask(endpoint, IpcAuth.Scope.FULL, """{"verb":"vault.unlock","passphrase":"$wrongPassphrase"}""")
            assertEquals("vault_bad_passphrase", (wrong.getValue("error") as JsonPrimitive).content)
            assertTrue((ask(endpoint, IpcAuth.Scope.READ, """{"verb":"daemon.status"}""")).containsKey("locked"))

            // The right passphrase runs the provider tail: the locked shape yields to the full one.
            assertEquals("""{"ok":true}""".trim(), ask(endpoint, IpcAuth.Scope.FULL, """{"verb":"vault.unlock","passphrase":"$passphrase"}""").toString())
            val unlockedStatus = statusUntil(endpoint) { it.containsKey("provider") }
            assertNull(unlockedStatus["locked"], "the unlocked daemon does not carry the member")
            assertEquals("stub", (unlockedStatus.getValue("provider") as JsonPrimitive).content)

            // Locking a running daemon drops the data and pauses the dependents.
            assertEquals("""{"ok":true}""".trim(), ask(endpoint, IpcAuth.Scope.FULL, """{"verb":"vault.lock"}""").toString())
            assertTrue(dropped.get(), "vault.lock dropped the in-memory vault data")
            val relocked = statusUntil(endpoint) { it.containsKey("locked") }
            assertEquals("vault_locked", ((relocked.getValue("paused") as JsonObject).getValue("reason") as JsonPrimitive).content)

            // Unlocking resumes them.
            assertEquals("""{"ok":true}""".trim(), ask(endpoint, IpcAuth.Scope.FULL, """{"verb":"vault.unlock","passphrase":"$passphrase"}""").toString())
            val resumed = statusUntil(endpoint) { !it.containsKey("locked") }
            assertNull(resumed["paused"], "the vault_locked pause ended with the unlock")
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    @Test
    fun `a lock sent while the provider tail is still building pauses the daemon`() = runBlocking {
        val signIn = CompletableDeferred<Unit>()
        val tempDir = TestScratch.directory("vault-lock-tail-race")
        val socketPath = tempDir.resolve("daemon.sock")
        val dropped = AtomicBoolean(false)
        val runtime = runtimeAt(tempDir, socketPath, dropData = { dropped.set(true) }, provider = { StubProvider(signIn) })
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val endpoint = IpcEndpoint(socketPath, tempDir, "locked_profile")
            try {
                // The unlock starts the tail and stops it inside the stub's authenticate.
                assertEquals("""{"ok":true}""".trim(), ask(endpoint, IpcAuth.Scope.FULL, """{"verb":"vault.unlock","passphrase":"$passphrase"}""").toString())
                // The lock arrives mid-flight, before the tail has wired the pause: the gate flips and the data is dropped.
                assertEquals("""{"ok":true}""".trim(), ask(endpoint, IpcAuth.Scope.FULL, """{"verb":"vault.lock"}""").toString())
                assertTrue(dropped.get(), "vault.lock dropped the in-memory vault data while the tail was building")
            } finally {
                signIn.complete(Unit) // a failed assertion must not leave the tail waiting: the stop joins it
            }
            // Once the tail serves, the pause the mid-flight lock owes is in force.
            val status = statusUntil(endpoint) {
                (it["paused"] as? JsonObject)?.get("reason") == JsonPrimitive("vault_locked")
            }
            assertEquals(JsonPrimitive(true), status["locked"], "the lock itself is held")
            assertEquals(
                "vault_locked",
                (ask(endpoint, IpcAuth.Scope.FULL, """{"verb":"daemon.resume"}""").getValue("error") as JsonPrimitive).content,
                "daemon.resume is refused while the lock from the mid-flight vault.lock stands",
            )
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    @Test
    fun `no passphrase reaches a log line`() = runBlocking {
        val tempDir = TestScratch.directory("vault-lock-logs")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime = runtimeAt(tempDir, socketPath)
        val root = org.slf4j.LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME) as ch.qos.logback.classic.Logger
        val capture = ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>()
        root.addAppender(capture)
        capture.start()
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            val endpoint = IpcEndpoint(socketPath, tempDir, "locked_profile")
            // Wrong, then right, both through the verb that carries the passphrase in its body.
            ask(endpoint, IpcAuth.Scope.FULL, """{"verb":"vault.unlock","passphrase":"$wrongPassphrase"}""")
            ask(endpoint, IpcAuth.Scope.FULL, """{"verb":"vault.unlock","passphrase":"$passphrase"}""")
            statusUntil(endpoint) { it.containsKey("provider") }
            // AppenderBase.doAppend is synchronized on the appender; snapshot under the same lock.
            val seen = synchronized(capture) { capture.list.toList() }.joinToString("\n") { "${it.formattedMessage}|${it.throwableProxy?.message ?: ""}" }
            assertFalse(seen.contains(passphrase), "the passphrase leaked into a log line: $seen")
            assertFalse(seen.contains(wrongPassphrase), "the wrong passphrase leaked into a log line: $seen")
        } finally {
            capture.stop()
            root.detachAppender(capture)
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    // ── gkrost/unidrive-cli#1329: what a locked start answers for the verbs it has not registered ──────────

    /** The verbs a locked start registers itself (PreProviderIpc); every other documented verb answers vault_locked. */
    private val lockedPhaseVerbs =
        setOf(
            "daemon.status", "vault.unlock", "vault.lock", "vault.internxt_password.set", "vault.internxt_password.clear",
            "presence.challenge", "presence.enroll", "daemon.shutdown",
        )

    /** Starts a locked daemon in [name]'s scratch folder, runs [block] against it, and stops it. */
    private fun withLockedDaemon(
        name: String,
        presence: PresenceSettings? = null,
        provider: () -> CloudProvider = { StubProvider() },
        block: suspend (IpcEndpoint) -> Unit,
    ) = runBlocking {
        val tempDir = TestScratch.directory(name)
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime = runtimeAt(tempDir, socketPath, provider = provider)
        presence?.let { runtime.presence = it }
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath)
            block(IpcEndpoint(socketPath, tempDir, "locked_profile"))
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }

    /** The `error` member of [request]'s reply on one connection of [scope]. */
    private suspend fun errorOf(
        endpoint: IpcEndpoint,
        scope: IpcAuth.Scope,
        request: String,
    ): String? = (ask(endpoint, scope, request)["error"] as? JsonPrimitive)?.content

    @Test
    fun `a locked daemon answers vault_locked for every documented verb outside the locked set`() =
        withLockedDaemon("locked-verbs") { endpoint ->
            val outside = IpcAuth.VERB_CLASSES.keys - lockedPhaseVerbs
            // The issue's three kinds are among them: a hydration, a sync and an auth verb.
            assertTrue(outside.containsAll(listOf("hydration.stat", "sync.subscribe", "auth.login")), outside.toString())
            val channel = IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL)
            try {
                val answers =
                    outside.sorted().associateWith { verb ->
                        channel.write(ByteBuffer.wrap(("""{"verb":"$verb"}""" + "\n").toByteArray()))
                        (Json.parseToJsonElement(readFirstLine(channel)) as JsonObject)["error"]?.let { (it as JsonPrimitive).content }
                    }
                assertEquals(outside.associateWith { "vault_locked" }, answers.toMap())
            } finally {
                channel.close()
            }
        }

    @Test
    fun `the locked-phase verbs are registered — none of them answers vault_locked or unknown_verb`() =
        withLockedDaemon("locked-registered") { endpoint ->
            // lockedPhaseVerbs is hand-written, so a verb that PreProviderIpc stops registering would drop out of the
            // loop above unnoticed: unregistered while locked, it answers vault_locked like the rest. This asks each
            // of the eight and pins that it reaches its handler (any reply but the two phase answers).
            // daemon.shutdown runs last: it is the one verb whose real answer ends the daemon.
            for (verb in (lockedPhaseVerbs - "daemon.shutdown").sorted()) {
                val served = errorOf(endpoint, IpcAuth.Scope.FULL, """{"verb":"$verb"}""")
                assertFalse(served == "vault_locked" || served == "unknown_verb", "$verb reached its handler: $served")
            }
            assertEquals("""{"ok":true}""", ask(endpoint, IpcAuth.Scope.FULL, """{"verb":"daemon.shutdown"}""").toString())
        }

    @Test
    fun `a locked daemon still answers unknown_verb for a name that is no documented verb`() =
        withLockedDaemon("locked-unknown") { endpoint ->
            assertEquals("unknown_verb", errorOf(endpoint, IpcAuth.Scope.FULL, """{"verb":"no.such.verb"}"""))
            assertEquals("unknown_verb", errorOf(endpoint, IpcAuth.Scope.FULL, """{"verb":"hydration.stat2"}"""))
        }

    @Test
    fun `a locked daemon logs one refused-verb line while a front-end retries`() =
        withLockedDaemon("locked-refused-log") { endpoint ->
            val root = org.slf4j.LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME) as ch.qos.logback.classic.Logger
            val capture = ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>()
            root.addAppender(capture)
            capture.start()
            try {
                // A front-end polling a locked daemon: three refusals of one verb, one log line, not three.
                repeat(3) {
                    assertEquals("vault_locked", errorOf(endpoint, IpcAuth.Scope.FULL, """{"verb":"hydration.stat","path":"/a"}"""))
                }
            } finally {
                // AppenderBase.doAppend is synchronized on the appender; snapshot under the same lock.
                val seen = synchronized(capture) { capture.list.toList() }.filter { "refused by the phase gate" in it.formattedMessage }
                capture.stop()
                root.detachAppender(capture)
                assertEquals(1, seen.size, seen.map { it.formattedMessage }.toString())
                assertTrue("hydration.stat" in seen.single().formattedMessage, seen.single().formattedMessage)
            }
        }

    @Test
    fun `a locked daemon checks the scope before it answers vault_locked`() =
        withLockedDaemon("locked-scope") { endpoint ->
            assertEquals("forbidden", errorOf(endpoint, IpcAuth.Scope.READ, """{"verb":"hydration.create","path":"/a"}"""))
            assertEquals("forbidden", errorOf(endpoint, IpcAuth.Scope.READ, """{"verb":"auth.login"}"""))
            assertEquals("vault_locked", errorOf(endpoint, IpcAuth.Scope.READ, """{"verb":"hydration.stat","path":"/a"}"""))
        }

    @Test
    fun `a locked daemon checks the presence proof before it answers vault_locked`() =
        withLockedDaemon("locked-presence", presence = PresenceSettings(PresencePolicy.DESTRUCTIVE)) { endpoint ->
            assertEquals("presence_required", errorOf(endpoint, IpcAuth.Scope.FULL, """{"verb":"auth.logout"}"""))
            assertEquals("vault_locked", errorOf(endpoint, IpcAuth.Scope.FULL, """{"verb":"auth.check"}"""))
        }

    @Test
    fun `an unlocked daemon answers vault_locked until its provider tail serves, then the handlers answer`() {
        val signIn = CompletableDeferred<Unit>()
        withLockedDaemon("locked-tail", provider = { StubProvider(signIn) }) { endpoint ->
            try {
                assertEquals("""{"ok":true}""", ask(endpoint, IpcAuth.Scope.FULL, """{"verb":"vault.unlock","passphrase":"$passphrase"}""").toString())
                // The provider is still signing in: the status keeps the locked shape, the verbs keep answering vault_locked.
                assertEquals(JsonPrimitive(true), ask(endpoint, IpcAuth.Scope.READ, """{"verb":"daemon.status"}""")["locked"])
                assertEquals("vault_locked", errorOf(endpoint, IpcAuth.Scope.FULL, """{"verb":"hydration.stat","path":"/a"}"""))
            } finally {
                signIn.complete(Unit) // a failed assertion must not leave the tail waiting: the stop joins it
            }
            statusUntil(endpoint) { it.containsKey("provider") }
            val served = errorOf(endpoint, IpcAuth.Scope.FULL, """{"verb":"hydration.stat","path":"/a"}""")
            assertTrue(served != "vault_locked" && served != "unknown_verb", "hydration.stat reached its handler: $served")
        }
    }

    @Test
    fun `a sign-in step handed to a locked daemon says the daemon is locked`() =
        withLockedDaemon("locked-auth-client") { endpoint ->
            val target = ProfileTarget("locked_profile", "internxt", endpoint.tokenDir)
            val refused =
                withContext(Dispatchers.IO) {
                    kotlin.runCatching {
                        askDaemonToSignIn(target, endpoint, Json.parseToJsonElement("""{"verb":"auth.begin"}""") as JsonObject)
                    }.exceptionOrNull()
                }
            assertTrue(refused is LifecycleError, "refused with a LifecycleError: $refused")
            assertEquals("vault_locked", refused.token)
            assertTrue("is locked" in refused.message!! && "daemon stop" in refused.message!!, refused.message)
        }

    @Test
    fun `refresh against a locked daemon says the daemon is locked`() =
        withLockedDaemon("locked-refresh-client") { endpoint ->
            val out = mutableListOf<String>()
            val err = mutableListOf<String>()
            val exit =
                withContext(Dispatchers.IO) {
                    IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL).use { runRefresh(it, { line -> out += line }, { line -> err += line }, refreshRunLine(false), "locked_profile") }
                }
            assertEquals(1, exit)
            assertEquals(emptyList(), out)
            assertTrue(err.any { "is locked" in it } && err.none { "rejected refresh.run" in it }, err.toString())
        }

    @Test
    fun `the autospawn probe counts a locked daemon as running and says it is locked`() =
        withLockedDaemon("locked-autospawn") { endpoint ->
            val err = mutableListOf<String>()
            val answers =
                withContext(Dispatchers.IO) {
                    DaemonAutospawn.daemonAnswers("locked_profile", endpoint.socketPath, endpoint.tokenDir, err = { err += it })
                }
            assertTrue(answers, "a locked daemon serves: spawning a second one would only lose the lock")
            assertTrue(err.single().let { "is locked" in it && "locked_profile" in it }, err.toString())
        }
}
