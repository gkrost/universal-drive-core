package org.krost.unidrive.sync

import kotlinx.coroutines.delay
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.intOrNull
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.OwnerOnly
import org.krost.unidrive.io.OwnerOnlyAtomicWrite
import org.krost.unidrive.io.grantProblem
import org.krost.unidrive.io.string
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.ForbiddenReply
import org.krost.unidrive.ipc.HelloProofReply
import org.krost.unidrive.ipc.HelloStepReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.MinimalStatusReply
import org.krost.unidrive.ipc.RateLimitedReply
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

/**
 * Daemon IPC authentication and verb scopes (protocol v2); see docs/dev/specs/ipc-authentication.md.
 */
class IpcAuth(
    private val profileName: String,
    fullToken: ByteArray,
    readToken: ByteArray,
    private val engineVersion: String,
    private val serverNonces: () -> ByteArray = { randomBytes(NONCE_BYTES) },
    private val unauthenticatedTimeoutMs: Long = UNAUTHENTICATED_TIMEOUT_MS,
    private val failureDelayMs: Long = FAILURE_DELAY_MS,
    private val nanoTime: () -> Long = System::nanoTime,
) {
    enum class Scope(
        val wire: String,
    ) {
        FULL("full"),
        READ("read"),
        ;

        companion object {
            fun ofWire(wire: String?): Scope? = entries.firstOrNull { it.wire == wire }
        }
    }

    enum class VerbClass { READ, WRITE, ADMIN }

    /** What the server writes instead of calling a handler, and whether it closes the connection after it. */
    data class Reply(
        val json: String,
        val close: Boolean = false,
    )

    /** The token files cannot be created or verified; the daemon does not open its socket. */
    class StartupRefused(
        reason: String,
        path: Path,
    ) : IOException("$STARTUP_REFUSED_PREFIX $reason: $path")

    private val keys: Map<Scope, ByteArray> = mapOf(Scope.FULL to fullToken.copyOf(), Scope.READ to readToken.copyOf())

    init {
        require(keys.values.all { it.size == TOKEN_BYTES }) { "an IPC token is $TOKEN_BYTES bytes" }
    }

    private val minimalStatus =
        MinimalStatusReply(protocolVersion = PROTOCOL_VERSION, engineVersion = engineVersion).encode()

    // Shared across all connections authenticated with the daemon's current read token.
    private val readTokenSpend = IpcReadBudget.Connection(nanoTime)

    /** Presence check run after scope check for authenticated connections; null disables it. */
    @Volatile var presence: PresenceProofs? = null

    fun newSession(): Session = Session()

    /** Gates one request; a null [session] (closing) is refused and closed. */
    suspend fun gate(
        session: Session?,
        verb: String?,
        line: String,
    ): Reply? = if (session == null) Reply(AUTH_REQUIRED, close = true) else session.gate(verb, line)

    /** Per-connection authentication state; [scope] is read lock-free across reader threads. */
    inner class Session internal constructor() {
        private val openedAt = nanoTime()

        private val readSpend = IpcReadBudget.Connection(nanoTime)
        private var pending: Pending? = null
        private var failures = 0

        @Volatile
        var scope: Scope? = null
            private set

        @Volatile
        var client: String? = null
            private set

        fun timedOut(): Boolean = scope == null && nanoTime() - openedAt >= unauthenticatedTimeoutMs * 1_000_000L

        fun handshakeRemainingMs(): Long? =
            if (scope != null) null else (unauthenticatedTimeoutMs - (nanoTime() - openedAt) / 1_000_000L).coerceAtLeast(1L)

        /** Null allows dispatch to the handler; otherwise the reply to send instead. */
        suspend fun gate(
            verb: String?,
            line: String,
        ): Reply? {
            val granted = scope
            if (granted != null) {
                val refused = checkScope(granted, verb, line) ?: readBudgetRefusal(granted, verb, line)
                return refused ?: presence?.gate(verb, line)?.let { Reply(it) }
            }
            return when (verb) {
                HELLO -> hello(line)
                HELLO_PROOF -> proof(line)
                "daemon.status" -> Reply(minimalStatus)
                else -> Reply(AUTH_REQUIRED)
            }
        }

        private fun readBudgetRefusal(
            granted: Scope,
            verb: String?,
            line: String,
        ): Reply? {
            // Checked per connection and per read token before the presence gate; refused requests spend nothing.
            if (granted != Scope.READ) return null
            val connWait = readSpend.check(verb, line)
            if (connWait != null) return Reply(RateLimitedReply(retryAfterMs = connWait).encode())
            val tokenWait = readTokenSpend.trySpend(verb, line)
            if (tokenWait != null) return Reply(RateLimitedReply(retryAfterMs = tokenWait).encode())
            readSpend.spend(verb, line)
            return null
        }

        private fun checkScope(
            granted: Scope,
            verb: String?,
            line: String,
        ): Reply? {
            if (granted == Scope.FULL || verb == null) return null
            // Ensure the dispatched verb matches a strict single-key parse so handlers cannot act on another verb.
            if (classOf(verb) == VerbClass.READ && singleTopLevelVerb(line) == verb) return null
            return Reply(ForbiddenReply(scope = granted.wire).encode())
        }

        private suspend fun hello(line: String): Reply {
            pending = null
            val request = parseObject(line) ?: return fail("hello is not a JSON object")
            val protocol = (request["protocol"] as? JsonPrimitive)?.takeUnless { it.isString }?.intOrNull
            if (protocol != PROTOCOL_VERSION) return fail("hello asks for protocol ${request["protocol"]}")
            val scope = Scope.ofWire(request.string("scope")) ?: return fail("hello names no known scope")
            val client = request.string("client")
            if (client == null || !validClientName(client)) return fail("hello carries no valid client name")
            val clientNonce = request.string("nonce")
            if (clientNonce == null || decode(clientNonce)?.size != NONCE_BYTES) return fail("hello carries no valid nonce")
            val serverNonce = encode(serverNonces())
            pending = Pending(scope, client, clientNonce, serverNonce)
            return Reply(HelloStepReply(snonce = serverNonce).encode())
        }

        private suspend fun proof(line: String): Reply {
            // The server nonce is single use: whatever happens next, this hello is spent.
            val hello = pending ?: return fail("hello.proof without a hello")
            pending = null
            val proof = parseObject(line)?.string("proof") ?: return fail("hello.proof carries no proof")
            // The key is the token of the scope the hello asked for.
            val key = keys.getValue(hello.scope)
            val expected = clientProof(key, hello.scope.wire, profileName, hello.clientNonce, hello.serverNonce)
            if (!constantTimeEquals(expected, proof)) return fail("the proof does not match the ${hello.scope.wire} token")
            scope = hello.scope
            client = hello.client
            log.debug("IPC: client '{}' authenticated, scope {}", hello.client, hello.scope.wire)
            val serverProof = serverProof(key, hello.scope.wire, profileName, hello.clientNonce, hello.serverNonce, expected)
            return Reply(HelloProofReply(scope = hello.scope.wire, protocolVersion = PROTOCOL_VERSION, proof = serverProof).encode())
        }

        private suspend fun fail(reason: String): Reply {
            failures++
            log.warn("IPC: handshake refused ({}), failure {} of {}", reason, failures, MAX_FAILURES)
            delay(failureDelayMs)
            return Reply(AUTH_FAILED, close = failures >= MAX_FAILURES)
        }
    }

    private class Pending(
        val scope: Scope,
        val client: String,
        val clientNonce: String,
        val serverNonce: String,
    )

    companion object {
        private val log = LoggerFactory.getLogger(IpcAuth::class.java)

        /** The IPC wire protocol version; 2 is the first with authentication. */
        const val PROTOCOL_VERSION: Int = 2
        const val TOKEN_FILE: String = "ipc.token"
        const val READ_TOKEN_FILE: String = "ipc.read.token"
        const val TOKEN_BYTES: Int = 32
        const val NONCE_BYTES: Int = 16
        const val UNAUTHENTICATED_TIMEOUT_MS: Long = 5_000
        const val FAILURE_DELAY_MS: Long = 250
        const val MAX_FAILURES: Int = 3
        const val MAX_CLIENT_NAME: Int = 64

        /** `daemon run` and `sync` exit with this code when they refuse to start without their IPC (EX_CONFIG). */
        const val STARTUP_REFUSED_EXIT_CODE: Int = 78
        const val STARTUP_REFUSED_PREFIX: String = "IPC startup refused:"
        const val HELLO: String = "hello"
        const val HELLO_PROOF: String = "hello.proof"

        private val AUTH_REQUIRED = ErrorReply(error = IpcErrorTokens.AuthRequired.token).encode()
        private val AUTH_FAILED = ErrorReply(error = IpcErrorTokens.AuthFailed.token).encode()

        /** Verb scope table; unlisted verbs default to `admin`. Kept in sync with IpcContractCorpusTest. */
        val VERB_CLASSES: Map<String, VerbClass> =
            buildMap {
                listOf(
                    "daemon.status", "hydration.list", "hydration.stat", "hydration.locate", "hydration.handle_status", "hydration.last_synced", "hydration.subscribe",
                    "sync.subscribe", "hydration.close_read", "hydration.open_read", "history.list", "history.subscribe", "metrics.query", "ignore.explain", "view.page", "trash.list",
                    "versions.list", "uploads.attempts",
                ).forEach { put(it, VerbClass.READ) }
                put("scope.get", VerbClass.READ)
                put("quota.refresh", VerbClass.READ)
                listOf(
                    "hydration.hydrate", "hydration.dehydrate", "hydration.create", "hydration.open_write",
                    "hydration.open_write_begin", "hydration.close_handle", "hydration.mkdir", "hydration.unlink",
                    "hydration.rmdir", "hydration.rename", "hydration.cancel", "sync.enumerate",
                    // Reads a caller-named local file and reports whether it matches the cloud (oracle if exposed to read scope).
                    "hydration.matches_local",
                    "hydration.refuse_name",
                    "share.create",
                    "history.retry",
                    "history.report",
                    "trash.restore",
                    "uploads.parent_gone.resolve", "uploads.attempts.drop",
                    "hydration.pin", "hydration.unpin",
                    "hydration.set_times",
                ).forEach { put(it, VerbClass.WRITE) }
                listOf("daemon.shutdown", "daemon.pause", "daemon.resume", "refresh.run", "auth.logout").forEach { put(it, VerbClass.ADMIN) }
                listOf("auth.begin", "auth.complete", "auth.login", "auth.check").forEach { put(it, VerbClass.ADMIN) }
                listOf("vault.unlock", "vault.lock").forEach { put(it, VerbClass.ADMIN) }
                listOf("vault.internxt_password.set", "vault.internxt_password.clear").forEach { put(it, VerbClass.ADMIN) }
                put("scope.set", VerbClass.ADMIN)
                listOf(PresenceProofs.ENROLL, PresenceProofs.CHALLENGE).forEach { put(it, VerbClass.ADMIN) }
                // String literals because :app:daemon must not depend on the mount front-end (checkModuleEdges).
                listOf("deletes.sweep_begin", "deletes.sweep_add", "deletes.sweep_cancel").forEach { put(it, VerbClass.ADMIN) }
                put("trash.empty", VerbClass.ADMIN)
                put("trash.purge", VerbClass.ADMIN)
                put("versions.restore", VerbClass.ADMIN)
                listOf("daemon.log_level", "daemon.diag").forEach { put(it, VerbClass.ADMIN) }
            }

        /** IPC verbs requiring a presence proof when `require_presence = "destructive"` (see presence-destructive-verbs-design.md). */
        val PRESENCE_DESTRUCTIVE_VERBS: Set<String> = setOf("auth.logout", "deletes.sweep_begin", "trash.empty", "trash.purge", "versions.restore")

        fun classOf(verb: String): VerbClass = VERB_CLASSES[verb] ?: VerbClass.ADMIN

        fun tokenFile(
            profileDir: Path,
            scope: Scope,
        ): Path = profileDir.resolve(if (scope == Scope.FULL) TOKEN_FILE else READ_TOKEN_FILE)

        /** Writes fresh owner-only tokens atomically into [profileDir]; throws [StartupRefused] on any failure. */
        fun issue(
            profileDir: Path,
            profileName: String,
            engineVersion: String,
            random: SecureRandom = secureRandom,
            grantProblem: (Path) -> String? = { OwnerOnly.grantProblem(it) },
            ownerProblem: (Path) -> String? = { OwnerOnly.ownerProblem(it) },
        ): IpcAuth {
            if (!Files.isDirectory(profileDir)) throw StartupRefused("the profile folder does not exist or is not a folder", profileDir)
            requireOwner(profileDir, ownerProblem)
            val folder = OwnerOnly.restrictDirectory(profileDir)
            if (!folder.restricted) throw StartupRefused("the profile folder cannot be restricted to the current user ($folder)", profileDir)
            grantProblem(profileDir)?.let { throw StartupRefused("the profile folder is not owner-only, $it", profileDir) }
            val full = ByteArray(TOKEN_BYTES).also(random::nextBytes)
            val read = ByteArray(TOKEN_BYTES).also(random::nextBytes)
            writeToken(tokenFile(profileDir, Scope.FULL), full, grantProblem)
            writeToken(tokenFile(profileDir, Scope.READ), read, grantProblem)
            return IpcAuth(profileName, full, read, engineVersion)
        }

        private fun requireOwner(
            profileDir: Path,
            ownerProblem: (Path) -> String?,
        ) {
            val problem =
                try {
                    ownerProblem(profileDir)
                } catch (e: IOException) {
                    "its owner cannot be read (${e.message})"
                } catch (@Suppress("TooGenericExceptionCaught") e: RuntimeException) {
                    "its owner cannot be read (${e.message})"
                }
            if (problem != null) throw StartupRefused("the profile folder is not owned by the current user, $problem", profileDir)
        }

        /** Calls [issue], logging and printing a single refusal line on [StartupRefused] before rethrowing. */
        fun issueOrReport(
            profileDir: Path,
            profileName: String,
            engineVersion: String,
        ): IpcAuth =
            try {
                issue(profileDir, profileName, engineVersion)
            } catch (e: StartupRefused) {
                log.error(e.message)
                System.err.println(e.message)
                throw e
            }

        private fun writeToken(
            target: Path,
            token: ByteArray,
            grantProblem: (Path) -> String?,
        ) {
            // Owner-only atomic replace; verify checks permissions before renaming over target.
            try {
                OwnerOnlyAtomicWrite.replace(
                    target,
                    encode(token).toByteArray(Charsets.US_ASCII),
                    verify = { temp ->
                        grantProblem(temp)?.let { problem ->
                            throw IOException("a new token file is not owner-only, $problem")
                        }
                    },
                )
            } catch (e: IOException) {
                throw StartupRefused("the token file cannot be written (${e.message})", target)
            }
            grantProblem(target)?.let { throw StartupRefused("the token file is not owner-only, $it", target) }
        }

        /** The decoded token in [file] (one line of base64url; surrounding whitespace is ignored). */
        fun readToken(file: Path): ByteArray {
            val text = Files.readString(file, Charsets.US_ASCII).trim()
            return decode(text)?.takeIf { it.size == TOKEN_BYTES } ?: throw IOException("$file does not hold an IPC token")
        }

        fun clientProof(
            key: ByteArray,
            scope: String,
            profile: String,
            clientNonce: String,
            serverNonce: String,
        ): String = hmac(key, "${FrozenNames.IPC_AUTH_LABEL}|client|$scope|${boundProfile(profile)}|$clientNonce|$serverNonce")

        fun serverProof(
            key: ByteArray,
            scope: String,
            profile: String,
            clientNonce: String,
            serverNonce: String,
            clientProof: String,
        ): String = hmac(key, "${FrozenNames.IPC_AUTH_LABEL}|server|$scope|${boundProfile(profile)}|$clientNonce|$serverNonce|$clientProof")

        // The UTF-8 byte length makes the message unambiguous for any profile name (also one with '|').
        private fun boundProfile(profile: String): String = "${profile.toByteArray(Charsets.UTF_8).size}:$profile"

        private fun hmac(
            key: ByteArray,
            message: String,
        ): String {
            val mac = Mac.getInstance("HmacSHA256")
            mac.init(SecretKeySpec(key, "HmacSHA256"))
            return encode(mac.doFinal(message.toByteArray(Charsets.UTF_8)))
        }

        /** Constant-time comparison of two base64url texts. */
        fun constantTimeEquals(
            a: String,
            b: String,
        ): Boolean = MessageDigest.isEqual(a.toByteArray(Charsets.UTF_8), b.toByteArray(Charsets.UTF_8))

        /** base64url (RFC 4648 section 5) without padding. */
        fun encode(bytes: ByteArray): String = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)

        /** The bytes of an unpadded base64url text, or null unless [text] is exactly the encoding of them. */
        fun decode(text: String): ByteArray? {
            if (text.isEmpty() || text.any { !(it.isLetterOrDigit() && it.code < 128) && it != '-' && it != '_' }) return null
            val bytes = runCatching { Base64.getUrlDecoder().decode(text) }.getOrNull() ?: return null
            return bytes.takeIf { encode(it) == text }
        }

        private val secureRandom = SecureRandom()

        fun randomBytes(n: Int): ByteArray = ByteArray(n).also { secureRandom.nextBytes(it) }

        private fun validClientName(name: String): Boolean = name.length in 1..MAX_CLIENT_NAME && name.all { it.code in 0x20..0x7E }

        private fun parseObject(line: String): JsonObject? = runCatching { Json.parseToJsonElement(line) as? JsonObject }.getOrNull()

        /** Returns the single top-level `verb` string, or null if missing, non-string, or duplicated. */
        internal fun singleTopLevelVerb(line: String): String? {
            val obj = parseObject(line) ?: return null
            if (topLevelNames(line).count { it == "verb" } != 1) return null
            return obj.string("verb")
        }

        private fun topLevelNames(line: String): List<String> {
            val names = mutableListOf<String>()
            var depth = 0
            var i = 0
            while (i < line.length) {
                when (line[i]) {
                    '"' -> {
                        var end = i + 1
                        while (line[end] != '"') end += if (line[end] == '\\') 2 else 1
                        if (depth == 1) {
                            var next = end + 1
                            while (next < line.length && line[next] in " \t\r\n") next++
                            if (next < line.length && line[next] == ':') {
                                names.add((Json.parseToJsonElement(line.substring(i, end + 1)) as JsonPrimitive).content)
                            }
                        }
                        i = end
                    }
                    '{', '[' -> depth++
                    '}', ']' -> depth--
                }
                i++
            }
            return names
        }
    }
}
