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
 * Authentication of the daemon's IPC connections and the scope of what each may call: IPC protocol
 * version 2, specified in docs/dev/specs/ipc-authentication.md.
 *
 * At every start the daemon writes two random tokens into the profile's config folder ([issue]):
 * `ipc.token` (scope `full`) and `ipc.read.token` (scope `read`). A connection proves that it read
 * one of them with a two-step handshake (`hello`, `hello.proof`) to which both sides contribute a
 * nonce, and the daemon proves the same back; the token itself never travels on the wire. Until then
 * the connection may only ask `daemon.status`, which gets a minimal reply. After it, a `read`
 * connection may call the read class of verbs only ([VERB_CLASSES], unlisted verbs are `admin`).
 *
 * [IpcServer] keeps one [Session] per connection and asks it before every handler lookup.
 */
class IpcAuth(
    private val profileName: String,
    fullToken: ByteArray,
    readToken: ByteArray,
    private val engineVersion: String,
    // Test seams: the server nonce source, the unauthenticated timeout, the failure delay, the clock.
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

    // gkrost/unidrive-cli#1119: the read token's own provider-budget windows, held by the daemon beside the tokens
    // (decision D2: per connection and per token). Every connection that authenticated with the read token spends
    // them, reconnects included; a restarted daemon has a new token and a fresh holder.
    private val readTokenSpend = IpcReadBudget.Connection(nanoTime)

    /**
     * gkrost/unidrive-cli#798: the presence check of the guarded verbs, run after the scope check of an authenticated
     * connection; null = no verb needs a proof. The daemon sets it before its socket listens.
     */
    @Volatile var presence: PresenceProofs? = null

    fun newSession(): Session = Session()

    /**
     * The gate for one request of a connection; [session] is the one the server keeps for it. A
     * connection without a session (it is being closed) is refused and closed, never let through.
     */
    suspend fun gate(
        session: Session?,
        verb: String?,
        line: String,
    ): Reply? = if (session == null) Reply(AUTH_REQUIRED, close = true) else session.gate(verb, line)

    /** The authentication state of one connection. Its reader writes it; the read-slot count reads every session's scope (no locking). */
    inner class Session internal constructor() {
        private val openedAt = nanoTime()

        // gkrost/unidrive-cli#1119: this connection's provider-budget windows; only a read-scope session ever counts.
        private val readSpend = IpcReadBudget.Connection(nanoTime)
        private var pending: Pending? = null
        private var failures = 0

        /** Set once the handshake succeeded; null before. Volatile: the read-slot count reads it from another reader thread (gkrost/unidrive-cli#926). */
        @Volatile
        var scope: Scope? = null
            private set

        /** The client name of the accepted handshake (`hello.client`); null before it, and for a handshake that was refused. For logs only. */
        @Volatile
        var client: String? = null
            private set

        /** True when the connection is still unauthenticated after the timeout; the server then closes it. */
        fun timedOut(): Boolean = scope == null && nanoTime() - openedAt >= unauthenticatedTimeoutMs * 1_000_000L

        /** Milliseconds (at least 1) until [timedOut] holds, or null once the handshake is done. */
        fun handshakeRemainingMs(): Long? =
            if (scope != null) null else (unauthenticatedTimeoutMs - (nanoTime() - openedAt) / 1_000_000L).coerceAtLeast(1L)

        /**
         * Null when the request goes on to its handler; otherwise the reply to write instead. [verb] is
         * what the server dispatches on, [line] the whole request.
         */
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
            // gkrost/unidrive-cli#1119: the read scope's provider budget ([IpcReadBudget]), checked after [checkScope]
            // and before the presence gate, per connection and per token (decision D2). A full-scope connection is
            // never counted; past either window the reply is `rate_limited` with `retry_after_ms`, and a refused
            // request spends nothing on any window.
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
            // The dispatcher's verb and a structured reading of the request must name the same verb:
            // a handler that reads the verb itself must never act on another one than was checked.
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

        /**
         * The verb class of every verb the daemon registers, keyed by the exact wire string. Scope `read`
         * may call the read class only, scope `full` everything. A verb missing here is `admin`
         * ([classOf]); IpcContractCorpusTest keeps this table equal to the contract corpus.
         */
        val VERB_CLASSES: Map<String, VerbClass> =
            buildMap {
                listOf(
                    "daemon.status", "hydration.list", "hydration.stat", "hydration.locate", "hydration.handle_status", "hydration.last_synced", "hydration.subscribe",
                    "sync.subscribe", "hydration.close_read", "hydration.open_read", "history.list", "history.subscribe", "metrics.query", "ignore.explain", "view.page", "trash.list",
                    "versions.list", "uploads.attempts",
                ).forEach { put(it, VerbClass.READ) }
                // gkrost/unidrive-cli#860: scope.get answers from memory (and, asked, one bounded listing of the cloud root).
                put("scope.get", VerbClass.READ)
                // #1319: quota.refresh reads the account's quota now; at most one provider fetch per 30 s daemon-wide (its floor).
                put("quota.refresh", VerbClass.READ)
                listOf(
                    "hydration.hydrate", "hydration.dehydrate", "hydration.create", "hydration.open_write",
                    "hydration.open_write_begin", "hydration.close_handle", "hydration.mkdir", "hydration.unlink",
                    "hydration.rmdir", "hydration.rename", "hydration.cancel", "sync.enumerate",
                    // Changes nothing, but reads a local file the CALLER names and answers whether it is the cloud's: not for a read-scope
                    // client (a status UI), which would have an oracle over any file of the user (archive#1219).
                    "hydration.matches_local",
                    // Records or clears a client's refusal of a file for its twin (gkrost/unidrive-cli#24): a write to state.db.
                    "hydration.refuse_name",
                    // Creates a share link in the cloud on the caller's say-so (#615): a write the read scope must not reach.
                    "share.create",
                    // history.retry (gkrost/unidrive-cli#848): queues one upload of one path on the caller's say-so —
                    // a write the read scope must not reach, like the open_write it takes its turn with.
                    "history.retry",
                    // history.report (gkrost/unidrive-cli#848): the host writes one row of the history on its say-so.
                    "history.report",
                    // trash.restore (gkrost/unidrive-cli#664): moves an item out of the provider's trash on the caller's say-so.
                    "trash.restore",
                    // uploads.parent_gone.resolve (gkrost/unidrive-cli#1104): creates a cloud folder and re-offers uploads, or records an acknowledgement.
                    "uploads.parent_gone.resolve", "uploads.attempts.drop",
                    // hydration.pin / hydration.unpin (gkrost/universal-drive-core#1450): store or drop a pin rule, set is_pinned and
                    // download what it matches: writes to state.db and the cache on the owner's say-so.
                    "hydration.pin", "hydration.unpin",
                    // hydration.set_times (#968): changes a file's time in the cloud and in state.db on the owner's say-so.
                    "hydration.set_times",
                ).forEach { put(it, VerbClass.WRITE) }
                listOf("daemon.shutdown", "daemon.pause", "daemon.resume", "refresh.run", "auth.logout").forEach { put(it, VerbClass.ADMIN) }
                // The sign-in steps carry a password or a code in their body: owner-only (full scope), like auth.logout. auth.check carries nothing
                // secret but makes a provider call with the profile's credentials on the caller's say-so: owner-only too.
                listOf("auth.begin", "auth.complete", "auth.login", "auth.check").forEach { put(it, VerbClass.ADMIN) }
                // The vault verbs (issue#796): vault.unlock carries the vault passphrase in its body
                // and vault.lock drops the loaded vault data — owner-only (full scope) both.
                listOf("vault.unlock", "vault.lock").forEach { put(it, VerbClass.ADMIN) }
                // gkrost/unidrive-cli#861: the Internxt sign-in in the vault; both carry the vault passphrase, set the password.
                listOf("vault.internxt_password.set", "vault.internxt_password.clear").forEach { put(it, VerbClass.ADMIN) }
                // gkrost/unidrive-cli#860: scope.set rewrites the profile's sync_path and drops what leaves from this computer: owner-only.
                put("scope.set", VerbClass.ADMIN)
                // gkrost/unidrive-cli#798: presence.enroll carries the vault passphrase of a first enrollment and replaces the
                // anchor; presence.challenge issues the nonces of the guarded verbs, which are all admin. Owner-only both.
                listOf(PresenceProofs.ENROLL, PresenceProofs.CHALLENGE).forEach { put(it, VerbClass.ADMIN) }
                // gkrost/unidrive-cli#798: the held-delete sweep verbs are mount semantics (the drain of a released hold)
                // and owner-only; the BEGIN is guarded (see PRESENCE_DESTRUCTIVE_VERBS), the pages and the cancel are not.
                // The wire names are literals here: :app:daemon must not depend on the mount front-end (checkModuleEdges).
                listOf("deletes.sweep_begin", "deletes.sweep_add", "deletes.sweep_cancel").forEach { put(it, VerbClass.ADMIN) }
                // trash.empty (presence-destructive-verbs-design.md section 3.2): empties the provider's whole trash for good,
                // owner-only like auth.logout and guarded (see PRESENCE_DESTRUCTIVE_VERBS). A literal for the same reason as above.
                put("trash.empty", VerbClass.ADMIN)
                // trash.purge: deletes the named items of the provider's trash for good; owner-only and guarded like trash.empty
                // (owner decision 2026-12-07), its proof bound to the ids as the CLI's `trash purge --remote --id` signs them.
                put("trash.purge", VerbClass.ADMIN)
                put("versions.restore", VerbClass.ADMIN)
                listOf("daemon.log_level", "daemon.diag").forEach { put(it, VerbClass.ADMIN) }
            }

        /**
         * `[general] require_presence = "destructive"` (gkrost/unidrive-cli#798): the IPC verbs that
         * need a presence proof ([PresencePolicy]). `auth.logout`, the held-delete sweep's `deletes.sweep_begin`,
         * `trash.empty` and `trash.purge` are IPC verbs; the sweep proof binds the count and the hash of the approved item
         * list (design 4a of the presence note), the trash.empty proof its `expected_count` when sent (design 3.2; the target
         * is the one the CLI's `trash purge --remote --all` signs), the trash.purge proof its `ids` array (design 3.2; the
         * target and params hash the CLI's `trash purge --remote --id` signs). The rest of the design's destructive list runs without the daemon
         * (`profile remove`, `trash purge --remote`, `relocate --delete-source`, `xtra export-key`, `vault
         * change-passphrase`) and is guarded CLI-side (gkrost/unidrive-cli#1013); the sweep's pages (`deletes.sweep_add`)
         * and its cancel are not guarded — the begin carried the proof and the cancel can only reduce deleting. An
         * ordinary (unmarked) delete stays unguarded: the design's recorded limit.
         */
        val PRESENCE_DESTRUCTIVE_VERBS: Set<String> = setOf("auth.logout", "deletes.sweep_begin", "trash.empty", "trash.purge", "versions.restore")

        fun classOf(verb: String): VerbClass = VERB_CLASSES[verb] ?: VerbClass.ADMIN

        fun tokenFile(
            profileDir: Path,
            scope: Scope,
        ): Path = profileDir.resolve(if (scope == Scope.FULL) TOKEN_FILE else READ_TOKEN_FILE)

        /**
         * Writes new tokens for both scopes into [profileDir] (the folder that holds credentials.json)
         * and returns the server side that checks them. Called at every daemon start, before the socket
         * listens. The folder is made owner-only first; each token goes into a temporary file in that
         * folder, which is restricted and checked before the token is written into it, then renamed
         * over the target atomically, so a reader never sees half a token or a token with wider
         * permissions. Throws [StartupRefused] when any step fails, a folder owned by another user included;
         * [grantProblem] is the permission check and [ownerProblem] the owner check (seams for tests).
         */
        fun issue(
            profileDir: Path,
            profileName: String,
            engineVersion: String,
            random: SecureRandom = secureRandom,
            grantProblem: (Path) -> String? = { OwnerOnly.grantProblem(it) },
            ownerProblem: (Path) -> String? = { OwnerOnly.ownerProblem(it) },
        ): IpcAuth {
            if (!Files.isDirectory(profileDir)) throw StartupRefused("the profile folder does not exist or is not a folder", profileDir)
            // A folder another user owns is refused before anything is changed or written; an owner that cannot be read refuses too.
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

        /**
         * [issue] for `daemon run` and `sync`: a refusal is reported as ONE error line starting with
         * [STARTUP_REFUSED_PREFIX] in the log and the same line on stderr, then rethrown; the caller exits
         * with [STARTUP_REFUSED_EXIT_CODE] without opening its socket.
         */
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
            // gkrost/unidrive-cli#456: the one local replace — owner-only before the first byte, forced to disk (a power
            // loss never leaves a renamed-but-empty token behind), the move retried while a reader holds the old file.
            // The verify hook keeps the paranoid re-check the old hand-rolled loop had: the written temp file is
            // owner-only before it replaces the target, by the caller's own answer.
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

        /**
         * The value of the one top-level `verb` member of the JSON object [line], or null when the line
         * is not a well-formed object, has no such member or more than one, or its value is not a string.
         */
        internal fun singleTopLevelVerb(line: String): String? {
            val obj = parseObject(line) ?: return null
            if (topLevelNames(line).count { it == "verb" } != 1) return null
            return obj.string("verb")
        }

        // Member names of the top-level object, decoded, in order (duplicates kept). Only called on a
        // line that parsed as a JSON object, so the structure is well-formed.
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
